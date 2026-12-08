"""Webhook callback signing (HMAC-SHA256 checksum) and transactional file outbox."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import hashlib
import hmac
import logging
import os
from pathlib import Path
import time
from typing import Any, Callable, Mapping
import uuid

import httpx

from .config import CallbackFormat, Settings
from .facts import FactStore, hash_key
from .logging_setup import log_event, redact_url
from .models import CallbackDelivery

logger = logging.getLogger("sber_mock.callbacks")


def _stringify_param(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def build_checksum_string(params: Mapping[str, Any]) -> str:
    """Build Sberbank semicolon-separated canonical string sorted alphabetically by key."""
    keys = sorted(key for key in params if key != "checksum" and params[key] is not None)
    return "".join(f"{key};{_stringify_param(params[key])};" for key in keys)


def compute_callback_checksum(params: Mapping[str, Any], secret: str) -> str:
    """Compute uppercase hex HMAC-SHA256 checksum for Sberbank acquiring callbacks."""
    raw = build_checksum_string(params)
    digest = hmac.new(secret.encode("utf-8"), raw.encode("utf-8"), hashlib.sha256).hexdigest()
    return digest.upper()


def verify_callback_checksum(params: Mapping[str, Any], secret: str, checksum: str) -> bool:
    """Verify an incoming callback checksum using constant-time comparison."""
    if not secret or not checksum:
        return False
    expected = compute_callback_checksum(params, secret)
    return hmac.compare_digest(expected, checksum.strip().upper())


@dataclass
class CallbackTarget:
    url: str
    secret: str
    fmt: CallbackFormat


class CallbackDispatcher:
    """HTTP transport wrapper that signs acquiring callbacks with HMAC-SHA256."""

    def __init__(
        self,
        retries: int = 3,
        retry_delay: float = 0.5,
        timeout: float = 5.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.retries = max(1, retries)
        self.retry_delay = max(0.0, retry_delay)
        self.timeout = timeout
        self.transport = transport

    @staticmethod
    def build_signed_request(
        *,
        order_id: str,
        order_number: str,
        operation: str,
        status: int,
        target: CallbackTarget,
    ) -> tuple[dict[str, Any], dict[str, str], str | None]:
        base_payload: dict[str, Any] = {
            "mdOrder": order_id,
            "orderNumber": order_number,
            "operation": operation,
            "status": status,
        }
        checksum = (
            compute_callback_checksum(base_payload, target.secret) if target.secret else None
        )
        headers: dict[str, str] = {"User-Agent": "sber-acquiring-mock/0.1"}
        if checksum:
            headers["X-Callback-Checksum"] = checksum

        recorded_payload = dict(base_payload)
        if target.fmt in ("json_checksum", "legacy_hmac") and checksum:
            recorded_payload["checksum"] = checksum
        return recorded_payload, headers, checksum

    async def _send_attempt(
        self,
        client: httpx.AsyncClient,
        target: CallbackTarget,
        payload: dict[str, Any],
        headers: dict[str, str],
    ) -> tuple[bool, int | None, str | None]:
        try:
            if target.fmt == "legacy_hmac":
                response = await client.get(target.url, params=payload, headers=headers)
            else:
                response = await client.post(target.url, json=payload, headers=headers)
            if response.is_success:
                return True, response.status_code, None
            return False, response.status_code, f"HTTP {response.status_code}"
        except httpx.HTTPError as exc:
            return False, None, str(exc)

    async def send_once(
        self,
        *,
        order_id: str,
        order_number: str,
        operation: str,
        status: int,
        target: CallbackTarget,
    ) -> tuple[bool, int | None, str | None, str | None, dict[str, Any]]:
        """Execute a single HTTP callback attempt."""
        payload, headers, checksum = self.build_signed_request(
            order_id=order_id,
            order_number=order_number,
            operation=operation,
            status=status,
            target=target,
        )
        async with httpx.AsyncClient(timeout=self.timeout, transport=self.transport) as client:
            succeeded, http_status, last_error = await self._send_attempt(
                client, target, payload, headers
            )
        return succeeded, http_status, last_error, checksum, payload

    async def dispatch(
        self,
        *,
        order_id: str,
        order_number: str,
        operation: str,
        status: int,
        target: CallbackTarget,
    ) -> CallbackDelivery:
        """Direct multi-attempt dispatcher helper preserved for standalone callers."""
        payload, headers, checksum = self.build_signed_request(
            order_id=order_id,
            order_number=order_number,
            operation=operation,
            status=status,
            target=target,
        )
        attempts = 0
        http_status: int | None = None
        last_error: str | None = None
        succeeded = False

        async with httpx.AsyncClient(timeout=self.timeout, transport=self.transport) as client:
            for attempt in range(1, self.retries + 1):
                attempts = attempt
                succeeded, http_status, last_error = await self._send_attempt(
                    client, target, payload, headers
                )
                if succeeded:
                    break
                if attempt < self.retries and self.retry_delay > 0:
                    await asyncio.sleep(self.retry_delay * attempt)

        return CallbackDelivery(
            delivery_id=str(uuid.uuid4()),
            order_id=order_id,
            order_number=order_number,
            operation=operation,
            status=status,
            target_url=redact_url(target.url),
            format=target.fmt,
            checksum=checksum,
            attempts=attempts,
            http_status=http_status,
            success=succeeded,
            error=last_error,
            timestamp_ms=int(time.time() * 1000),
            payload=payload,
        )


class OutboxWorker:
    """Delivers callback intents backed by atomic filesystem outbox facts."""

    def __init__(
        self,
        store: FactStore,
        settings: Settings,
        dispatcher: CallbackDispatcher,
        *,
        clock: Callable[[], int] | None = None,
        attempt_timeout_ms: int | None = None,
    ) -> None:
        self.store = store
        self.settings = settings
        self.dispatcher = dispatcher
        self._clock = clock or (lambda: int(time.time() * 1000))
        self.attempt_timeout_ms = (
            attempt_timeout_ms
            if attempt_timeout_ms is not None
            else int(settings.outbox_attempt_timeout_secs * 1000)
        )
        self._last_sweep_monotonic = 0.0
        self._reconcile_offset = 0

    def _resolve_target(
        self, odir: Path, intent: Mapping[str, Any]
    ) -> CallbackTarget | None:
        merchant_name = str(intent.get("merchant") or "")
        merchant = self.settings.merchants.get(merchant_name)
        secret = (
            (merchant.callback_secret if merchant and merchant.callback_secret else None)
            or self.settings.callback_secret
        )
        fmt = str(intent.get("fmt") or self.settings.callback_format)

        url: str | None = intent.get("url")
        if not url and intent.get("url_source") == "order":
            order_fact = self.store.get(odir, "order")
            if order_fact and order_fact.get("dynamic_callback_url"):
                url = str(order_fact["dynamic_callback_url"])
            elif order_fact and order_fact.get("urls_in_meta"):
                meta_fact = self.store.get(odir, "meta")
                if meta_fact and meta_fact.get("dynamic_callback_url"):
                    url = str(meta_fact["dynamic_callback_url"])
        if not url:
            url = (merchant.callback_url if merchant else None) or self.settings.callback_url
        if not url:
            return None

        return CallbackTarget(
            url=str(url),
            secret=secret,
            fmt=fmt,  # type: ignore[arg-type]
        )

    def _delivery_from_state(self, odir: Path, state: dict[str, Any]) -> CallbackDelivery:
        intent = state["intent"]
        tries = state["tries"]
        done = state["done"]
        stop = state["stop"]

        order_id = str(intent["key"])
        order_number = str(intent["order_number"])
        operation = str(intent["operation"])
        status = int(intent["status"])
        target = self._resolve_target(odir, intent)
        fmt = target.fmt if target else str(intent.get("fmt") or self.settings.callback_format)
        if target is not None:
            payload, _, checksum = self.dispatcher.build_signed_request(
                order_id=order_id,
                order_number=order_number,
                operation=operation,
                status=status,
                target=target,
            )
            display_url = redact_url(target.url)
        else:
            payload = {
                "mdOrder": order_id,
                "orderNumber": order_number,
                "operation": operation,
                "status": status,
            }
            checksum = None
            display_url = ""

        if done is not None:
            success = True
            http_status = done.get("http_status")
            error = None
            ts_ms = int(done.get("ts_ms") or intent.get("due_at_ms") or 0)
        elif stop is not None:
            success = False
            http_status = stop.get("last_http_status")
            error = str(stop.get("last_error") or stop.get("reason") or "Stopped")
            ts_ms = int(stop.get("ts_ms") or intent.get("due_at_ms") or 0)
        elif tries:
            success = False
            http_status = None
            error = "In-flight"
            ts_ms = int(tries[-1][1].get("started_at_ms") or intent.get("due_at_ms") or 0)
        else:
            success = False
            http_status = None
            error = "Queued"
            ts_ms = int(intent.get("due_at_ms") or 0)

        return CallbackDelivery(
            delivery_id=str(intent["delivery_id"]),
            order_id=order_id,
            order_number=order_number,
            operation=operation,
            status=status,
            target_url=display_url,
            format=fmt,
            checksum=checksum,
            attempts=len(tries),
            http_status=http_status,
            success=success,
            error=error,
            timestamp_ms=ts_ms,
            payload=payload,
        )

    def _decide_next_attempt(
        self,
        state: dict[str, Any],
        now_ms: int,
        *,
        own_failed_try: int | None = None,
    ) -> tuple[str, int]:
        """Single shared eligibility decision used by both fast-path delivery and sweep()."""
        if state["done"] is not None or state["stop"] is not None:
            return "done_or_stop", 0

        intent = state["intent"]
        due_at_ms = int(intent.get("due_at_ms") or 0)
        if due_at_ms > now_ms:
            return "wait_due", 0

        mode = str(intent.get("mode") or "at_least_once")
        max_tries = 1 if mode == "at_most_once" else max(1, int(intent.get("max_tries") or 1))
        tries = state["tries"]
        if not tries:
            return "claim", 1

        last_n, last_try = tries[-1]
        elapsed_ms = now_ms - int(last_try.get("started_at_ms") or 0)
        if own_failed_try != last_n and elapsed_ms < self.attempt_timeout_ms:
            return "in_flight", 0

        if mode == "at_most_once":
            return "stop_at_most_once", last_n
        if last_n >= max_tries:
            return "stop_exhausted", last_n
        return "claim", last_n + 1

    async def deliver_intent(self, order_id: str, name: str) -> CallbackDelivery | None:
        """Fast-path async delivery for a single outbox intent."""
        odir = self.store.order_dir(order_id)
        order_hash = odir.name
        own_failed_try: int | None = None

        while True:
            state = self.store.read_outbox_state(odir, name)
            if state is None:
                return None

            intent = state["intent"]
            now_ms = self._clock()
            action, num = self._decide_next_attempt(
                state, now_ms, own_failed_try=own_failed_try
            )
            if action == "done_or_stop":
                self.store.remove_outbox_ptr(order_hash, name)
                break
            if action in ("wait_due", "in_flight"):
                return self._delivery_from_state(odir, state)
            if action == "stop_at_most_once":
                self.store.mark_outbox_stop(
                    order_id,
                    name,
                    {"reason": "at_most_once_claimed", "attempts": num, "ts_ms": now_ms},
                    ts_ms=now_ms,
                )
                break
            if action == "stop_exhausted":
                self.store.mark_outbox_stop(
                    order_id,
                    name,
                    {"reason": "exhausted", "attempts": num, "ts_ms": now_ms},
                    ts_ms=now_ms,
                )
                break

            target = self._resolve_target(odir, intent)
            if target is None:
                self.store.mark_outbox_stop(
                    order_id,
                    name,
                    {"reason": "missing_target_url", "attempts": 0, "ts_ms": now_ms},
                    ts_ms=now_ms,
                )
                break

            claimed, _ = self.store.claim_outbox_try(order_id, name, num, now_ms)
            if not claimed:
                # Another worker just claimed this attempt; exit without racing the next try.
                break

            mode = str(intent.get("mode") or "at_least_once")
            max_tries = 1 if mode == "at_most_once" else max(1, int(intent.get("max_tries") or 1))
            retry_delay_ms = max(0, int(intent.get("retry_delay_ms") or 0))

            succeeded, http_status, last_error, _, _ = await self.dispatcher.send_once(
                order_id=order_id,
                order_number=str(intent["order_number"]),
                operation=str(intent["operation"]),
                status=int(intent["status"]),
                target=target,
            )
            finish_ms = self._clock()
            if succeeded:
                self.store.mark_outbox_done(
                    order_id,
                    name,
                    {"try_n": num, "http_status": http_status, "ts_ms": finish_ms},
                    ts_ms=finish_ms,
                )
                log_event(
                    logger,
                    logging.INFO,
                    "callback.delivered",
                    pid=os.getpid(),
                    order_id=order_id,
                    order_number=str(intent["order_number"]),
                    operation=str(intent["operation"]),
                    target_url=target.url,
                    format=target.fmt,
                    attempts=num,
                    http_status=http_status,
                )
                break

            if mode == "at_most_once" or num >= max_tries:
                reason = "at_most_once_failed" if mode == "at_most_once" else "exhausted"
                self.store.mark_outbox_stop(
                    order_id,
                    name,
                    {
                        "reason": reason,
                        "last_http_status": http_status,
                        "last_error": last_error,
                        "attempts": num,
                        "ts_ms": finish_ms,
                    },
                    ts_ms=finish_ms,
                )
                log_event(
                    logger,
                    logging.WARNING,
                    "callback.failed",
                    pid=os.getpid(),
                    order_id=order_id,
                    order_number=str(intent["order_number"]),
                    operation=str(intent["operation"]),
                    target_url=target.url,
                    format=target.fmt,
                    attempts=num,
                    http_status=http_status,
                    error=last_error,
                )
                break

            own_failed_try = num
            if retry_delay_ms > 0:
                await asyncio.sleep((retry_delay_ms / 1000.0) * num)

        latest = self.store.read_outbox_state(odir, name)
        return self._delivery_from_state(odir, latest) if latest else None

    def reconcile_order_dir(self, odir: Path) -> None:
        """Reconstruct missing outbox intents from committed facts and restore missing .ptr files."""
        order_fact = self.store.get(odir, "order")
        if order_fact is not None:
            order_id = str(order_fact["key"])
            order_number = str(order_fact["order_number"])
            merchant = str(order_fact["merchant"])

            has_dynamic = bool(order_fact.get("dynamic_callback_url"))
            if not has_dynamic and order_fact.get("urls_in_meta"):
                meta_fact = self.store.get(odir, "meta")
                has_dynamic = bool(meta_fact and meta_fact.get("dynamic_callback_url"))
            url_source = "order" if has_dynamic else "default"

            def _ensure_fact_outbox(
                fact: Mapping[str, Any] | None,
                name: str,
                operation: str,
                status: int,
                due_at_ms: int,
            ) -> None:
                if not fact or not fact.get("cb_expected") or not fact.get("cb_delivery_id"):
                    return
                if self.store.get(odir, f"outbox_{name}") is not None:
                    return
                mode = str(fact.get("cb_mode") or "at_least_once")
                fmt = str(fact.get("cb_fmt") or self.settings.callback_format)
                created, actual = self.store.create_outbox_intent(
                    order_id,
                    name,
                    {
                        "delivery_id": str(fact["cb_delivery_id"]),
                        "order_number": order_number,
                        "merchant": merchant,
                        "operation": operation,
                        "status": status,
                        "url_source": url_source,
                        "fmt": fmt,
                        "mode": mode,
                        "max_tries": (
                            1 if mode == "at_most_once" else self.settings.callback_retries
                        ),
                        "retry_delay_ms": int(self.settings.callback_retry_delay * 1000),
                    },
                    due_at_ms=due_at_ms,
                    ts_ms=due_at_ms,
                )
                if created:
                    self.store.put_index_once(
                        "delivery",
                        str(actual["delivery_id"]),
                        {"order_id": order_id, "outbox_name": name},
                        ts_ms=due_at_ms,
                    )

            _ensure_fact_outbox(
                order_fact, "cb_created", "created", 1, int(order_fact["created_at_ms"])
            )

            confirmed = self.store.get(odir, "confirmed")
            if confirmed is not None:
                outcome = str(confirmed.get("outcome") or "")
                cts = int(confirmed["ts_ms"])
                if outcome == "success":
                    op = str(confirmed.get("op") or "deposited")
                    _ensure_fact_outbox(
                        confirmed,
                        "cb_approved" if op == "approved" else "cb_deposited",
                        op,
                        1,
                        cts,
                    )
                elif outcome == "decline":
                    _ensure_fact_outbox(confirmed, "cb_declined", "declined", 0, cts)
                elif outcome == "expired":
                    _ensure_fact_outbox(
                        confirmed, "cb_expired", "declinedByTimeout", 0, cts
                    )

            for _, tf in self.store.list_numbered(odir, "txn"):
                top = str(tf.get("op") or "")
                tts = int(tf["ts_ms"])
                if top == "deposit":
                    _ensure_fact_outbox(tf, "cb_deposited", "deposited", 1, tts)
                elif top == "reverse":
                    _ensure_fact_outbox(tf, "cb_reversed", "reversed", 1, tts)
                elif top == "refund":
                    _ensure_fact_outbox(
                        tf, f"cb_refund_{int(tf['refund_n'])}", "refunded", 1, tts
                    )

        for name in self.store.list_outbox_names_in_dir(odir):
            state = self.store.read_outbox_state(odir, name)
            if state and state["done"] is None and state["stop"] is None:
                intent = state["intent"]
                self.store.ensure_outbox_ptr(
                    str(intent["key"]),
                    odir.name,
                    name,
                    int(intent.get("due_at_ms") or 0),
                )

    async def sweep(
        self, *, force: bool = False, reconcile_limit: int | None = 50
    ) -> int:
        """Pick up due/orphaned outbox pointers across worker restarts or crashes."""
        now_mono = time.monotonic()
        if not force and (now_mono - self._last_sweep_monotonic) < 1.0:
            return 0
        self._last_sweep_monotonic = now_mono

        # Reconcile committed facts & restore missing .ptr files using a rotating cursor
        order_dirs = self.store.list_order_dirs()
        if order_dirs:
            if reconcile_limit is None or reconcile_limit >= len(order_dirs):
                batch = order_dirs
                self._reconcile_offset = 0
            elif reconcile_limit > 0:
                if self._reconcile_offset >= len(order_dirs):
                    self._reconcile_offset = 0
                end = self._reconcile_offset + reconcile_limit
                batch = order_dirs[self._reconcile_offset : end]
                self._reconcile_offset = 0 if end >= len(order_dirs) else end
            else:
                batch = []
            for odir in batch:
                self.reconcile_order_dir(odir)

        executed = 0
        now_ms = self._clock()
        for _, ptr_data in self.store.list_outbox_ptrs():
            order_hash = str(ptr_data.get("order_hash") or "")
            name = str(ptr_data.get("name") or "")
            if not order_hash or not name:
                continue

            odir = self.store.order_dir_by_hash(order_hash)
            state = self.store.read_outbox_state(odir, name)
            if state is None:
                self.store.remove_outbox_ptr(order_hash, name)
                continue

            intent = state["intent"]
            order_id = str(intent["key"])
            action, num = self._decide_next_attempt(state, now_ms)
            if action == "done_or_stop":
                self.store.remove_outbox_ptr(order_hash, name)
                continue
            if action in ("wait_due", "in_flight"):
                continue
            if action == "stop_at_most_once":
                self.store.mark_outbox_stop(
                    order_id,
                    name,
                    {"reason": "at_most_once_claimed", "attempts": num, "ts_ms": now_ms},
                    ts_ms=now_ms,
                )
                continue
            if action == "stop_exhausted":
                self.store.mark_outbox_stop(
                    order_id,
                    name,
                    {"reason": "exhausted", "attempts": num, "ts_ms": now_ms},
                    ts_ms=now_ms,
                )
                continue

            target = self._resolve_target(odir, intent)
            if target is None:
                self.store.mark_outbox_stop(
                    order_id,
                    name,
                    {"reason": "missing_target_url", "attempts": 0, "ts_ms": now_ms},
                    ts_ms=now_ms,
                )
                continue

            claimed, _ = self.store.claim_outbox_try(order_id, name, num, now_ms)
            if not claimed:
                continue

            executed += 1
            mode = str(intent.get("mode") or "at_least_once")
            max_tries = (
                1 if mode == "at_most_once" else max(1, int(intent.get("max_tries") or 1))
            )
            succeeded, http_status, last_error, _, _ = await self.dispatcher.send_once(
                order_id=order_id,
                order_number=str(intent["order_number"]),
                operation=str(intent["operation"]),
                status=int(intent["status"]),
                target=target,
            )
            finish_ms = self._clock()
            if succeeded:
                self.store.mark_outbox_done(
                    order_id,
                    name,
                    {"try_n": num, "http_status": http_status, "ts_ms": finish_ms},
                    ts_ms=finish_ms,
                )
                log_event(
                    logger,
                    logging.INFO,
                    "callback.delivered",
                    pid=os.getpid(),
                    order_id=order_id,
                    order_number=str(intent["order_number"]),
                    operation=str(intent["operation"]),
                    target_url=target.url,
                    format=target.fmt,
                    attempts=num,
                    http_status=http_status,
                )
            elif mode == "at_most_once" or num >= max_tries:
                self.store.mark_outbox_stop(
                    order_id,
                    name,
                    {
                        "reason": "at_most_once_failed" if mode == "at_most_once" else "exhausted",
                        "last_http_status": http_status,
                        "last_error": last_error,
                        "attempts": num,
                        "ts_ms": finish_ms,
                    },
                    ts_ms=finish_ms,
                )
                log_event(
                    logger,
                    logging.WARNING,
                    "callback.failed",
                    pid=os.getpid(),
                    order_id=order_id,
                    order_number=str(intent["order_number"]),
                    operation=str(intent["operation"]),
                    target_url=target.url,
                    format=target.fmt,
                    attempts=num,
                    http_status=http_status,
                    error=last_error,
                )

        return executed

    def list_deliveries(self) -> list[CallbackDelivery]:
        """Read all callback deliveries directly from disk across all workers."""
        items: list[tuple[int, str, CallbackDelivery]] = []
        for odir in self.store.list_order_dirs():
            for name in self.store.list_outbox_names_in_dir(odir):
                state = self.store.read_outbox_state(odir, name)
                if state is None:
                    continue
                delivery = self._delivery_from_state(odir, state)
                items.append((delivery.timestamp_ms, str(state["intent"]["ts"]), delivery))
        items.sort(key=lambda row: (row[0], row[1]), reverse=True)
        return [row[2] for row in items]

    def find_delivery(self, delivery_id: str) -> tuple[str, str, dict[str, Any]] | None:
        idx = self.store.get_index("delivery", delivery_id)
        if not idx:
            return None
        order_id = str(idx["order_id"])
        name = str(idx["outbox_name"])
        state = self.store.read_outbox_state(self.store.order_dir(order_id), name)
        if not state:
            return None
        return order_id, name, state

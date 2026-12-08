"""Stateless acquiring gateway finite-state machine backed by immutable fact files."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hmac
import logging
import os
from pathlib import Path
import random
import re
import shutil
import time
from typing import Any, Callable
from urllib.parse import urlsplit
import uuid

from .cards import (
    PUBLIC_TEST_CARDS,
    evaluate_binding_profile,
    evaluate_card,
    is_card_expired,
)
from .config import MerchantCredential, Settings
from .facts import (
    FactStore,
    hash_key,
    make_idempotency_key,
    make_order_number_key,
)
from .logging_setup import log_event
from .models import (
    STATE_NAMES,
    BindingState,
    OperationRecord,
    OrderState,
    OrderStatusCode,
)

logger = logging.getLogger("sber_mock.engine")

_EXPIRATION_DATE_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?$"
)
_HOT_URL_MAX_LEN = 150


@dataclass
class EngineResult:
    response: dict[str, Any]
    outbox_intents: list[tuple[str, str]]


class GatewayEngine:
    """Stateless acquiring FSM projecting order and binding state directly from FactStore."""

    def __init__(
        self,
        settings: Settings,
        store: FactStore,
        clock: Callable[[], int] | None = None,
    ) -> None:
        self.settings = settings
        self.store = store
        self._clock = clock or (lambda: int(time.time() * 1000))

    def _now_ms(self) -> int:
        return self._clock()

    def _now_dt(self) -> datetime:
        return datetime.fromtimestamp(self._now_ms() / 1000.0, tz=timezone.utc)

    # ------------------------------------------------------------------
    # Validation helpers
    # ------------------------------------------------------------------
    @staticmethod
    def _idem_digest(idempotency_key: str | None) -> str | None:
        if not idempotency_key:
            return None
        return hash_key(idempotency_key)[:32]

    @staticmethod
    def _card_fingerprint(
        merchant: str, client_id: str | None, raw_pan: str, expiration_yyyymm: str
    ) -> str:
        digits = "".join(ch for ch in raw_pan if ch.isdigit())
        return hash_key(f"{merchant}\0{client_id or ''}\0{digits}\0{expiration_yyyymm}")[:24]

    def _validate_http_url(
        self,
        url: Any,
        field_name: str,
        *,
        enforce_callback_allowlist: bool = False,
    ) -> str | None:
        if not isinstance(url, str) or not url.strip():
            return f"{field_name} must be a non-empty URL"
        try:
            parts = urlsplit(url.strip())
        except ValueError:
            return f"Invalid URL in {field_name}"
        if parts.scheme.lower() not in ("http", "https") or not parts.netloc or not parts.hostname:
            return f"{field_name} must be an http(s) URL with a valid host"
        if enforce_callback_allowlist and self.settings.allowed_callback_hosts:
            if parts.hostname.lower() not in self.settings.allowed_callback_hosts:
                return f"{field_name} host is not allowed"
        return None

    @staticmethod
    def _parse_expiration_date_ms(raw: Any) -> tuple[int | None, str | None]:
        if not isinstance(raw, str) or not _EXPIRATION_DATE_RE.fullmatch(raw.strip()):
            return None, "Invalid expirationDate format (expected YYYY-MM-DDTHH:MM:SS)"
        text = raw.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            return None, "Invalid expirationDate value"
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000), None

    # ------------------------------------------------------------------
    # Pure disk state projection (no in-memory entity caches)
    # ------------------------------------------------------------------
    def _project_order_dir_with_txns(
        self, odir: Path, *, include_meta: bool = False
    ) -> tuple[OrderState | None, list[tuple[int, dict[str, Any]]]]:
        order_fact = self.store.get(odir, "order")
        if order_fact is None:
            return None, []

        need_meta = bool(
            (include_meta and order_fact.get("has_meta")) or order_fact.get("urls_in_meta")
        )
        meta_fact = self.store.get(odir, "meta") if need_meta else None

        if order_fact.get("urls_in_meta"):
            return_url = str((meta_fact or {}).get("return_url") or "")
            fail_url = (meta_fact or {}).get("fail_url")
            dynamic_callback_url = (meta_fact or {}).get("dynamic_callback_url")
        else:
            return_url = str(order_fact.get("return_url") or "")
            fail_url = order_fact.get("fail_url")
            dynamic_callback_url = order_fact.get("dynamic_callback_url")

        order = OrderState(
            order_id=str(order_fact["key"]),
            order_number=str(order_fact["order_number"]),
            merchant=str(order_fact["merchant"]),
            terminal_id=str(order_fact["terminal_id"]),
            amount=int(order_fact["amount_minor"]),
            currency=str(order_fact.get("currency") or "643"),
            return_url=return_url,
            fail_url=fail_url,
            two_stage=bool(order_fact["two_stage"]),
            description=str((meta_fact or {}).get("description") or ""),
            language=str((meta_fact or {}).get("language") or "ru"),
            client_id=order_fact.get("client_id"),
            email=(meta_fact or {}).get("email"),
            phone=(meta_fact or {}).get("phone"),
            ip=(meta_fact or {}).get("ip"),
            json_params=(meta_fact or {}).get("json_params"),
            order_bundle=(meta_fact or {}).get("order_bundle"),
            dynamic_callback_url=dynamic_callback_url,
            binding_id=order_fact.get("binding_id"),
            created_at_ms=int(order_fact["created_at_ms"]),
            expires_at_ms=int(order_fact["expires_at_ms"]),
            status=OrderStatusCode.CREATED,
            action_code=0,
            action_code_description="Order registered",
        )
        order.operations.append(
            OperationRecord(
                operation="registered",
                amount=order.amount,
                status="SUCCESS",
                created_at_ms=order.created_at_ms,
                op_type=None,
            )
        )

        acs_fact = self.store.get(odir, "acs")
        if acs_fact is not None:
            order.status = OrderStatusCode.ACS_PENDING
            order.action_code = 0
            order.action_code_description = "3-D Secure challenge initiated"
            order.masked_pan = acs_fact.get("masked_pan")
            order.card_expiration = acs_fact.get("card_expiration")
            order.payment_system = acs_fact.get("payment_system")
            order.cardholder_name = acs_fact.get("cardholder_name")
            order.pending_3ds_code = str(acs_fact.get("acs_code") or "111111")
            order.pending_card = {
                "profile": str(acs_fact.get("profile") or "generic"),
                "card_fp": str(acs_fact.get("card_fp") or ""),
                "approved": bool(acs_fact.get("approved", True)),
                "action_code": int(acs_fact.get("action_code", 0)),
                "action_description": str(acs_fact.get("action_description") or "Approved"),
                "expiration_yyyymm": str(acs_fact.get("card_expiration") or ""),
                "payment_system": str(acs_fact.get("payment_system") or "MIR"),
                "masked_pan": str(acs_fact.get("masked_pan") or ""),
                "cardholder_name": acs_fact.get("cardholder_name"),
            }
            order.operations.append(
                OperationRecord(
                    operation="3ds_initiated",
                    amount=order.amount,
                    status="PENDING",
                    created_at_ms=int(acs_fact["ts_ms"]),
                    op_type=None,
                )
            )

        confirmed_fact = self.store.get(odir, "confirmed")
        if confirmed_fact is not None:
            order.pending_3ds_code = None
            order.pending_card = None
            outcome = str(confirmed_fact.get("outcome") or "")
            ts_ms = int(confirmed_fact["ts_ms"])

            if outcome in {"decline", "expired"}:
                order.status = OrderStatusCode.DECLINED
                order.action_code = int(confirmed_fact["action_code"])
                order.action_code_description = str(confirmed_fact["description"])
                if confirmed_fact.get("masked_pan"):
                    order.masked_pan = confirmed_fact["masked_pan"]
                if confirmed_fact.get("card_expiration"):
                    order.card_expiration = confirmed_fact["card_expiration"]
                if confirmed_fact.get("payment_system"):
                    order.payment_system = confirmed_fact["payment_system"]
                order.operations.append(
                    OperationRecord(
                        operation="expired" if outcome == "expired" else "declined",
                        amount=order.amount,
                        status="DECLINED",
                        created_at_ms=ts_ms,
                        action_code=order.action_code,
                        note=order.action_code_description,
                        op_type="AUTHORIZATION",
                    )
                )
            elif outcome == "success":
                op = str(confirmed_fact.get("op") or "deposited")
                amt_minor = int(confirmed_fact.get("amount_minor", order.amount))
                order.action_code = 0
                order.action_code_description = "Approved"
                if confirmed_fact.get("approval_code"):
                    order.approval_code = confirmed_fact["approval_code"]
                if confirmed_fact.get("auth_ref_num"):
                    order.auth_ref_num = confirmed_fact["auth_ref_num"]
                order.auth_date_time_ms = ts_ms
                if confirmed_fact.get("masked_pan"):
                    order.masked_pan = confirmed_fact["masked_pan"]
                if confirmed_fact.get("card_expiration"):
                    order.card_expiration = confirmed_fact["card_expiration"]
                if confirmed_fact.get("payment_system"):
                    order.payment_system = confirmed_fact["payment_system"]
                if confirmed_fact.get("cardholder_name") is not None:
                    order.cardholder_name = confirmed_fact["cardholder_name"]
                if confirmed_fact.get("eci") is not None:
                    order.eci = int(confirmed_fact["eci"])
                if confirmed_fact.get("binding_id"):
                    order.binding_id = confirmed_fact["binding_id"]

                if op == "approved":
                    order.status = OrderStatusCode.APPROVED
                    order.approved_amount = amt_minor
                    order.operations.append(
                        OperationRecord(
                            operation="approved",
                            amount=amt_minor,
                            status="SUCCESS",
                            created_at_ms=ts_ms,
                            action_code=0,
                            op_type="PREAUTHORIZATION",
                            approval_code=order.approval_code,
                            reference_number=order.auth_ref_num,
                        )
                    )
                else:
                    order.status = OrderStatusCode.DEPOSITED
                    order.approved_amount = order.amount
                    order.deposited_amount = amt_minor
                    order.deposited_date_ms = ts_ms
                    order.operations.append(
                        OperationRecord(
                            operation="deposited",
                            amount=amt_minor,
                            status="SUCCESS",
                            created_at_ms=ts_ms,
                            action_code=0,
                            op_type="AUTHORIZATION",
                            approval_code=order.approval_code,
                            reference_number=order.auth_ref_num,
                        )
                    )

        txns = self.store.list_numbered(odir, "txn")
        for _, t_fact in txns:
            t_op = str(t_fact.get("op") or "")
            t_amount = int(t_fact["amount_minor"])
            t_ts = int(t_fact["ts_ms"])
            if t_op == "deposit":
                order.status = OrderStatusCode.DEPOSITED
                if order.approved_amount == 0:
                    order.approved_amount = order.amount
                order.deposited_amount = t_amount
                order.deposited_date_ms = t_ts
                order.action_code = 0
                order.action_code_description = "Approved"
                order.operations.append(
                    OperationRecord(
                        operation="deposited",
                        amount=t_amount,
                        status="SUCCESS",
                        created_at_ms=t_ts,
                        action_code=0,
                        op_type="COMPLETION",
                        approval_code=order.approval_code,
                        reference_number=order.auth_ref_num,
                    )
                )
            elif t_op == "reverse":
                if t_amount >= max(order.deposited_amount, order.approved_amount):
                    order.status = OrderStatusCode.REVERSED
                    order.approved_amount = 0
                    order.deposited_amount = 0
                else:
                    if order.deposited_amount > 0:
                        order.deposited_amount = max(0, order.deposited_amount - t_amount)
                    else:
                        order.approved_amount = max(0, order.approved_amount - t_amount)
                    if order.deposited_amount == 0 and order.approved_amount == 0:
                        order.status = OrderStatusCode.REVERSED
                order.action_code = 0
                order.action_code_description = "Reversed"
                order.operations.append(
                    OperationRecord(
                        operation="reversed",
                        amount=t_amount,
                        status="SUCCESS",
                        created_at_ms=t_ts,
                        action_code=0,
                        op_type="REVERSAL",
                        reference_number=order.auth_ref_num,
                    )
                )
            elif t_op == "refund":
                order.status = OrderStatusCode.REFUNDED
                order.refunded_amount += t_amount
                order.refunded_date_ms = t_ts
                order.action_code = 0
                order.action_code_description = "Refunded"
                order.operations.append(
                    OperationRecord(
                        operation="refunded",
                        amount=t_amount,
                        status="SUCCESS",
                        created_at_ms=t_ts,
                        action_code=0,
                        op_type="REFUND",
                        reference_number=order.auth_ref_num,
                    )
                )

        return order, txns

    def _project_order_dir(
        self, odir: Path, *, include_meta: bool = False
    ) -> OrderState | None:
        order, _ = self._project_order_dir_with_txns(odir, include_meta=include_meta)
        return order

    def _load_order(
        self, order_id: str, *, include_meta: bool = False
    ) -> OrderState | None:
        if not order_id:
            return None
        return self._project_order_dir(
            self.store.order_dir(order_id), include_meta=include_meta
        )

    def _binding_from_fact(self, fact: dict[str, Any]) -> BindingState:
        binding_id = str(fact["key"])
        events = self.store.list_numbered(
            self.store.binding_state_dir(binding_id),
            "event_binding",
        )
        active = bool(events[-1][1]["active"]) if events else True
        return BindingState(
            binding_id=binding_id,
            merchant=str(fact["merchant"]),
            client_id=str(fact["client_id"]),
            masked_pan=str(fact["masked_pan"]),
            expiry_date=str(fact["expiry_date"]),
            payment_system=str(fact["payment_system"]),
            card_profile=str(fact.get("card_profile") or "generic"),
            card_fingerprint=str(fact.get("card_fingerprint") or ""),
            active=active,
            created_at_ms=int(fact.get("ts_ms") or 0),
            initial_order_id=fact.get("initial_order_id"),
        )

    def _load_binding(self, binding_id: str) -> BindingState | None:
        if not binding_id:
            return None
        fact = self.store.get_index("binding", binding_id)
        if fact is None:
            return None
        return self._binding_from_fact(fact)

    # ------------------------------------------------------------------
    # Auth, callback intent creation, and parameter validation helpers
    # ------------------------------------------------------------------
    def authenticate(self, username: Any, password: Any) -> MerchantCredential | None:
        if (
            not isinstance(username, str)
            or not isinstance(password, str)
            or not username
            or not password
        ):
            return None
        cred = self.settings.merchants.get(username)
        if cred is None:
            return None
        if hmac.compare_digest(cred.password.encode("utf-8"), password.encode("utf-8")):
            return cred
        return None

    @staticmethod
    def _auth_error() -> EngineResult:
        return EngineResult(
            response={"errorCode": "5", "errorMessage": "Access denied"},
            outbox_intents=[],
        )

    def _resolve_callback_url_and_fmt(self, order: OrderState) -> tuple[str, str] | None:
        merchant = self.settings.merchants.get(order.merchant)
        url = (
            order.dynamic_callback_url
            or (merchant.callback_url if merchant else None)
            or self.settings.callback_url
        )
        if not url:
            return None
        return url, self.settings.callback_format

    def _write_outbox_from_fact(
        self,
        order: OrderState,
        outbox_name: str,
        operation: str,
        status: int,
        delivery_id: str,
        fmt: str,
        now_ms: int,
        *,
        mode: str = "at_least_once",
    ) -> tuple[str, str] | None:
        url_source = "order" if order.dynamic_callback_url else "default"
        created, actual = self.store.create_outbox_intent(
            order.order_id,
            outbox_name,
            {
                "delivery_id": delivery_id,
                "order_number": order.order_number,
                "merchant": order.merchant,
                "operation": operation,
                "status": status,
                "url_source": url_source,
                "fmt": fmt,
                "mode": mode,
                "max_tries": 1 if mode == "at_most_once" else self.settings.callback_retries,
                "retry_delay_ms": int(self.settings.callback_retry_delay * 1000),
            },
            due_at_ms=now_ms,
            ts_ms=now_ms,
        )
        if created:
            self.store.put_index_once(
                "delivery",
                str(actual["delivery_id"]),
                {"order_id": order.order_id, "outbox_name": outbox_name},
                ts_ms=now_ms,
            )
            return (order.order_id, outbox_name)
        return None

    def _expire_if_needed(
        self, order: OrderState, *, include_meta: bool = False
    ) -> tuple[bool, OrderState, list[tuple[str, str]]]:
        if order.status in (OrderStatusCode.CREATED, OrderStatusCode.ACS_PENDING):
            now_ms = self._now_ms()
            if now_ms > order.expires_at_ms:
                cb_target = self._resolve_callback_url_and_fmt(order)
                cb_delivery_id = str(uuid.uuid4()) if cb_target else None
                created, _ = self.store.put_order_fact(
                    order.order_id,
                    "confirmed",
                    {
                        "outcome": "expired",
                        "action_code": -2007,
                        "description": "Order payment session expired",
                        "ts_ms": now_ms,
                        "cb_expected": True if cb_target else None,
                        "cb_delivery_id": cb_delivery_id,
                        "cb_fmt": cb_target[1] if cb_target else None,
                    },
                    ts_ms=now_ms,
                )
                updated = (
                    self._load_order(order.order_id, include_meta=include_meta)
                    or order
                )
                if created:
                    self.store.clear_processing(order.order_id)
                    log_event(
                        logger,
                        logging.INFO,
                        "order.expired",
                        pid=os.getpid(),
                        order_id=order.order_id,
                        order_number=order.order_number,
                        merchant=order.merchant,
                    )
                    if cb_target and cb_delivery_id:
                        intent = self._write_outbox_from_fact(
                            updated,
                            "cb_expired",
                            "declinedByTimeout",
                            0,
                            cb_delivery_id,
                            cb_target[1],
                            now_ms,
                        )
                        return True, updated, ([intent] if intent else [])
                    return True, updated, []
                return updated.status == OrderStatusCode.DECLINED, updated, []
        return False, order, []

    @staticmethod
    def _validate_order_bundle(order_bundle: Any, expected_amount: int) -> str | None:
        if order_bundle is None:
            return None
        if not isinstance(order_bundle, dict):
            return "orderBundle must be an object"
        cart = order_bundle.get("cartItems")
        if cart is None:
            return None
        if not isinstance(cart, dict):
            return "orderBundle.cartItems must be an object"
        items = cart.get("items")
        if items is None:
            return None
        if not isinstance(items, list):
            return "orderBundle.cartItems.items must be an array"

        explicit_sum = 0
        has_item_amounts = False
        for item in items:
            if not isinstance(item, dict):
                return "orderBundle item must be an object"
            if "itemAmount" in item:
                has_item_amounts = True
                try:
                    amt = int(item["itemAmount"])
                except (TypeError, ValueError):
                    return "Invalid itemAmount in orderBundle"
                if amt < 0:
                    return "Negative itemAmount in orderBundle"
                explicit_sum += amt
        if has_item_amounts and explicit_sum != expected_amount:
            return (
                f"orderBundle items total ({explicit_sum}) "
                f"does not match order amount ({expected_amount})"
            )
        return None

    def _find_order_for_merchant(
        self,
        merchant: str,
        order_id: Any = None,
        order_number: Any = None,
        *,
        include_meta: bool = False,
    ) -> tuple[OrderState | None, dict[str, Any] | None]:
        order: OrderState | None = None
        if isinstance(order_id, str) and order_id:
            order = self._load_order(order_id, include_meta=include_meta)
        elif isinstance(order_number, str) and order_number:
            idx = self.store.get_index(
                "order_number",
                make_order_number_key(merchant, order_number),
            )
            if idx:
                order = self._load_order(
                    str(idx["order_id"]), include_meta=include_meta
                )
        else:
            return None, {
                "errorCode": "4",
                "errorMessage": "orderId or orderNumber is required",
            }

        if order is None:
            return None, {"errorCode": "6", "errorMessage": "Order not found"}
        if order.merchant != merchant:
            return None, {"errorCode": "5", "errorMessage": "Access denied"}
        return order, None

    def _save_idempotency(
        self,
        idem_key: str | None,
        order_id: str,
        response: dict[str, Any],
        now_ms: int,
    ) -> None:
        if idem_key is not None:
            self.store.put_index_once(
                "idempotency",
                idem_key,
                {"order_id": order_id, "response": response},
                ts_ms=now_ms,
            )

    def _recover_register_idempotency(
        self,
        existing_order_id: str,
        *,
        two_stage: bool,
        idem_key: str | None,
        idem_hash: str | None,
        now_ms: int,
    ) -> dict[str, Any] | None:
        if not idem_key or not idem_hash:
            return None
        fact = self.store.get_order_fact(existing_order_id, "order")
        if (
            fact is not None
            and fact.get("idem_hash") == idem_hash
            and bool(fact.get("two_stage")) == two_stage
        ):
            rebuilt = {
                "errorCode": "0",
                "errorMessage": "Success",
                "orderId": existing_order_id,
                "formUrl": f"{self.settings.public_base_url}/pp/pay?orderId={existing_order_id}",
            }
            self._save_idempotency(idem_key, existing_order_id, rebuilt, now_ms)
            return rebuilt
        return None

    # ------------------------------------------------------------------
    # Gateway endpoints
    # ------------------------------------------------------------------
    def register_order(
        self,
        params: dict[str, Any],
        *,
        two_stage: bool,
        idempotency_key: str | None = None,
    ) -> EngineResult:
        cred = self.authenticate(params.get("userName"), params.get("password"))
        if not cred:
            return self._auth_error()

        endpoint = "registerPreAuth" if two_stage else "register"
        idem_key = (
            make_idempotency_key(cred.username, endpoint, idempotency_key)
            if idempotency_key
            else None
        )
        idem_hash = self._idem_digest(idempotency_key)
        if idem_key is not None:
            cached = self.store.get_index("idempotency", idem_key)
            if cached is not None:
                return EngineResult(response=dict(cached["response"]), outbox_intents=[])

        order_number = params.get("orderNumber")
        return_url_raw = params.get("returnUrl")
        amount_raw = params.get("amount")

        if not isinstance(order_number, str) or not order_number.strip():
            return EngineResult({"errorCode": "4", "errorMessage": "orderNumber is required"}, [])
        if not isinstance(return_url_raw, str) or not return_url_raw.strip():
            return EngineResult({"errorCode": "4", "errorMessage": "returnUrl is required"}, [])
        url_err = self._validate_http_url(return_url_raw, "returnUrl")
        if url_err:
            return EngineResult({"errorCode": "5", "errorMessage": url_err}, [])
        return_url = return_url_raw.strip()

        fail_url: str | None = None
        if "failUrl" in params and params["failUrl"] != "":
            fail_err = self._validate_http_url(params["failUrl"], "failUrl")
            if fail_err:
                return EngineResult({"errorCode": "5", "errorMessage": fail_err}, [])
            fail_url = str(params["failUrl"]).strip()

        dyn_cb_url: str | None = None
        if "dynamicCallbackUrl" in params and params["dynamicCallbackUrl"] != "":
            cb_err = self._validate_http_url(
                params["dynamicCallbackUrl"],
                "dynamicCallbackUrl",
                enforce_callback_allowlist=True,
            )
            if cb_err:
                return EngineResult({"errorCode": "5", "errorMessage": cb_err}, [])
            dyn_cb_url = str(params["dynamicCallbackUrl"]).strip()

        if isinstance(amount_raw, bool) or not isinstance(amount_raw, int) or amount_raw <= 0:
            return EngineResult(
                {"errorCode": "5", "errorMessage": "Error, value of the request parameter: amount"},
                [],
            )

        now_ms = self._now_ms()
        if "expirationDate" in params and params["expirationDate"] != "":
            expires_at_ms, exp_err = self._parse_expiration_date_ms(params["expirationDate"])
            if exp_err or expires_at_ms is None:
                return EngineResult({"errorCode": "5", "errorMessage": exp_err or "Invalid expirationDate"}, [])
        else:
            session_timeout = params.get("sessionTimeoutSecs", 1200)
            if isinstance(session_timeout, bool) or not isinstance(session_timeout, int) or session_timeout <= 0:
                return EngineResult({"errorCode": "5", "errorMessage": "Invalid sessionTimeoutSecs"}, [])
            expires_at_ms = now_ms + session_timeout * 1000

        bundle_err = self._validate_order_bundle(params.get("orderBundle"), amount_raw)
        if bundle_err:
            return EngineResult({"errorCode": "5", "errorMessage": bundle_err}, [])

        ord_num_key = make_order_number_key(cred.username, order_number)
        existing_idx = self.store.get_index("order_number", ord_num_key)
        if existing_idx is not None:
            if idem_key is not None:
                cached = self.store.get_index("idempotency", idem_key)
                if cached is not None:
                    return EngineResult(response=dict(cached["response"]), outbox_intents=[])
                recovered = self._recover_register_idempotency(
                    str(existing_idx["order_id"]),
                    two_stage=two_stage,
                    idem_key=idem_key,
                    idem_hash=idem_hash,
                    now_ms=now_ms,
                )
                if recovered is not None:
                    return EngineResult(response=recovered, outbox_intents=[])
            return EngineResult(
                {"errorCode": "1", "errorMessage": "Order with this orderNumber is already registered"},
                [],
            )

        order_id = str(uuid.uuid4())
        description = str(params.get("description") or "")
        language = str(params.get("language") or "ru")
        email = params.get("email")
        phone = params.get("phone")
        ip = params.get("ip")
        json_params = params.get("jsonParams") if isinstance(params.get("jsonParams"), dict) else None
        order_bundle = params.get("orderBundle") if isinstance(params.get("orderBundle"), dict) else None

        urls_in_meta = len(return_url) + len(fail_url or "") + len(dyn_cb_url or "") > _HOT_URL_MAX_LEN
        has_meta = bool(
            urls_in_meta
            or description
            or language != "ru"
            or email
            or phone
            or ip
            or json_params is not None
            or order_bundle is not None
        )

        # Write meta.json and order.json BEFORE publishing secondary order_number index
        if has_meta:
            self.store.put_order_fact(
                order_id,
                "meta",
                {
                    "description": description or None,
                    "language": language if language != "ru" else None,
                    "email": email,
                    "phone": phone,
                    "ip": ip,
                    "json_params": json_params,
                    "order_bundle": order_bundle,
                    "return_url": return_url if urls_in_meta else None,
                    "fail_url": fail_url if urls_in_meta else None,
                    "dynamic_callback_url": dyn_cb_url if urls_in_meta else None,
                },
                ts_ms=now_ms,
            )

        cb_url_resolved = dyn_cb_url or cred.callback_url or self.settings.callback_url
        cb_delivery_id = str(uuid.uuid4()) if cb_url_resolved else None

        self.store.put_order_fact(
            order_id,
            "order",
            {
                "order_number": order_number,
                "merchant": cred.username,
                "terminal_id": cred.terminal_id,
                "amount_minor": amount_raw,
                "currency": str(params.get("currency") or "643"),
                "return_url": None if urls_in_meta else return_url,
                "fail_url": None if urls_in_meta else fail_url,
                "dynamic_callback_url": None if urls_in_meta else dyn_cb_url,
                "two_stage": two_stage,
                "client_id": params.get("clientId"),
                "binding_id": params.get("bindingId"),
                "created_at_ms": now_ms,
                "expires_at_ms": expires_at_ms,
                "has_meta": True if has_meta else None,
                "urls_in_meta": True if urls_in_meta else None,
                "idem_hash": idem_hash,
                "cb_expected": True if cb_url_resolved else None,
                "cb_delivery_id": cb_delivery_id,
                "cb_fmt": self.settings.callback_format if cb_url_resolved else None,
            },
            ts_ms=now_ms,
        )

        claimed, actual_idx = self.store.put_index_once(
            "order_number",
            ord_num_key,
            {"order_id": order_id, "merchant": cred.username},
            ts_ms=now_ms,
        )
        if not claimed:
            shutil.rmtree(self.store.order_dir(order_id), ignore_errors=True)
            if idem_key is not None:
                cached = self.store.get_index("idempotency", idem_key)
                if cached is not None:
                    return EngineResult(response=dict(cached["response"]), outbox_intents=[])
                recovered = self._recover_register_idempotency(
                    str(actual_idx["order_id"]),
                    two_stage=two_stage,
                    idem_key=idem_key,
                    idem_hash=idem_hash,
                    now_ms=now_ms,
                )
                if recovered is not None:
                    return EngineResult(response=recovered, outbox_intents=[])
            return EngineResult(
                {"errorCode": "1", "errorMessage": "Order with this orderNumber is already registered"},
                [],
            )

        self.store.mark_processing(order_id, now_ms)
        order = self._load_order(order_id)
        assert order is not None

        response = {
            "errorCode": "0",
            "errorMessage": "Success",
            "orderId": order_id,
            "formUrl": f"{self.settings.public_base_url}/pp/pay?orderId={order_id}",
        }
        intents: list[tuple[str, str]] = []
        if cb_url_resolved and cb_delivery_id:
            intent = self._write_outbox_from_fact(
                order,
                "cb_created",
                "created",
                1,
                cb_delivery_id,
                self.settings.callback_format,
                now_ms,
            )
            if intent:
                intents.append(intent)
        self._save_idempotency(idem_key, order_id, response, now_ms)
        log_event(
            logger,
            logging.INFO,
            f"order.{endpoint}",
            pid=os.getpid(),
            merchant=cred.username,
            order_id=order_id,
            order_number=order_number,
            amount=amount_raw,
            two_stage=two_stage,
        )
        return EngineResult(response=response, outbox_intents=intents)

    def get_order_status_extended(self, params: dict[str, Any]) -> EngineResult:
        cred = self.authenticate(params.get("userName"), params.get("password"))
        if not cred:
            return self._auth_error()

        order, err = self._find_order_for_merchant(
            cred.username,
            params.get("orderId"),
            params.get("orderNumber"),
            include_meta=True,
        )
        if err or order is None:
            return EngineResult(
                response=err or {"errorCode": "6", "errorMessage": "Order not found"},
                outbox_intents=[],
            )

        _, order, intents = self._expire_if_needed(order, include_meta=True)

        payment_state = STATE_NAMES.get(order.status, "CREATED")
        api_operations = []
        for op in order.operations:
            if op.op_type is None:
                continue
            item: dict[str, Any] = {
                "date": op.created_at_ms,
                "type": op.op_type,
                "amount": op.amount,
                "actionCode": op.action_code,
            }
            if op.reference_number:
                item["referenceNumber"] = op.reference_number
            if op.approval_code:
                item["approvalCode"] = op.approval_code
            api_operations.append(item)

        payload: dict[str, Any] = {
            "errorCode": "0",
            "errorMessage": "Success",
            "orderNumber": order.order_number,
            "orderStatus": int(order.status),
            "actionCode": order.action_code,
            "actionCodeDescription": order.action_code_description,
            "amount": order.amount,
            "currency": order.currency,
            "date": order.created_at_ms,
            "terminalId": order.terminal_id,
            "paymentAmountInfo": {
                "paymentState": payment_state,
                "approvedAmount": order.approved_amount,
                "depositedAmount": order.deposited_amount,
                "refundedAmount": order.refunded_amount,
            },
            "operations": api_operations,
        }
        if order.description:
            payload["orderDescription"] = order.description
        if order.ip:
            payload["ip"] = order.ip
        if order.deposited_date_ms is not None:
            payload["depositedDate"] = order.deposited_date_ms
        if order.refunded_date_ms is not None:
            payload["refundedDate"] = order.refunded_date_ms
        if order.auth_date_time_ms is not None:
            payload["authDateTime"] = order.auth_date_time_ms
        if order.auth_ref_num:
            payload["authRefNum"] = order.auth_ref_num
        if order.masked_pan:
            card_info: dict[str, Any] = {
                "maskedPan": order.masked_pan,
                "expiration": order.card_expiration or "",
                "paymentSystem": order.payment_system or "MIR",
            }
            if order.cardholder_name:
                card_info["cardHolderName"] = order.cardholder_name
            if order.approval_code:
                card_info["approvalCode"] = order.approval_code
            if order.eci is not None:
                card_info["secureAuthInfo"] = {"eci": order.eci}
            payload["cardAuthInfo"] = card_info
        if order.client_id or order.binding_id:
            binding_block: dict[str, Any] = {}
            if order.client_id:
                binding_block["clientId"] = order.client_id
            if order.binding_id:
                binding_block["bindingId"] = order.binding_id
            payload["bindingInfo"] = binding_block
        if order.order_bundle is not None:
            payload["orderBundle"] = order.order_bundle

        return EngineResult(response=payload, outbox_intents=intents)

    def _choose_binding_id(
        self,
        order: OrderState,
        *,
        masked_pan: str,
        expiration_yyyymm: str,
        card_profile: str,
        card_fp: str,
    ) -> tuple[str | None, bool]:
        """Select existing matching active binding or allocate a new binding ID (pure read)."""
        if order.binding_id:
            return order.binding_id, False
        if not order.client_id:
            return None, False

        for b in self.list_bindings():
            if b.merchant != order.merchant or b.client_id != order.client_id or not b.active:
                continue
            if b.card_fingerprint and card_fp:
                if b.card_fingerprint == card_fp:
                    return b.binding_id, False
            elif (
                b.masked_pan == masked_pan
                and b.expiry_date == expiration_yyyymm
                and b.card_profile == card_profile
            ):
                return b.binding_id, False

        return str(uuid.uuid4()), True

    def _complete_payment(
        self,
        order: OrderState,
        *,
        masked_pan: str,
        expiration_yyyymm: str,
        payment_system: str,
        cardholder_name: str | None,
        card_profile: str | None,
        card_fp: str,
        eci: int,
        explicit_binding_id: str | None = None,
        idem_hash: str | None = None,
        used_binding: bool = False,
    ) -> tuple[bool, OrderState, list[tuple[str, str]], dict[str, Any]]:
        now_ms = self._now_ms()
        approval_code = f"{random.randint(100000, 999999)}"
        auth_ref_num = f"{random.randint(10**11, 10**12 - 1)}"

        should_create_binding = False
        if explicit_binding_id:
            binding_id: str | None = explicit_binding_id
        elif card_profile is not None:
            binding_id, should_create_binding = self._choose_binding_id(
                order,
                masked_pan=masked_pan,
                expiration_yyyymm=expiration_yyyymm,
                card_profile=card_profile,
                card_fp=card_fp,
            )
        else:
            binding_id = order.binding_id

        op_name = "approved" if order.two_stage else "deposited"
        outbox_name = "cb_approved" if order.two_stage else "cb_deposited"
        cb_target = self._resolve_callback_url_and_fmt(order)
        cb_delivery_id = str(uuid.uuid4()) if cb_target else None

        created, actual_confirmed = self.store.put_order_fact(
            order.order_id,
            "confirmed",
            {
                "outcome": "success",
                "op": op_name,
                "amount_minor": order.amount,
                "approval_code": approval_code,
                "auth_ref_num": auth_ref_num,
                "masked_pan": masked_pan,
                "card_expiration": expiration_yyyymm,
                "payment_system": payment_system,
                "cardholder_name": cardholder_name,
                "eci": eci,
                "binding_id": binding_id,
                "idem_hash": idem_hash,
                "used_binding": True if used_binding else None,
                "ts_ms": now_ms,
                "cb_expected": True if cb_target else None,
                "cb_delivery_id": cb_delivery_id,
                "cb_fmt": cb_target[1] if cb_target else None,
            },
            ts_ms=now_ms,
        )
        updated = self._load_order(order.order_id) or order
        if not created:
            return False, updated, [], actual_confirmed

        # Publish new binding ONLY AFTER confirmed.json wins the race.
        if should_create_binding and binding_id and order.client_id and card_profile is not None:
            self.store.put_index_once(
                "binding",
                binding_id,
                {
                    "merchant": order.merchant,
                    "client_id": order.client_id,
                    "masked_pan": masked_pan,
                    "expiry_date": expiration_yyyymm,
                    "payment_system": payment_system,
                    "card_profile": card_profile,
                    "card_fingerprint": card_fp,
                    "initial_order_id": order.order_id,
                    "ts_ms": now_ms,
                },
                ts_ms=now_ms,
            )

        if not order.two_stage:
            self.store.clear_processing(order.order_id)

        log_event(
            logger,
            logging.INFO,
            "order.authorized" if order.two_stage else "order.deposited",
            pid=os.getpid(),
            merchant=order.merchant,
            order_id=order.order_id,
            amount=order.amount,
            pan=masked_pan,
        )
        intents: list[tuple[str, str]] = []
        if cb_target and cb_delivery_id:
            intent = self._write_outbox_from_fact(
                updated, outbox_name, op_name, 1, cb_delivery_id, cb_target[1], now_ms
            )
            if intent:
                intents.append(intent)
        return True, updated, intents, actual_confirmed

    def submit_card_payment(
        self,
        order_id: str,
        *,
        pan: str,
        expiration: str,
        cvc: str,
        cardholder: str | None = None,
    ) -> tuple[str, list[tuple[str, str]], dict[str, Any]]:
        """Process card form submission. Returns (outcome, outbox_intents, info)."""
        order = self._load_order(order_id)
        if not order:
            return "error", [], {"errorCode": "6", "errorMessage": "Order not found"}

        expired, order, exp_intents = self._expire_if_needed(order)
        if expired or order.status == OrderStatusCode.DECLINED:
            return "declined", exp_intents, {
                "errorCode": "0",
                "actionCode": order.action_code,
                "errorMessage": order.action_code_description,
            }
        if order.status == OrderStatusCode.ACS_PENDING:
            return "error", [], {
                "errorCode": "7",
                "errorMessage": "3-D Secure challenge is already in progress",
                "acsUrl": f"{self.settings.public_base_url}/pp/3ds?orderId={order.order_id}",
            }
        if order.status != OrderStatusCode.CREATED:
            return "error", [], {"errorCode": "7", "errorMessage": "Order already processed"}

        ev = evaluate_card(pan, expiration, cvc, order.amount, now=self._now_dt())
        if not ev.valid_format:
            return "error", [], {
                "errorCode": ev.error_code or "5",
                "errorMessage": ev.error_message or ev.action_description,
            }

        now_ms = self._now_ms()
        card_fp = (
            self._card_fingerprint(order.merchant, order.client_id, pan, ev.expiration_yyyymm)
            if order.client_id
            else ""
        )

        if ev.requires_3ds:
            created_acs, _ = self.store.put_order_fact(
                order.order_id,
                "acs",
                {
                    "masked_pan": ev.masked_pan,
                    "card_expiration": ev.expiration_yyyymm,
                    "payment_system": ev.payment_system,
                    "cardholder_name": cardholder,
                    "acs_code": ev.acs_code or "111111",
                    "profile": ev.profile_id,
                    "card_fp": card_fp,
                    "approved": ev.approved,
                    "action_code": ev.action_code,
                    "action_description": ev.action_description,
                    "ts_ms": now_ms,
                },
                ts_ms=now_ms,
            )
            if not created_acs:
                return "error", [], {
                    "errorCode": "7",
                    "errorMessage": "3-D Secure challenge is already in progress",
                    "acsUrl": f"{self.settings.public_base_url}/pp/3ds?orderId={order.order_id}",
                }
            return "3ds", [], {
                "acsUrl": f"{self.settings.public_base_url}/pp/3ds?orderId={order.order_id}"
            }

        if not ev.approved:
            cb_target = self._resolve_callback_url_and_fmt(order)
            cb_delivery_id = str(uuid.uuid4()) if cb_target else None
            created, _ = self.store.put_order_fact(
                order.order_id,
                "confirmed",
                {
                    "outcome": "decline",
                    "action_code": ev.action_code,
                    "description": ev.action_description,
                    "masked_pan": ev.masked_pan,
                    "card_expiration": ev.expiration_yyyymm,
                    "payment_system": ev.payment_system,
                    "ts_ms": now_ms,
                    "cb_expected": True if cb_target else None,
                    "cb_delivery_id": cb_delivery_id,
                    "cb_fmt": cb_target[1] if cb_target else None,
                },
                ts_ms=now_ms,
            )
            if not created:
                reloaded = self._load_order(order_id) or order
                if reloaded.status == OrderStatusCode.DECLINED:
                    return "declined", [], {
                        "actionCode": reloaded.action_code,
                        "errorMessage": reloaded.action_code_description,
                    }
                return "error", [], {"errorCode": "7", "errorMessage": "Order already processed"}
            self.store.clear_processing(order.order_id)
            intents: list[tuple[str, str]] = []
            if cb_target and cb_delivery_id:
                intent = self._write_outbox_from_fact(
                    order, "cb_declined", "declined", 0, cb_delivery_id, cb_target[1], now_ms
                )
                if intent:
                    intents.append(intent)
            return "declined", intents, {
                "actionCode": ev.action_code,
                "errorMessage": ev.action_description,
            }

        created, updated, intents, _ = self._complete_payment(
            order,
            masked_pan=ev.masked_pan,
            expiration_yyyymm=ev.expiration_yyyymm,
            payment_system=ev.payment_system,
            cardholder_name=cardholder,
            card_profile=ev.profile_id,
            card_fp=card_fp,
            eci=5,
        )
        if not created:
            if updated.status == OrderStatusCode.DECLINED:
                return "declined", [], {
                    "actionCode": updated.action_code,
                    "errorMessage": updated.action_code_description,
                }
            return "error", [], {"errorCode": "7", "errorMessage": "Order already processed"}
        return "paid", intents, {"orderStatus": int(updated.status)}

    def complete_3ds(
        self, order_id: str, otp_code: str, *, cancelled: bool = False
    ) -> tuple[str, list[tuple[str, str]], dict[str, Any]]:
        order = self._load_order(order_id)
        if not order:
            return "error", [], {"errorMessage": "Order not found"}

        expired, order, exp_intents = self._expire_if_needed(order)
        if expired:
            return "declined", exp_intents, {
                "actionCode": order.action_code,
                "errorMessage": order.action_code_description,
            }
        if order.status != OrderStatusCode.ACS_PENDING or not order.pending_card:
            return "error", [], {
                "errorMessage": "3-D Secure challenge is not active for this order"
            }

        now_ms = self._now_ms()
        pending = order.pending_card
        if cancelled or otp_code.strip() != (order.pending_3ds_code or "111111"):
            code = -2006 if cancelled else 119
            desc = (
                "3-D Secure authentication cancelled"
                if cancelled
                else "3-D Secure authentication failed"
            )
            cb_target = self._resolve_callback_url_and_fmt(order)
            cb_delivery_id = str(uuid.uuid4()) if cb_target else None
            created, _ = self.store.put_order_fact(
                order.order_id,
                "confirmed",
                {
                    "outcome": "decline",
                    "action_code": code,
                    "description": desc,
                    "masked_pan": pending["masked_pan"],
                    "card_expiration": pending["expiration_yyyymm"],
                    "payment_system": pending["payment_system"],
                    "ts_ms": now_ms,
                    "cb_expected": True if cb_target else None,
                    "cb_delivery_id": cb_delivery_id,
                    "cb_fmt": cb_target[1] if cb_target else None,
                },
                ts_ms=now_ms,
            )
            if not created:
                return "error", [], {"errorMessage": "Order already processed"}
            self.store.clear_processing(order.order_id)
            intents: list[tuple[str, str]] = []
            if cb_target and cb_delivery_id:
                intent = self._write_outbox_from_fact(
                    order, "cb_declined", "declined", 0, cb_delivery_id, cb_target[1], now_ms
                )
                if intent:
                    intents.append(intent)
            return "declined", intents, {
                "actionCode": code,
                "errorMessage": desc,
            }

        if not pending["approved"]:
            cb_target = self._resolve_callback_url_and_fmt(order)
            cb_delivery_id = str(uuid.uuid4()) if cb_target else None
            created, _ = self.store.put_order_fact(
                order.order_id,
                "confirmed",
                {
                    "outcome": "decline",
                    "action_code": pending["action_code"],
                    "description": pending["action_description"],
                    "masked_pan": pending["masked_pan"],
                    "card_expiration": pending["expiration_yyyymm"],
                    "payment_system": pending["payment_system"],
                    "ts_ms": now_ms,
                    "cb_expected": True if cb_target else None,
                    "cb_delivery_id": cb_delivery_id,
                    "cb_fmt": cb_target[1] if cb_target else None,
                },
                ts_ms=now_ms,
            )
            if not created:
                return "error", [], {"errorMessage": "Order already processed"}
            self.store.clear_processing(order.order_id)
            intents = []
            if cb_target and cb_delivery_id:
                intent = self._write_outbox_from_fact(
                    order, "cb_declined", "declined", 0, cb_delivery_id, cb_target[1], now_ms
                )
                if intent:
                    intents.append(intent)
            return "declined", intents, {
                "actionCode": pending["action_code"],
                "errorMessage": pending["action_description"],
            }

        created, updated, intents, _ = self._complete_payment(
            order,
            masked_pan=str(pending["masked_pan"]),
            expiration_yyyymm=str(pending["expiration_yyyymm"]),
            payment_system=str(pending["payment_system"]),
            cardholder_name=pending.get("cardholder_name"),
            card_profile=str(pending.get("profile") or "generic"),
            card_fp=str(pending.get("card_fp") or ""),
            eci=2,
        )
        if not created:
            return "error", [], {"errorMessage": "Order already processed"}
        return "paid", intents, {"orderStatus": int(updated.status)}

    # ------------------------------------------------------------------
    # Unified lock-free CAS balance transitions (deposit / reverse / refund)
    # ------------------------------------------------------------------
    def _execute_txn(
        self,
        params: dict[str, Any],
        *,
        op_kind: str,
        idempotency_key: str | None = None,
    ) -> EngineResult:
        cred = self.authenticate(params.get("userName"), params.get("password"))
        if not cred:
            return self._auth_error()

        idem_key = (
            make_idempotency_key(cred.username, op_kind, idempotency_key)
            if idempotency_key
            else None
        )
        idem_hash = self._idem_digest(idempotency_key)
        if idem_key is not None:
            cached = self.store.get_index("idempotency", idem_key)
            if cached is not None:
                return EngineResult(response=dict(cached["response"]), outbox_intents=[])

        order, err = self._find_order_for_merchant(cred.username, params.get("orderId"))
        if err or order is None:
            return EngineResult(err or {"errorCode": "6", "errorMessage": "Order not found"}, [])

        amount_raw = params.get("amount")
        if op_kind == "deposit":
            if isinstance(amount_raw, bool) or not isinstance(amount_raw, int) or amount_raw < 0:
                return EngineResult({"errorCode": "5", "errorMessage": "Invalid deposit amount"}, [])
        elif op_kind == "reverse":
            if amount_raw is not None:
                if isinstance(amount_raw, bool) or not isinstance(amount_raw, int) or amount_raw <= 0:
                    return EngineResult({"errorCode": "5", "errorMessage": "Invalid reverse amount"}, [])
        elif op_kind == "refund":
            if isinstance(amount_raw, bool) or not isinstance(amount_raw, int) or amount_raw <= 0:
                return EngineResult({"errorCode": "5", "errorMessage": "Invalid refund amount"}, [])

        odir = self.store.order_dir(order.order_id)
        now_ms = self._now_ms()
        cb_target: tuple[str, str] | None = None
        cb_delivery_id: str | None = None
        outbox_name = ""
        cb_op = ""
        txn_amount = 0
        current = order

        while True:
            reloaded, txns = self._project_order_dir_with_txns(odir)
            if reloaded is None:
                return EngineResult({"errorCode": "6", "errorMessage": "Order not found"}, [])
            current = reloaded

            if idem_hash is not None:
                for _, tf in txns:
                    if tf.get("op") == op_kind and tf.get("idem_hash") == idem_hash:
                        replay_resp = {"errorCode": "0", "errorMessage": "Success"}
                        self._save_idempotency(
                            idem_key, current.order_id, replay_resp, int(tf["ts_ms"])
                        )
                        return EngineResult(response=replay_resp, outbox_intents=[])

            if op_kind == "deposit":
                if current.status != OrderStatusCode.APPROVED:
                    return EngineResult(
                        {"errorCode": "7", "errorMessage": "Order cannot be deposited in current state"},
                        [],
                    )
                txn_amount = current.approved_amount if amount_raw == 0 else int(amount_raw)
                if txn_amount > current.approved_amount:
                    return EngineResult(
                        {"errorCode": "5", "errorMessage": "Deposit amount exceeds approved amount"},
                        [],
                    )
                outbox_name, cb_op = "cb_deposited", "deposited"
                refund_n = None
            elif op_kind == "reverse":
                if (
                    current.status not in (OrderStatusCode.APPROVED, OrderStatusCode.DEPOSITED)
                    or current.refunded_amount > 0
                    or len(txns) > 0
                ):
                    return EngineResult(
                        {"errorCode": "7", "errorMessage": "Order cannot be reversed in current state"},
                        [],
                    )
                available = (
                    current.deposited_amount
                    if current.status == OrderStatusCode.DEPOSITED
                    else current.approved_amount
                )
                txn_amount = available if amount_raw is None else int(amount_raw)
                if txn_amount > available:
                    return EngineResult(
                        {"errorCode": "5", "errorMessage": "Reverse amount exceeds available balance"},
                        [],
                    )
                outbox_name, cb_op = "cb_reversed", "reversed"
                refund_n = None
            else:
                if current.status not in (OrderStatusCode.DEPOSITED, OrderStatusCode.REFUNDED):
                    return EngineResult(
                        {"errorCode": "7", "errorMessage": "Order must be deposited before refund"},
                        [],
                    )
                remaining = current.deposited_amount - current.refunded_amount
                txn_amount = int(amount_raw)
                if txn_amount > remaining:
                    return EngineResult(
                        {"errorCode": "5", "errorMessage": "Refund amount exceeds deposited balance"},
                        [],
                    )
                refund_n = sum(1 for _, tf in txns if tf.get("op") == "refund") + 1
                outbox_name, cb_op = f"cb_refund_{refund_n}", "refunded"

            next_n = (txns[-1][0] + 1) if txns else 1
            now_ms = self._now_ms()
            cb_target = self._resolve_callback_url_and_fmt(current)
            cb_delivery_id = str(uuid.uuid4()) if cb_target else None
            created, _ = self.store.put_numbered_fact_at(
                odir,
                "txn",
                next_n,
                current.order_id,
                {
                    "op": op_kind,
                    "amount_minor": txn_amount,
                    "refund_n": refund_n,
                    "idem_hash": idem_hash,
                    "ts_ms": now_ms,
                    "cb_expected": True if cb_target else None,
                    "cb_delivery_id": cb_delivery_id,
                    "cb_fmt": cb_target[1] if cb_target else None,
                },
                ts_ms=now_ms,
            )
            if created:
                break

        if op_kind in ("deposit", "reverse"):
            self.store.clear_processing(current.order_id)

        response = {"errorCode": "0", "errorMessage": "Success"}
        intents: list[tuple[str, str]] = []
        if cb_target and cb_delivery_id:
            intent = self._write_outbox_from_fact(
                current, outbox_name, cb_op, 1, cb_delivery_id, cb_target[1], now_ms
            )
            if intent:
                intents.append(intent)
        self._save_idempotency(idem_key, current.order_id, response, now_ms)
        log_event(
            logger,
            logging.INFO,
            f"order.{op_kind}",
            pid=os.getpid(),
            merchant=cred.username,
            order_id=current.order_id,
            amount=txn_amount,
        )
        return EngineResult(response=response, outbox_intents=intents)

    def deposit(self, params: dict[str, Any], *, idempotency_key: str | None = None) -> EngineResult:
        return self._execute_txn(params, op_kind="deposit", idempotency_key=idempotency_key)

    def reverse(self, params: dict[str, Any], *, idempotency_key: str | None = None) -> EngineResult:
        return self._execute_txn(params, op_kind="reverse", idempotency_key=idempotency_key)

    def refund(self, params: dict[str, Any], *, idempotency_key: str | None = None) -> EngineResult:
        return self._execute_txn(params, op_kind="refund", idempotency_key=idempotency_key)

    def decline(self, params: dict[str, Any], *, idempotency_key: str | None = None) -> EngineResult:
        cred = self.authenticate(params.get("userName"), params.get("password"))
        if not cred:
            return self._auth_error()

        idem_key = (
            make_idempotency_key(cred.username, "decline", idempotency_key)
            if idempotency_key
            else None
        )
        idem_hash = self._idem_digest(idempotency_key)
        if idem_key is not None:
            cached = self.store.get_index("idempotency", idem_key)
            if cached is not None:
                return EngineResult(response=dict(cached["response"]), outbox_intents=[])

        order, err = self._find_order_for_merchant(
            cred.username, params.get("orderId"), params.get("orderNumber")
        )
        if err or order is None:
            return EngineResult(err or {"errorCode": "6", "errorMessage": "Order not found"}, [])

        if order.status != OrderStatusCode.CREATED:
            if idem_hash is not None and idem_key is not None:
                conf = self.store.get_order_fact(order.order_id, "confirmed")
                if conf and conf.get("idem_hash") == idem_hash and conf.get("outcome") == "decline":
                    replay = {"errorCode": "0", "errorMessage": "Success"}
                    self._save_idempotency(idem_key, order.order_id, replay, int(conf["ts_ms"]))
                    return EngineResult(response=replay, outbox_intents=[])
            return EngineResult(
                {"errorCode": "7", "errorMessage": "Only unpaid registered orders can be declined"},
                [],
            )

        now_ms = self._now_ms()
        cb_target = self._resolve_callback_url_and_fmt(order)
        cb_delivery_id = str(uuid.uuid4()) if cb_target else None
        created, conf = self.store.put_order_fact(
            order.order_id,
            "confirmed",
            {
                "outcome": "decline",
                "action_code": -2001,
                "description": "Order declined by merchant",
                "idem_hash": idem_hash,
                "ts_ms": now_ms,
                "cb_expected": True if cb_target else None,
                "cb_delivery_id": cb_delivery_id,
                "cb_fmt": cb_target[1] if cb_target else None,
            },
            ts_ms=now_ms,
        )
        if not created:
            if (
                idem_hash is not None
                and idem_key is not None
                and conf.get("idem_hash") == idem_hash
                and conf.get("outcome") == "decline"
            ):
                replay = {"errorCode": "0", "errorMessage": "Success"}
                self._save_idempotency(idem_key, order.order_id, replay, int(conf["ts_ms"]))
                return EngineResult(response=replay, outbox_intents=[])
            return EngineResult(
                {"errorCode": "7", "errorMessage": "Only unpaid registered orders can be declined"},
                [],
            )

        self.store.clear_processing(order.order_id)
        response = {"errorCode": "0", "errorMessage": "Success"}
        intents: list[tuple[str, str]] = []
        if cb_target and cb_delivery_id:
            intent = self._write_outbox_from_fact(
                order, "cb_declined", "declined", 0, cb_delivery_id, cb_target[1], now_ms
            )
            if intent:
                intents.append(intent)
        self._save_idempotency(idem_key, order.order_id, response, now_ms)
        return EngineResult(response=response, outbox_intents=intents)

    # ------------------------------------------------------------------
    # Card Bindings
    # ------------------------------------------------------------------
    def get_bindings(self, params: dict[str, Any]) -> EngineResult:
        cred = self.authenticate(params.get("userName"), params.get("password"))
        if not cred:
            return self._auth_error()

        client_id = params.get("clientId")
        if not isinstance(client_id, str) or not client_id.strip():
            return EngineResult({"errorCode": "4", "errorMessage": "clientId is required"}, [])

        show_inactive = bool(params.get("showInactive", False))
        show_expired = bool(params.get("showExpired", False))
        now_dt = self._now_dt()

        items = []
        for b in self.list_bindings():
            if b.merchant != cred.username or b.client_id != client_id:
                continue
            if not show_inactive and not b.active:
                continue
            if not show_expired and is_card_expired(b.expiry_date, now=now_dt):
                continue

            created_str = datetime.fromtimestamp(
                b.created_at_ms / 1000.0, tz=timezone.utc
            ).strftime("%d.%m.%y")
            entry: dict[str, Any] = {
                "bindingId": b.binding_id,
                "maskedPan": b.masked_pan,
                "expiryDate": b.expiry_date,
                "clientId": b.client_id,
                "bindingStatus": "1" if b.active else "0",
                "merchantLogin": b.merchant,
                "creationDate": created_str,
                "paymentWay": "CARD",
                "paymentSystem": b.payment_system,
            }
            if b.initial_order_id:
                entry["initialOrderId"] = b.initial_order_id
            items.append(entry)
        return EngineResult({"errorCode": "0", "errorMessage": "Success", "bindings": items}, [])

    def bind_card(self, params: dict[str, Any]) -> EngineResult:
        cred = self.authenticate(params.get("userName"), params.get("password"))
        if not cred:
            return self._auth_error()

        binding_id = params.get("bindingId")
        if not isinstance(binding_id, str) or not binding_id:
            return EngineResult({"errorCode": "4", "errorMessage": "bindingId is required"}, [])
        binding = self._load_binding(binding_id)
        if not binding:
            return EngineResult({"errorCode": "2", "errorMessage": "Binding not found"}, [])
        if binding.merchant != cred.username:
            return EngineResult({"errorCode": "5", "errorMessage": "Access denied"}, [])
        if not binding.active:
            self.store.append_numbered_fact(
                self.store.binding_state_dir(binding_id),
                "event_binding",
                binding_id,
                {"active": True, "ts_ms": self._now_ms()},
            )
        return EngineResult({"errorCode": "0", "errorMessage": "Success"}, [])

    def unbind_card(self, params: dict[str, Any]) -> EngineResult:
        cred = self.authenticate(params.get("userName"), params.get("password"))
        if not cred:
            return self._auth_error()

        binding_id = params.get("bindingId")
        if not isinstance(binding_id, str) or not binding_id:
            return EngineResult({"errorCode": "4", "errorMessage": "bindingId is required"}, [])
        binding = self._load_binding(binding_id)
        if not binding:
            return EngineResult({"errorCode": "2", "errorMessage": "Binding not found"}, [])
        if binding.merchant != cred.username:
            return EngineResult({"errorCode": "5", "errorMessage": "Access denied"}, [])
        if binding.active:
            self.store.append_numbered_fact(
                self.store.binding_state_dir(binding_id),
                "event_binding",
                binding_id,
                {"active": False, "ts_ms": self._now_ms()},
            )
        return EngineResult({"errorCode": "0", "errorMessage": "Success"}, [])

    @staticmethod
    def _reconstruct_binding_pay_response(
        order: OrderState, conf: dict[str, Any]
    ) -> dict[str, Any]:
        if conf.get("outcome") == "success":
            return {
                "errorCode": "0",
                "error": "Success",
                "info": "Payment processed",
                "redirect": order.return_url,
            }
        return {
            "errorCode": "1",
            "errorMessage": str(conf.get("description") or "Declined"),
            "redirect": order.fail_url or order.return_url,
        }

    def payment_order_binding(
        self, params: dict[str, Any], *, idempotency_key: str | None = None
    ) -> EngineResult:
        cred = self.authenticate(params.get("userName"), params.get("password"))
        if not cred:
            return self._auth_error()

        idem_key = (
            make_idempotency_key(cred.username, "paymentOrderBinding", idempotency_key)
            if idempotency_key
            else None
        )
        idem_hash = self._idem_digest(idempotency_key)
        if idem_key is not None:
            cached = self.store.get_index("idempotency", idem_key)
            if cached is not None:
                return EngineResult(response=dict(cached["response"]), outbox_intents=[])

        order, err = self._find_order_for_merchant(cred.username, params.get("mdOrder"))
        if err or order is None:
            return EngineResult(err or {"errorCode": "6", "errorMessage": "Order not found"}, [])

        binding_id = params.get("bindingId")
        if not isinstance(binding_id, str) or not binding_id:
            return EngineResult({"errorCode": "4", "errorMessage": "bindingId is required"}, [])
        ip_raw = params.get("ip")
        if not isinstance(ip_raw, str) or not ip_raw.strip():
            return EngineResult({"errorCode": "4", "errorMessage": "ip is required"}, [])

        if idem_hash is not None and idem_key is not None and order.status != OrderStatusCode.CREATED:
            conf = self.store.get_order_fact(order.order_id, "confirmed")
            if conf and conf.get("idem_hash") == idem_hash and conf.get("used_binding"):
                replay = self._reconstruct_binding_pay_response(order, conf)
                self._save_idempotency(idem_key, order.order_id, replay, int(conf["ts_ms"]))
                return EngineResult(response=replay, outbox_intents=[])

        expired, order, exp_intents = self._expire_if_needed(order)
        if expired:
            return EngineResult(
                {"errorCode": "1", "error": "Order payment session expired", "errorMessage": "Order expired"},
                exp_intents,
            )
        if order.status != OrderStatusCode.CREATED:
            return EngineResult({"errorCode": "7", "errorMessage": "Order already processed"}, [])

        binding = self._load_binding(binding_id)
        if not binding or binding.merchant != cred.username or not binding.active:
            return EngineResult(
                {"errorCode": "1", "errorMessage": "Order cannot be paid with this binding"},
                [],
            )
        if order.client_id and binding.client_id != order.client_id:
            return EngineResult(
                {"errorCode": "1", "errorMessage": "Order cannot be paid with this binding"},
                [],
            )

        ev = evaluate_binding_profile(
            binding.card_profile,
            binding.masked_pan,
            binding.expiry_date,
            binding.payment_system,
            order.amount,
            now=self._now_dt(),
        )
        now_ms = self._now_ms()
        if not ev.approved:
            cb_target = self._resolve_callback_url_and_fmt(order)
            cb_delivery_id = str(uuid.uuid4()) if cb_target else None
            created, conf = self.store.put_order_fact(
                order.order_id,
                "confirmed",
                {
                    "outcome": "decline",
                    "action_code": ev.action_code,
                    "description": ev.action_description,
                    "masked_pan": binding.masked_pan,
                    "card_expiration": binding.expiry_date,
                    "payment_system": binding.payment_system,
                    "idem_hash": idem_hash,
                    "used_binding": True,
                    "ts_ms": now_ms,
                    "cb_expected": True if cb_target else None,
                    "cb_delivery_id": cb_delivery_id,
                    "cb_fmt": cb_target[1] if cb_target else None,
                },
                ts_ms=now_ms,
            )
            if not created:
                if (
                    idem_hash is not None
                    and idem_key is not None
                    and conf.get("idem_hash") == idem_hash
                    and conf.get("used_binding")
                ):
                    replay = self._reconstruct_binding_pay_response(order, conf)
                    self._save_idempotency(idem_key, order.order_id, replay, int(conf["ts_ms"]))
                    return EngineResult(response=replay, outbox_intents=[])
                return EngineResult({"errorCode": "7", "errorMessage": "Order already processed"}, [])

            self.store.clear_processing(order.order_id)
            response = {
                "errorCode": "1",
                "errorMessage": ev.action_description,
                "redirect": order.fail_url or order.return_url,
            }
            intents: list[tuple[str, str]] = []
            if cb_target and cb_delivery_id:
                intent = self._write_outbox_from_fact(
                    order, "cb_declined", "declined", 0, cb_delivery_id, cb_target[1], now_ms
                )
                if intent:
                    intents.append(intent)
            self._save_idempotency(idem_key, order.order_id, response, now_ms)
            return EngineResult(response=response, outbox_intents=intents)

        created, _, intents, conf = self._complete_payment(
            order,
            masked_pan=binding.masked_pan,
            expiration_yyyymm=binding.expiry_date,
            payment_system=binding.payment_system,
            cardholder_name=None,
            card_profile=None,
            card_fp="",
            eci=7,
            explicit_binding_id=binding.binding_id,
            idem_hash=idem_hash,
            used_binding=True,
        )
        if not created:
            if (
                idem_hash is not None
                and idem_key is not None
                and conf.get("idem_hash") == idem_hash
                and conf.get("used_binding")
            ):
                replay = self._reconstruct_binding_pay_response(order, conf)
                self._save_idempotency(idem_key, order.order_id, replay, int(conf["ts_ms"]))
                return EngineResult(response=replay, outbox_intents=[])
            return EngineResult({"errorCode": "7", "errorMessage": "Order already processed"}, [])

        response = {
            "errorCode": "0",
            "error": "Success",
            "info": "Payment processed",
            "redirect": order.return_url,
        }
        self._save_idempotency(idem_key, order.order_id, response, now_ms)
        return EngineResult(response=response, outbox_intents=intents)

    # ------------------------------------------------------------------
    # Headless Control, Outbox Resend, & Inspector Queries
    # ------------------------------------------------------------------
    def force_pay(self, order_id: str, pan: str | None = None) -> EngineResult:
        order = self._load_order(order_id)
        if not order:
            return EngineResult({"error": "Order not found"}, [])
        if order.status not in (OrderStatusCode.CREATED, OrderStatusCode.ACS_PENDING):
            return EngineResult({"error": "Order cannot be paid in current state"}, [])

        chosen_pan = pan or "2202205000012424"
        profile = PUBLIC_TEST_CARDS.get(chosen_pan)
        ev = evaluate_card(
            chosen_pan,
            profile.expiry_yyyymm if profile else "203505",
            profile.cvc if profile else "123",
            order.amount,
            now=self._now_dt(),
        )
        now_ms = self._now_ms()
        if not ev.valid_format or not ev.approved:
            cb_target = self._resolve_callback_url_and_fmt(order)
            cb_delivery_id = str(uuid.uuid4()) if cb_target else None
            created, _ = self.store.put_order_fact(
                order.order_id,
                "confirmed",
                {
                    "outcome": "decline",
                    "action_code": ev.action_code,
                    "description": ev.action_description,
                    "masked_pan": ev.masked_pan,
                    "card_expiration": ev.expiration_yyyymm,
                    "payment_system": ev.payment_system,
                    "ts_ms": now_ms,
                    "cb_expected": True if cb_target else None,
                    "cb_delivery_id": cb_delivery_id,
                    "cb_fmt": cb_target[1] if cb_target else None,
                },
                ts_ms=now_ms,
            )
            updated = self._load_order(order.order_id) or order
            if not created:
                return EngineResult(
                    {
                        "orderId": order.order_id,
                        "orderStatus": int(updated.status),
                        "actionCode": updated.action_code,
                    },
                    [],
                )
            self.store.clear_processing(order.order_id)
            intents: list[tuple[str, str]] = []
            if cb_target and cb_delivery_id:
                intent = self._write_outbox_from_fact(
                    updated, "cb_declined", "declined", 0, cb_delivery_id, cb_target[1], now_ms
                )
                if intent:
                    intents.append(intent)
            return EngineResult(
                {
                    "orderId": order.order_id,
                    "orderStatus": int(updated.status),
                    "actionCode": ev.action_code,
                },
                intents,
            )

        card_fp = (
            self._card_fingerprint(order.merchant, order.client_id, chosen_pan, ev.expiration_yyyymm)
            if order.client_id
            else ""
        )
        created, updated, intents, _ = self._complete_payment(
            order,
            masked_pan=ev.masked_pan,
            expiration_yyyymm=ev.expiration_yyyymm,
            payment_system=ev.payment_system,
            cardholder_name=None,
            card_profile=ev.profile_id,
            card_fp=card_fp,
            eci=5,
        )
        return EngineResult(
            {"orderId": order.order_id, "orderStatus": int(updated.status)},
            intents if created else [],
        )

    def force_decline(
        self, order_id: str, action_code: int = 116, reason: str = "Declined by mock"
    ) -> EngineResult:
        order = self._load_order(order_id)
        if not order:
            return EngineResult({"error": "Order not found"}, [])
        if order.status not in (OrderStatusCode.CREATED, OrderStatusCode.ACS_PENDING):
            return EngineResult({"error": "Order cannot be declined in current state"}, [])

        now_ms = self._now_ms()
        cb_target = self._resolve_callback_url_and_fmt(order)
        cb_delivery_id = str(uuid.uuid4()) if cb_target else None
        created, _ = self.store.put_order_fact(
            order.order_id,
            "confirmed",
            {
                "outcome": "decline",
                "action_code": action_code,
                "description": reason,
                "ts_ms": now_ms,
                "cb_expected": True if cb_target else None,
                "cb_delivery_id": cb_delivery_id,
                "cb_fmt": cb_target[1] if cb_target else None,
            },
            ts_ms=now_ms,
        )
        updated = self._load_order(order.order_id) or order
        if not created:
            return EngineResult(
                {
                    "orderId": order.order_id,
                    "orderStatus": int(updated.status),
                    "actionCode": updated.action_code,
                },
                [],
            )
        self.store.clear_processing(order.order_id)
        intents: list[tuple[str, str]] = []
        if cb_target and cb_delivery_id:
            intent = self._write_outbox_from_fact(
                updated, "cb_declined", "declined", 0, cb_delivery_id, cb_target[1], now_ms
            )
            if intent:
                intents.append(intent)
        return EngineResult(
            {
                "orderId": order.order_id,
                "orderStatus": int(updated.status),
                "actionCode": action_code,
            },
            intents,
        )

    def force_expire(self, order_id: str) -> EngineResult:
        order = self._load_order(order_id)
        if not order:
            return EngineResult({"error": "Order not found"}, [])
        if order.status not in (OrderStatusCode.CREATED, OrderStatusCode.ACS_PENDING):
            return EngineResult({"error": "Order cannot be expired in current state"}, [])
        now_ms = self._now_ms()
        cb_target = self._resolve_callback_url_and_fmt(order)
        cb_delivery_id = str(uuid.uuid4()) if cb_target else None
        created, _ = self.store.put_order_fact(
            order.order_id,
            "confirmed",
            {
                "outcome": "expired",
                "action_code": -2007,
                "description": "Order payment session expired",
                "ts_ms": now_ms,
                "cb_expected": True if cb_target else None,
                "cb_delivery_id": cb_delivery_id,
                "cb_fmt": cb_target[1] if cb_target else None,
            },
            ts_ms=now_ms,
        )
        updated = self._load_order(order.order_id) or order
        if not created:
            return EngineResult({"orderId": order.order_id, "orderStatus": int(updated.status)}, [])
        self.store.clear_processing(order.order_id)
        intents: list[tuple[str, str]] = []
        if cb_target and cb_delivery_id:
            intent = self._write_outbox_from_fact(
                updated, "cb_expired", "declinedByTimeout", 0, cb_delivery_id, cb_target[1], now_ms
            )
            if intent:
                intents.append(intent)
        return EngineResult(
            {"orderId": order.order_id, "orderStatus": int(updated.status)},
            intents,
        )

    def create_resend_intent(self, delivery_id: str) -> tuple[str, str] | None:
        idx = self.store.get_index("delivery", delivery_id)
        if not idx:
            return None
        order_id = str(idx["order_id"])
        orig_name = str(idx["outbox_name"])
        odir = self.store.order_dir(order_id)
        orig_outbox = self.store.get(odir, f"outbox_{orig_name}")
        if not orig_outbox:
            return None

        existing = [
            int(name[len("cb_resend_") :])
            for name in self.store.list_outbox_names_in_dir(odir)
            if name.startswith("cb_resend_") and name[len("cb_resend_") :].isdigit()
        ]
        n = (max(existing) + 1) if existing else 1
        while True:
            now_ms = self._now_ms()
            resend_name = f"cb_resend_{n}"
            new_delivery_id = str(uuid.uuid4())
            intent_fields: dict[str, Any] = {
                "delivery_id": new_delivery_id,
                "order_number": orig_outbox["order_number"],
                "merchant": orig_outbox["merchant"],
                "operation": orig_outbox["operation"],
                "status": int(orig_outbox["status"]),
                "url": orig_outbox.get("url"),
                "url_source": orig_outbox.get("url_source"),
                "fmt": orig_outbox["fmt"],
                "mode": "at_least_once",
                "max_tries": self.settings.callback_retries,
                "retry_delay_ms": int(self.settings.callback_retry_delay * 1000),
            }
            created, actual = self.store.create_outbox_intent(
                order_id,
                resend_name,
                intent_fields,
                due_at_ms=now_ms,
                ts_ms=now_ms,
            )
            if created:
                self.store.put_index_once(
                    "delivery",
                    str(actual["delivery_id"]),
                    {"order_id": order_id, "outbox_name": resend_name},
                    ts_ms=now_ms,
                )
                return order_id, resend_name
            n += 1

    def reset(self) -> None:
        self.store.clear()

    def get_order(
        self, order_id: str, *, include_meta: bool = False
    ) -> OrderState | None:
        return self._load_order(order_id, include_meta=include_meta)

    def list_orders(self) -> list[OrderState]:
        orders: list[OrderState] = []
        for odir in self.store.list_order_dirs():
            order = self._project_order_dir(odir)
            if order is not None:
                orders.append(order)
        return sorted(orders, key=lambda o: o.created_at_ms, reverse=True)

    def list_bindings(self) -> list[BindingState]:
        bindings = [self._binding_from_fact(f) for f in self.store.list_index_items("binding")]
        return sorted(bindings, key=lambda b: b.created_at_ms, reverse=True)

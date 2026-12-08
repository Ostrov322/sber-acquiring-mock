"""Webhook callback signing (HMAC-SHA256 checksum) and retry dispatcher."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import hashlib
import hmac
import logging
import time
from typing import Any, Mapping
import uuid

import httpx

from .config import CallbackFormat
from .logging_setup import log_event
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
    """Sends order status callbacks with HMAC-SHA256 signing and bounded retries."""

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

    async def dispatch(
        self,
        *,
        order_id: str,
        order_number: str,
        operation: str,
        status: int,
        target: CallbackTarget,
    ) -> CallbackDelivery:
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
        if target.fmt == "json_checksum" and checksum:
            recorded_payload["checksum"] = checksum
        elif target.fmt == "legacy_hmac" and checksum:
            recorded_payload["checksum"] = checksum

        attempts = 0
        http_status: int | None = None
        last_error: str | None = None
        succeeded = False

        async with httpx.AsyncClient(timeout=self.timeout, transport=self.transport) as client:
            for attempt in range(1, self.retries + 1):
                attempts = attempt
                try:
                    if target.fmt == "legacy_hmac":
                        response = await client.get(
                            target.url,
                            params=recorded_payload,
                            headers=headers,
                        )
                    else:
                        response = await client.post(
                            target.url,
                            json=recorded_payload,
                            headers=headers,
                        )
                    http_status = response.status_code
                    if response.is_success:
                        succeeded = True
                        last_error = None
                        break
                    last_error = f"HTTP {response.status_code}"
                except httpx.HTTPError as exc:
                    last_error = str(exc)

                if attempt < self.retries and self.retry_delay > 0:
                    await asyncio.sleep(self.retry_delay * attempt)

        delivery = CallbackDelivery(
            delivery_id=str(uuid.uuid4()),
            order_id=order_id,
            order_number=order_number,
            operation=operation,
            status=status,
            target_url=target.url,
            format=target.fmt,
            checksum=checksum,
            attempts=attempts,
            http_status=http_status,
            success=succeeded,
            error=last_error,
            timestamp_ms=int(time.time() * 1000),
            payload=recorded_payload,
        )

        log_event(
            logger,
            logging.INFO if succeeded else logging.WARNING,
            "callback.delivered" if succeeded else "callback.failed",
            order_id=order_id,
            order_number=order_number,
            operation=operation,
            target_url=target.url,
            format=target.fmt,
            attempts=attempts,
            http_status=http_status,
            error=last_error,
        )
        return delivery

"""Deterministic gateway finite-state machine, merchant auth, idempotency, and ledger."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hmac
import logging
import random
import threading
import time
from typing import Any, Callable
import uuid

from .callbacks import CallbackTarget
from .cards import PUBLIC_TEST_CARDS, evaluate_card
from .config import MerchantCredential, Settings
from .logging_setup import log_event
from .models import (
    STATE_NAMES,
    BindingState,
    CallbackDelivery,
    FactEvent,
    OperationRecord,
    OrderState,
    OrderStatusCode,
)
from .store import FactStore

logger = logging.getLogger("sber_mock.engine")


@dataclass
class PendingCallback:
    order_id: str
    order_number: str
    operation: str
    status: int
    target: CallbackTarget


@dataclass
class EngineResult:
    response: dict[str, Any]
    callbacks: list[PendingCallback]


class GatewayEngine:
    """Thread-safe acquiring state machine backed by append-only FactStore."""

    def __init__(
        self,
        settings: Settings,
        store: FactStore,
        clock: Callable[[], int] | None = None,
    ) -> None:
        self.settings = settings
        self.store = store
        self._clock = clock or (lambda: int(time.time() * 1000))
        self._lock = threading.RLock()
        self._orders: dict[str, OrderState] = {}
        self._by_order_number: dict[tuple[str, str], str] = {}
        self._bindings: dict[str, BindingState] = {}
        self._idempotency: dict[tuple[str, str, str], dict[str, Any]] = {}
        self._deliveries: list[CallbackDelivery] = []
        self._rebuild_from_facts()

    def _now_ms(self) -> int:
        return self._clock()

    def _now_dt(self) -> datetime:
        return datetime.fromtimestamp(self._now_ms() / 1000.0, tz=timezone.utc)

    # ------------------------------------------------------------------
    # Fact replay
    # ------------------------------------------------------------------
    def _rebuild_from_facts(self) -> None:
        with self._lock:
            self._orders.clear()
            self._by_order_number.clear()
            self._bindings.clear()
            self._idempotency.clear()
            for event in self.store.load_all():
                self._apply_fact(event)

    def _apply_fact(self, event: FactEvent) -> None:
        kind = event.kind
        p = event.payload

        if kind == "order.registered":
            order = OrderState(
                order_id=p["order_id"],
                order_number=p["order_number"],
                merchant=p["merchant"],
                terminal_id=p["terminal_id"],
                amount=int(p["amount"]),
                currency=str(p["currency"]),
                return_url=str(p["return_url"]),
                fail_url=p.get("fail_url"),
                two_stage=bool(p["two_stage"]),
                description=str(p.get("description") or ""),
                language=str(p.get("language") or "ru"),
                client_id=p.get("client_id"),
                email=p.get("email"),
                phone=p.get("phone"),
                ip=p.get("ip"),
                json_params=p.get("json_params"),
                order_bundle=p.get("order_bundle"),
                dynamic_callback_url=p.get("dynamic_callback_url"),
                binding_id=p.get("binding_id"),
                created_at_ms=int(p["created_at_ms"]),
                expires_at_ms=int(p["expires_at_ms"]),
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
                )
            )
            self._orders[order.order_id] = order
            self._by_order_number[(order.merchant, order.order_number)] = order.order_id
            return

        if kind == "order.3ds_started":
            order = self._orders[p["order_id"]]
            order.status = OrderStatusCode.ACS_PENDING
            order.action_code = 0
            order.action_code_description = "3-D Secure challenge initiated"
            order.masked_pan = p["masked_pan"]
            order.card_expiration = p["card_expiration"]
            order.payment_system = p["payment_system"]
            order.cardholder_name = p.get("cardholder_name")
            order.pending_3ds_code = p["acs_code"]
            order.pending_card = dict(p["pending_card"])
            order.operations.append(
                OperationRecord(
                    operation="3ds_initiated",
                    amount=order.amount,
                    status="PENDING",
                    created_at_ms=int(p["ts_ms"]),
                )
            )
            return

        if kind == "order.authorized":
            order = self._orders[p["order_id"]]
            order.status = OrderStatusCode.APPROVED
            order.approved_amount = order.amount
            order.action_code = 0
            order.action_code_description = "Approved"
            order.approval_code = p["approval_code"]
            order.auth_ref_num = p["auth_ref_num"]
            order.auth_date_time_ms = int(p["ts_ms"])
            order.masked_pan = p["masked_pan"]
            order.card_expiration = p["card_expiration"]
            order.payment_system = p["payment_system"]
            order.cardholder_name = p.get("cardholder_name")
            order.eci = p.get("eci")
            order.binding_id = p.get("binding_id") or order.binding_id
            order.pending_3ds_code = None
            order.pending_card = None
            order.operations.append(
                OperationRecord(
                    operation="approved",
                    amount=order.amount,
                    status="SUCCESS",
                    created_at_ms=int(p["ts_ms"]),
                )
            )
            return

        if kind == "order.deposited":
            order = self._orders[p["order_id"]]
            dep_amount = int(p["amount"])
            order.status = OrderStatusCode.DEPOSITED
            if order.approved_amount == 0:
                order.approved_amount = order.amount
            order.deposited_amount = dep_amount
            order.deposited_date_ms = int(p["ts_ms"])
            order.action_code = 0
            order.action_code_description = "Approved"
            if p.get("approval_code"):
                order.approval_code = p["approval_code"]
            if p.get("auth_ref_num"):
                order.auth_ref_num = p["auth_ref_num"]
            if p.get("auth_date_time_ms") is not None:
                order.auth_date_time_ms = int(p["auth_date_time_ms"])
            if p.get("masked_pan"):
                order.masked_pan = p["masked_pan"]
            if p.get("card_expiration"):
                order.card_expiration = p["card_expiration"]
            if p.get("payment_system"):
                order.payment_system = p["payment_system"]
            if p.get("cardholder_name") is not None:
                order.cardholder_name = p.get("cardholder_name")
            if p.get("eci") is not None:
                order.eci = p.get("eci")
            if p.get("binding_id"):
                order.binding_id = p["binding_id"]
            order.pending_3ds_code = None
            order.pending_card = None
            order.operations.append(
                OperationRecord(
                    operation="deposited",
                    amount=dep_amount,
                    status="SUCCESS",
                    created_at_ms=int(p["ts_ms"]),
                )
            )
            return

        if kind == "order.reversed":
            order = self._orders[p["order_id"]]
            rev_amount = int(p["amount"])
            if rev_amount >= max(order.deposited_amount, order.approved_amount):
                order.status = OrderStatusCode.REVERSED
                order.approved_amount = 0
                order.deposited_amount = 0
            else:
                if order.deposited_amount > 0:
                    order.deposited_amount = max(0, order.deposited_amount - rev_amount)
                else:
                    order.approved_amount = max(0, order.approved_amount - rev_amount)
                if order.deposited_amount == 0 and order.approved_amount == 0:
                    order.status = OrderStatusCode.REVERSED
            order.action_code = 0
            order.action_code_description = "Reversed"
            order.operations.append(
                OperationRecord(
                    operation="reversed",
                    amount=rev_amount,
                    status="SUCCESS",
                    created_at_ms=int(p["ts_ms"]),
                )
            )
            return

        if kind == "order.refunded":
            order = self._orders[p["order_id"]]
            ref_amount = int(p["amount"])
            order.status = OrderStatusCode.REFUNDED
            order.refunded_amount += ref_amount
            order.refunded_date_ms = int(p["ts_ms"])
            order.action_code = 0
            order.action_code_description = "Refunded"
            order.operations.append(
                OperationRecord(
                    operation="refunded",
                    amount=ref_amount,
                    status="SUCCESS",
                    created_at_ms=int(p["ts_ms"]),
                )
            )
            return

        if kind in {"order.declined", "order.expired"}:
            order = self._orders[p["order_id"]]
            order.status = OrderStatusCode.DECLINED
            order.action_code = int(p["action_code"])
            order.action_code_description = str(p["description"])
            if p.get("masked_pan"):
                order.masked_pan = p["masked_pan"]
            if p.get("card_expiration"):
                order.card_expiration = p["card_expiration"]
            if p.get("payment_system"):
                order.payment_system = p["payment_system"]
            order.pending_3ds_code = None
            order.pending_card = None
            order.operations.append(
                OperationRecord(
                    operation="expired" if kind == "order.expired" else "declined",
                    amount=order.amount,
                    status="DECLINED",
                    created_at_ms=int(p["ts_ms"]),
                    action_code=order.action_code,
                    note=order.action_code_description,
                )
            )
            return

        if kind == "binding.created":
            binding = BindingState(
                binding_id=p["binding_id"],
                merchant=p["merchant"],
                client_id=p["client_id"],
                masked_pan=p["masked_pan"],
                expiry_date=p["expiry_date"],
                payment_system=p["payment_system"],
                card_profile_pan=p["card_profile_pan"],
                active=True,
                created_at_ms=int(p["ts_ms"]),
                initial_order_id=p.get("initial_order_id"),
            )
            self._bindings[binding.binding_id] = binding
            return

        if kind == "binding.activated":
            if p["binding_id"] in self._bindings:
                self._bindings[p["binding_id"]].active = True
            return

        if kind == "binding.deactivated":
            if p["binding_id"] in self._bindings:
                self._bindings[p["binding_id"]].active = False
            return

    def _record_fact(self, kind: str, payload: dict[str, Any]) -> FactEvent:
        event = self.store.append(kind, payload)
        self._apply_fact(event)
        return event

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    def authenticate(self, username: Any, password: Any) -> MerchantCredential | None:
        if not isinstance(username, str) or not isinstance(password, str) or not username or not password:
            return None
        cred = self.settings.merchants.get(username)
        if cred is None:
            return None
        if hmac.compare_digest(cred.password, password):
            return cred
        return None

    def _auth_error(self) -> EngineResult:
        return EngineResult(
            response={"errorCode": "5", "errorMessage": "Access denied"},
            callbacks=[],
        )

    def _resolve_callback_target(self, order: OrderState) -> CallbackTarget | None:
        merchant = self.settings.merchants.get(order.merchant)
        url = (
            order.dynamic_callback_url
            or (merchant.callback_url if merchant else None)
            or self.settings.callback_url
        )
        if not url:
            return None
        secret = (
            (merchant.callback_secret if merchant and merchant.callback_secret else None)
            or self.settings.callback_secret
        )
        return CallbackTarget(url=url, secret=secret, fmt=self.settings.callback_format)

    def _make_callback(self, order: OrderState, operation: str, status: int) -> list[PendingCallback]:
        target = self._resolve_callback_target(order)
        if not target:
            return []
        return [
            PendingCallback(
                order_id=order.order_id,
                order_number=order.order_number,
                operation=operation,
                status=status,
                target=target,
            )
        ]

    def _expire_if_needed(self, order: OrderState) -> list[PendingCallback]:
        if order.status in (OrderStatusCode.CREATED, OrderStatusCode.ACS_PENDING):
            now_ms = self._now_ms()
            if now_ms > order.expires_at_ms:
                self._record_fact(
                    "order.expired",
                    {
                        "order_id": order.order_id,
                        "action_code": -2007,
                        "description": "Order payment session expired",
                        "ts_ms": now_ms,
                    },
                )
                log_event(
                    logger,
                    logging.INFO,
                    "order.expired",
                    order_id=order.order_id,
                    order_number=order.order_number,
                    merchant=order.merchant,
                )
                return self._make_callback(order, "declinedByTimeout", 0)
        return []

    def _check_idempotency(
        self, merchant: str, endpoint: str, key: str | None
    ) -> dict[str, Any] | None:
        if not key:
            return None
        return self._idempotency.get((merchant, endpoint, key))

    def _save_idempotency(
        self, merchant: str, endpoint: str, key: str | None, response: dict[str, Any]
    ) -> None:
        if key:
            self._idempotency[(merchant, endpoint, key)] = response

    def _validate_order_bundle(self, order_bundle: Any, expected_amount: int) -> str | None:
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
            return f"orderBundle items total ({explicit_sum}) does not match order amount ({expected_amount})"
        return None

    # ------------------------------------------------------------------
    # Gateway operations
    # ------------------------------------------------------------------
    def register_order(
        self,
        params: dict[str, Any],
        *,
        two_stage: bool,
        idempotency_key: str | None = None,
    ) -> EngineResult:
        with self._lock:
            cred = self.authenticate(params.get("userName"), params.get("password"))
            if not cred:
                return self._auth_error()

            endpoint = "registerPreAuth" if two_stage else "register"
            cached = self._check_idempotency(cred.username, endpoint, idempotency_key)
            if cached is not None:
                return EngineResult(response=cached, callbacks=[])

            order_number = params.get("orderNumber")
            return_url = params.get("returnUrl")
            amount_raw = params.get("amount")

            if not isinstance(order_number, str) or not order_number.strip():
                return EngineResult({"errorCode": "4", "errorMessage": "orderNumber is required"}, [])
            if not isinstance(return_url, str) or not return_url.strip():
                return EngineResult({"errorCode": "4", "errorMessage": "returnUrl is required"}, [])
            if isinstance(amount_raw, bool) or not isinstance(amount_raw, int) or amount_raw <= 0:
                return EngineResult({"errorCode": "5", "errorMessage": "Error, value of the request parameter: amount"}, [])

            session_timeout = params.get("sessionTimeoutSecs", 1200)
            if isinstance(session_timeout, bool) or not isinstance(session_timeout, int) or session_timeout <= 0:
                return EngineResult({"errorCode": "5", "errorMessage": "Invalid sessionTimeoutSecs"}, [])

            bundle_err = self._validate_order_bundle(params.get("orderBundle"), amount_raw)
            if bundle_err:
                return EngineResult({"errorCode": "5", "errorMessage": bundle_err}, [])

            if (cred.username, order_number) in self._by_order_number:
                return EngineResult(
                    {"errorCode": "1", "errorMessage": "Order with this orderNumber is already registered"},
                    [],
                )

            now_ms = self._now_ms()
            order_id = str(uuid.uuid4())
            self._record_fact(
                "order.registered",
                {
                    "order_id": order_id,
                    "order_number": order_number,
                    "merchant": cred.username,
                    "terminal_id": cred.terminal_id,
                    "amount": amount_raw,
                    "currency": str(params.get("currency") or "643"),
                    "return_url": return_url,
                    "fail_url": params.get("failUrl"),
                    "two_stage": two_stage,
                    "description": params.get("description") or "",
                    "language": params.get("language") or "ru",
                    "client_id": params.get("clientId"),
                    "email": params.get("email"),
                    "phone": params.get("phone"),
                    "ip": params.get("ip"),
                    "json_params": params.get("jsonParams") if isinstance(params.get("jsonParams"), dict) else None,
                    "order_bundle": params.get("orderBundle") if isinstance(params.get("orderBundle"), dict) else None,
                    "dynamic_callback_url": params.get("dynamicCallbackUrl"),
                    "binding_id": params.get("bindingId"),
                    "created_at_ms": now_ms,
                    "expires_at_ms": now_ms + session_timeout * 1000,
                },
            )
            order = self._orders[order_id]
            response = {
                "errorCode": "0",
                "errorMessage": "Success",
                "orderId": order_id,
                "formUrl": f"{self.settings.public_base_url}/pp/pay?orderId={order_id}",
            }
            self._save_idempotency(cred.username, endpoint, idempotency_key, response)
            log_event(
                logger,
                logging.INFO,
                f"order.{endpoint}",
                merchant=cred.username,
                order_id=order_id,
                order_number=order_number,
                amount=amount_raw,
                two_stage=two_stage,
            )
            return EngineResult(response=response, callbacks=self._make_callback(order, "created", 1))

    def _find_order_for_merchant(
        self, merchant: str, order_id: Any = None, order_number: Any = None
    ) -> tuple[OrderState | None, dict[str, Any] | None]:
        order: OrderState | None = None
        if isinstance(order_id, str) and order_id:
            order = self._orders.get(order_id)
        elif isinstance(order_number, str) and order_number:
            mapped = self._by_order_number.get((merchant, order_number))
            order = self._orders.get(mapped) if mapped else None
        else:
            return None, {"errorCode": "4", "errorMessage": "orderId or orderNumber is required"}

        if order is None:
            return None, {"errorCode": "6", "errorMessage": "Order not found"}
        if order.merchant != merchant:
            return None, {"errorCode": "5", "errorMessage": "Access denied"}
        return order, None

    def get_order_status_extended(self, params: dict[str, Any]) -> EngineResult:
        with self._lock:
            cred = self.authenticate(params.get("userName"), params.get("password"))
            if not cred:
                return self._auth_error()

            order, err = self._find_order_for_merchant(
                cred.username, params.get("orderId"), params.get("orderNumber")
            )
            if err or order is None:
                return EngineResult(response=err or {"errorCode": "6", "errorMessage": "Order not found"}, callbacks=[])

            callbacks = self._expire_if_needed(order)
            payment_state = STATE_NAMES.get(order.status, "CREATED")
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
                "operations": [
                    {
                        "operation": op.operation,
                        "amount": op.amount,
                        "status": op.status,
                        "createdAt": op.created_at_ms,
                        "actionCode": op.action_code,
                    }
                    for op in order.operations
                ],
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

            return EngineResult(response=payload, callbacks=callbacks)

    def _complete_payment(
        self,
        order: OrderState,
        *,
        masked_pan: str,
        expiration_yyyymm: str,
        payment_system: str,
        cardholder_name: str | None,
        raw_pan_for_binding: str | None,
        eci: int,
    ) -> list[PendingCallback]:
        now_ms = self._now_ms()
        approval_code = f"{random.randint(100000, 999999)}"
        auth_ref_num = f"{random.randint(10**11, 10**12 - 1)}"

        binding_id = order.binding_id
        if order.client_id and raw_pan_for_binding and not binding_id:
            # Reuse existing active binding for same client + maskedPan if present
            existing = next(
                (
                    b
                    for b in self._bindings.values()
                    if b.merchant == order.merchant
                    and b.client_id == order.client_id
                    and b.masked_pan == masked_pan
                    and b.active
                ),
                None,
            )
            if existing:
                binding_id = existing.binding_id
            else:
                binding_id = str(uuid.uuid4())
                self._record_fact(
                    "binding.created",
                    {
                        "binding_id": binding_id,
                        "merchant": order.merchant,
                        "client_id": order.client_id,
                        "masked_pan": masked_pan,
                        "expiry_date": expiration_yyyymm,
                        "payment_system": payment_system,
                        "card_profile_pan": raw_pan_for_binding,
                        "initial_order_id": order.order_id,
                        "ts_ms": now_ms,
                    },
                )

        if order.two_stage:
            self._record_fact(
                "order.authorized",
                {
                    "order_id": order.order_id,
                    "approval_code": approval_code,
                    "auth_ref_num": auth_ref_num,
                    "masked_pan": masked_pan,
                    "card_expiration": expiration_yyyymm,
                    "payment_system": payment_system,
                    "cardholder_name": cardholder_name,
                    "eci": eci,
                    "binding_id": binding_id,
                    "ts_ms": now_ms,
                },
            )
            log_event(
                logger,
                logging.INFO,
                "order.authorized",
                merchant=order.merchant,
                order_id=order.order_id,
                amount=order.amount,
                pan=masked_pan,
            )
            return self._make_callback(order, "approved", 1)

        self._record_fact(
            "order.deposited",
            {
                "order_id": order.order_id,
                "amount": order.amount,
                "approval_code": approval_code,
                "auth_ref_num": auth_ref_num,
                "auth_date_time_ms": now_ms,
                "masked_pan": masked_pan,
                "card_expiration": expiration_yyyymm,
                "payment_system": payment_system,
                "cardholder_name": cardholder_name,
                "eci": eci,
                "binding_id": binding_id,
                "ts_ms": now_ms,
            },
        )
        log_event(
            logger,
            logging.INFO,
            "order.deposited",
            merchant=order.merchant,
            order_id=order.order_id,
            amount=order.amount,
            pan=masked_pan,
        )
        return self._make_callback(order, "deposited", 1)

    def submit_card_payment(
        self,
        order_id: str,
        *,
        pan: str,
        expiration: str,
        cvc: str,
        cardholder: str | None = None,
    ) -> tuple[str, list[PendingCallback], dict[str, Any]]:
        """Process card form submission. Returns (outcome: 'paid'|'3ds'|'declined'|'error', callbacks, info)."""
        with self._lock:
            order = self._orders.get(order_id)
            if not order:
                return "error", [], {"errorCode": "6", "errorMessage": "Order not found"}

            exp_cbs = self._expire_if_needed(order)
            if exp_cbs or order.status == OrderStatusCode.DECLINED:
                return "declined", exp_cbs, {
                    "errorCode": "0",
                    "actionCode": order.action_code,
                    "errorMessage": order.action_code_description,
                }
            if order.status not in (OrderStatusCode.CREATED, OrderStatusCode.ACS_PENDING):
                return "error", [], {"errorCode": "7", "errorMessage": "Order already processed"}

            ev = evaluate_card(pan, expiration, cvc, order.amount, now=self._now_dt())
            if not ev.valid_format:
                return "error", [], {
                    "errorCode": ev.error_code or "5",
                    "errorMessage": ev.error_message or ev.action_description,
                }

            now_ms = self._now_ms()
            clean_digits = "".join(ch for ch in pan if ch.isdigit())

            if ev.requires_3ds:
                self._record_fact(
                    "order.3ds_started",
                    {
                        "order_id": order.order_id,
                        "masked_pan": ev.masked_pan,
                        "card_expiration": ev.expiration_yyyymm,
                        "payment_system": ev.payment_system,
                        "cardholder_name": cardholder,
                        "acs_code": ev.acs_code or "111111",
                        "pending_card": {
                            "raw_pan": clean_digits,
                            "approved": ev.approved,
                            "action_code": ev.action_code,
                            "action_description": ev.action_description,
                            "expiration_yyyymm": ev.expiration_yyyymm,
                            "payment_system": ev.payment_system,
                            "masked_pan": ev.masked_pan,
                            "cardholder_name": cardholder,
                        },
                        "ts_ms": now_ms,
                    },
                )
                return "3ds", [], {"acsUrl": f"{self.settings.public_base_url}/pp/3ds?orderId={order.order_id}"}

            if not ev.approved:
                self._record_fact(
                    "order.declined",
                    {
                        "order_id": order.order_id,
                        "action_code": ev.action_code,
                        "description": ev.action_description,
                        "masked_pan": ev.masked_pan,
                        "card_expiration": ev.expiration_yyyymm,
                        "payment_system": ev.payment_system,
                        "ts_ms": now_ms,
                    },
                )
                return "declined", self._make_callback(order, "declined", 0), {
                    "actionCode": ev.action_code,
                    "errorMessage": ev.action_description,
                }

            cbs = self._complete_payment(
                order,
                masked_pan=ev.masked_pan,
                expiration_yyyymm=ev.expiration_yyyymm,
                payment_system=ev.payment_system,
                cardholder_name=cardholder,
                raw_pan_for_binding=clean_digits,
                eci=5,
            )
            return "paid", cbs, {"orderStatus": int(order.status)}

    def complete_3ds(self, order_id: str, otp_code: str, *, cancelled: bool = False) -> tuple[str, list[PendingCallback], dict[str, Any]]:
        with self._lock:
            order = self._orders.get(order_id)
            if not order:
                return "error", [], {"errorMessage": "Order not found"}
            exp_cbs = self._expire_if_needed(order)
            if exp_cbs:
                return "declined", exp_cbs, {"actionCode": order.action_code, "errorMessage": order.action_code_description}
            if order.status != OrderStatusCode.ACS_PENDING or not order.pending_card:
                return "error", [], {"errorMessage": "3-D Secure challenge is not active for this order"}

            now_ms = self._now_ms()
            pending = order.pending_card
            if cancelled or otp_code.strip() != (order.pending_3ds_code or "111111"):
                code = -2006 if cancelled else 119
                desc = "3-D Secure authentication cancelled" if cancelled else "3-D Secure authentication failed"
                self._record_fact(
                    "order.declined",
                    {
                        "order_id": order.order_id,
                        "action_code": code,
                        "description": desc,
                        "masked_pan": pending["masked_pan"],
                        "card_expiration": pending["expiration_yyyymm"],
                        "payment_system": pending["payment_system"],
                        "ts_ms": now_ms,
                    },
                )
                return "declined", self._make_callback(order, "declined", 0), {
                    "actionCode": code,
                    "errorMessage": desc,
                }

            if not pending["approved"]:
                self._record_fact(
                    "order.declined",
                    {
                        "order_id": order.order_id,
                        "action_code": pending["action_code"],
                        "description": pending["action_description"],
                        "masked_pan": pending["masked_pan"],
                        "card_expiration": pending["expiration_yyyymm"],
                        "payment_system": pending["payment_system"],
                        "ts_ms": now_ms,
                    },
                )
                return "declined", self._make_callback(order, "declined", 0), {
                    "actionCode": pending["action_code"],
                    "errorMessage": pending["action_description"],
                }

            cbs = self._complete_payment(
                order,
                masked_pan=pending["masked_pan"],
                expiration_yyyymm=pending["expiration_yyyymm"],
                payment_system=pending["payment_system"],
                cardholder_name=pending.get("cardholder_name"),
                raw_pan_for_binding=pending.get("raw_pan"),
                eci=2,
            )
            return "paid", cbs, {"orderStatus": int(order.status)}

    def deposit(self, params: dict[str, Any], *, idempotency_key: str | None = None) -> EngineResult:
        with self._lock:
            cred = self.authenticate(params.get("userName"), params.get("password"))
            if not cred:
                return self._auth_error()

            cached = self._check_idempotency(cred.username, "deposit", idempotency_key)
            if cached is not None:
                return EngineResult(response=cached, callbacks=[])

            order, err = self._find_order_for_merchant(cred.username, params.get("orderId"))
            if err or order is None:
                return EngineResult(err or {"errorCode": "6", "errorMessage": "Order not found"}, [])

            amount_raw = params.get("amount")
            if isinstance(amount_raw, bool) or not isinstance(amount_raw, int) or amount_raw < 0:
                return EngineResult({"errorCode": "5", "errorMessage": "Invalid deposit amount"}, [])

            if order.status != OrderStatusCode.APPROVED:
                return EngineResult(
                    {"errorCode": "7", "errorMessage": "Order cannot be deposited in current state"},
                    [],
                )

            deposit_amount = order.approved_amount if amount_raw == 0 else amount_raw
            if deposit_amount > order.approved_amount:
                return EngineResult(
                    {"errorCode": "5", "errorMessage": "Deposit amount exceeds approved amount"},
                    [],
                )

            self._record_fact(
                "order.deposited",
                {
                    "order_id": order.order_id,
                    "amount": deposit_amount,
                    "ts_ms": self._now_ms(),
                },
            )
            response = {"errorCode": "0", "errorMessage": "Success"}
            self._save_idempotency(cred.username, "deposit", idempotency_key, response)
            log_event(
                logger,
                logging.INFO,
                "order.deposit",
                merchant=cred.username,
                order_id=order.order_id,
                amount=deposit_amount,
            )
            return EngineResult(response=response, callbacks=self._make_callback(order, "deposited", 1))

    def reverse(self, params: dict[str, Any], *, idempotency_key: str | None = None) -> EngineResult:
        with self._lock:
            cred = self.authenticate(params.get("userName"), params.get("password"))
            if not cred:
                return self._auth_error()

            cached = self._check_idempotency(cred.username, "reverse", idempotency_key)
            if cached is not None:
                return EngineResult(response=cached, callbacks=[])

            order, err = self._find_order_for_merchant(cred.username, params.get("orderId"))
            if err or order is None:
                return EngineResult(err or {"errorCode": "6", "errorMessage": "Order not found"}, [])

            if order.status not in (OrderStatusCode.APPROVED, OrderStatusCode.DEPOSITED) or order.refunded_amount > 0:
                return EngineResult(
                    {"errorCode": "7", "errorMessage": "Order cannot be reversed in current state"},
                    [],
                )

            available = order.deposited_amount if order.status == OrderStatusCode.DEPOSITED else order.approved_amount
            amount_raw = params.get("amount")
            if amount_raw is None:
                rev_amount = available
            else:
                if isinstance(amount_raw, bool) or not isinstance(amount_raw, int) or amount_raw <= 0:
                    return EngineResult({"errorCode": "5", "errorMessage": "Invalid reverse amount"}, [])
                if amount_raw > available:
                    return EngineResult({"errorCode": "5", "errorMessage": "Reverse amount exceeds available balance"}, [])
                rev_amount = amount_raw

            self._record_fact(
                "order.reversed",
                {"order_id": order.order_id, "amount": rev_amount, "ts_ms": self._now_ms()},
            )
            response = {"errorCode": "0", "errorMessage": "Success"}
            self._save_idempotency(cred.username, "reverse", idempotency_key, response)
            log_event(
                logger,
                logging.INFO,
                "order.reverse",
                merchant=cred.username,
                order_id=order.order_id,
                amount=rev_amount,
            )
            return EngineResult(response=response, callbacks=self._make_callback(order, "reversed", 1))

    def refund(self, params: dict[str, Any], *, idempotency_key: str | None = None) -> EngineResult:
        with self._lock:
            cred = self.authenticate(params.get("userName"), params.get("password"))
            if not cred:
                return self._auth_error()

            cached = self._check_idempotency(cred.username, "refund", idempotency_key)
            if cached is not None:
                return EngineResult(response=cached, callbacks=[])

            order, err = self._find_order_for_merchant(cred.username, params.get("orderId"))
            if err or order is None:
                return EngineResult(err or {"errorCode": "6", "errorMessage": "Order not found"}, [])

            amount_raw = params.get("amount")
            if isinstance(amount_raw, bool) or not isinstance(amount_raw, int) or amount_raw <= 0:
                return EngineResult({"errorCode": "5", "errorMessage": "Invalid refund amount"}, [])

            if order.status not in (OrderStatusCode.DEPOSITED, OrderStatusCode.REFUNDED):
                return EngineResult(
                    {"errorCode": "7", "errorMessage": "Order must be deposited before refund"},
                    [],
                )

            remaining = order.deposited_amount - order.refunded_amount
            if amount_raw > remaining:
                return EngineResult(
                    {"errorCode": "5", "errorMessage": "Refund amount exceeds deposited balance"},
                    [],
                )

            self._record_fact(
                "order.refunded",
                {"order_id": order.order_id, "amount": amount_raw, "ts_ms": self._now_ms()},
            )
            response = {"errorCode": "0", "errorMessage": "Success"}
            self._save_idempotency(cred.username, "refund", idempotency_key, response)
            log_event(
                logger,
                logging.INFO,
                "order.refund",
                merchant=cred.username,
                order_id=order.order_id,
                amount=amount_raw,
            )
            return EngineResult(response=response, callbacks=self._make_callback(order, "refunded", 1))

    def decline(self, params: dict[str, Any]) -> EngineResult:
        with self._lock:
            cred = self.authenticate(params.get("userName"), params.get("password"))
            if not cred:
                return self._auth_error()

            order, err = self._find_order_for_merchant(
                cred.username, params.get("orderId"), params.get("orderNumber")
            )
            if err or order is None:
                return EngineResult(err or {"errorCode": "6", "errorMessage": "Order not found"}, [])

            if order.status != OrderStatusCode.CREATED:
                return EngineResult(
                    {"errorCode": "7", "errorMessage": "Only unpaid registered orders can be declined"},
                    [],
                )

            self._record_fact(
                "order.declined",
                {
                    "order_id": order.order_id,
                    "action_code": -2001,
                    "description": "Order declined by merchant",
                    "ts_ms": self._now_ms(),
                },
            )
            return EngineResult(
                response={"errorCode": "0", "errorMessage": "Success"},
                callbacks=self._make_callback(order, "declined", 0),
            )

    # ------------------------------------------------------------------
    # Card Bindings
    # ------------------------------------------------------------------
    def get_bindings(self, params: dict[str, Any]) -> EngineResult:
        with self._lock:
            cred = self.authenticate(params.get("userName"), params.get("password"))
            if not cred:
                return self._auth_error()

            client_id = params.get("clientId")
            if not isinstance(client_id, str) or not client_id.strip():
                return EngineResult({"errorCode": "4", "errorMessage": "clientId is required"}, [])

            show_inactive = bool(params.get("showInactive", False))
            items = []
            for b in self._bindings.values():
                if b.merchant != cred.username or b.client_id != client_id:
                    continue
                if not show_inactive and not b.active:
                    continue
                items.append(
                    {
                        "bindingId": b.binding_id,
                        "maskedPan": b.masked_pan,
                        "expiryDate": b.expiry_date,
                        "clientId": b.client_id,
                        "bindingStatus": "ACTIVE" if b.active else "INACTIVE",
                        "paymentSystem": b.payment_system,
                        "creationDate": b.created_at_ms,
                    }
                )
            return EngineResult({"errorCode": "0", "errorMessage": "Success", "bindings": items}, [])

    def bind_card(self, params: dict[str, Any]) -> EngineResult:
        with self._lock:
            cred = self.authenticate(params.get("userName"), params.get("password"))
            if not cred:
                return self._auth_error()

            binding_id = params.get("bindingId")
            if not isinstance(binding_id, str) or not binding_id:
                return EngineResult({"errorCode": "4", "errorMessage": "bindingId is required"}, [])
            binding = self._bindings.get(binding_id)
            if not binding:
                return EngineResult({"errorCode": "2", "errorMessage": "Binding not found"}, [])
            if binding.merchant != cred.username:
                return EngineResult({"errorCode": "5", "errorMessage": "Access denied"}, [])
            if not binding.active:
                self._record_fact("binding.activated", {"binding_id": binding_id, "ts_ms": self._now_ms()})
            return EngineResult({"errorCode": "0", "errorMessage": "Success"}, [])

    def unbind_card(self, params: dict[str, Any]) -> EngineResult:
        with self._lock:
            cred = self.authenticate(params.get("userName"), params.get("password"))
            if not cred:
                return self._auth_error()

            binding_id = params.get("bindingId")
            if not isinstance(binding_id, str) or not binding_id:
                return EngineResult({"errorCode": "4", "errorMessage": "bindingId is required"}, [])
            binding = self._bindings.get(binding_id)
            if not binding:
                return EngineResult({"errorCode": "2", "errorMessage": "Binding not found"}, [])
            if binding.merchant != cred.username:
                return EngineResult({"errorCode": "5", "errorMessage": "Access denied"}, [])
            if binding.active:
                self._record_fact("binding.deactivated", {"binding_id": binding_id, "ts_ms": self._now_ms()})
            return EngineResult({"errorCode": "0", "errorMessage": "Success"}, [])

    def payment_order_binding(self, params: dict[str, Any]) -> EngineResult:
        with self._lock:
            cred = self.authenticate(params.get("userName"), params.get("password"))
            if not cred:
                return self._auth_error()

            order, err = self._find_order_for_merchant(cred.username, params.get("mdOrder"))
            if err or order is None:
                return EngineResult(err or {"errorCode": "6", "errorMessage": "Order not found"}, [])

            exp_cbs = self._expire_if_needed(order)
            if exp_cbs:
                return EngineResult(
                    {"errorCode": "1", "error": "Order payment session expired", "errorMessage": "Order expired"},
                    exp_cbs,
                )
            if order.status != OrderStatusCode.CREATED:
                return EngineResult({"errorCode": "7", "errorMessage": "Order already processed"}, [])

            binding_id = params.get("bindingId")
            if not isinstance(binding_id, str) or not binding_id:
                return EngineResult({"errorCode": "4", "errorMessage": "bindingId is required"}, [])
            binding = self._bindings.get(binding_id)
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

            cvc = str(params.get("cvc") or "111")
            ev = evaluate_card(binding.card_profile_pan, binding.expiry_date, cvc, order.amount, now=self._now_dt())
            if not ev.approved:
                self._record_fact(
                    "order.declined",
                    {
                        "order_id": order.order_id,
                        "action_code": ev.action_code,
                        "description": ev.action_description,
                        "masked_pan": binding.masked_pan,
                        "card_expiration": binding.expiry_date,
                        "payment_system": binding.payment_system,
                        "ts_ms": self._now_ms(),
                    },
                )
                return EngineResult(
                    {
                        "errorCode": "1",
                        "errorMessage": ev.action_description,
                        "redirect": order.fail_url or order.return_url,
                    },
                    self._make_callback(order, "declined", 0),
                )

            cbs = self._complete_payment(
                order,
                masked_pan=binding.masked_pan,
                expiration_yyyymm=binding.expiry_date,
                payment_system=binding.payment_system,
                cardholder_name=None,
                raw_pan_for_binding=None,
                eci=7,
            )
            return EngineResult(
                {
                    "errorCode": "0",
                    "error": "Success",
                    "info": "Payment processed",
                    "redirect": order.return_url,
                },
                cbs,
            )

    # ------------------------------------------------------------------
    # Headless Control & Inspector Queries
    # ------------------------------------------------------------------
    def force_pay(self, order_id: str, pan: str | None = None) -> EngineResult:
        with self._lock:
            order = self._orders.get(order_id)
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
            if not ev.valid_format or not ev.approved:
                self._record_fact(
                    "order.declined",
                    {
                        "order_id": order.order_id,
                        "action_code": ev.action_code,
                        "description": ev.action_description,
                        "masked_pan": ev.masked_pan,
                        "card_expiration": ev.expiration_yyyymm,
                        "payment_system": ev.payment_system,
                        "ts_ms": self._now_ms(),
                    },
                )
                return EngineResult(
                    {"orderId": order.order_id, "orderStatus": int(order.status), "actionCode": ev.action_code},
                    self._make_callback(order, "declined", 0),
                )

            cbs = self._complete_payment(
                order,
                masked_pan=ev.masked_pan,
                expiration_yyyymm=ev.expiration_yyyymm,
                payment_system=ev.payment_system,
                cardholder_name=None,
                raw_pan_for_binding=chosen_pan,
                eci=5,
            )
            return EngineResult({"orderId": order.order_id, "orderStatus": int(order.status)}, cbs)

    def force_decline(self, order_id: str, action_code: int = 116, reason: str = "Declined by mock") -> EngineResult:
        with self._lock:
            order = self._orders.get(order_id)
            if not order:
                return EngineResult({"error": "Order not found"}, [])
            if order.status not in (OrderStatusCode.CREATED, OrderStatusCode.ACS_PENDING):
                return EngineResult({"error": "Order cannot be declined in current state"}, [])

            self._record_fact(
                "order.declined",
                {
                    "order_id": order.order_id,
                    "action_code": action_code,
                    "description": reason,
                    "ts_ms": self._now_ms(),
                },
            )
            return EngineResult(
                {"orderId": order.order_id, "orderStatus": int(order.status), "actionCode": action_code},
                self._make_callback(order, "declined", 0),
            )

    def force_expire(self, order_id: str) -> EngineResult:
        with self._lock:
            order = self._orders.get(order_id)
            if not order:
                return EngineResult({"error": "Order not found"}, [])
            if order.status not in (OrderStatusCode.CREATED, OrderStatusCode.ACS_PENDING):
                return EngineResult({"error": "Order cannot be expired in current state"}, [])
            self._record_fact(
                "order.expired",
                {
                    "order_id": order.order_id,
                    "action_code": -2007,
                    "description": "Order payment session expired",
                    "ts_ms": self._now_ms(),
                },
            )
            return EngineResult(
                {"orderId": order.order_id, "orderStatus": int(order.status)},
                self._make_callback(order, "declinedByTimeout", 0),
            )

    def reset(self) -> None:
        with self._lock:
            self.store.clear()
            self._orders.clear()
            self._by_order_number.clear()
            self._bindings.clear()
            self._idempotency.clear()
            self._deliveries.clear()

    def get_order(self, order_id: str) -> OrderState | None:
        with self._lock:
            return self._orders.get(order_id)

    def list_orders(self) -> list[OrderState]:
        with self._lock:
            return sorted(self._orders.values(), key=lambda o: o.created_at_ms, reverse=True)

    def list_bindings(self) -> list[BindingState]:
        with self._lock:
            return sorted(self._bindings.values(), key=lambda b: b.created_at_ms, reverse=True)

    def record_delivery(self, delivery: CallbackDelivery) -> None:
        with self._lock:
            self._deliveries.insert(0, delivery)
            if len(self._deliveries) > 200:
                del self._deliveries[200:]

    def list_deliveries(self) -> list[CallbackDelivery]:
        with self._lock:
            return list(self._deliveries)

    def find_delivery(self, delivery_id: str) -> CallbackDelivery | None:
        with self._lock:
            return next((d for d in self._deliveries if d.delivery_id == delivery_id), None)

    def build_callback_target_for_order(self, order_id: str) -> CallbackTarget | None:
        with self._lock:
            order = self._orders.get(order_id)
            return self._resolve_callback_target(order) if order else None

"""Domain models and gateway status constants."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import IntEnum
from typing import Any


class OrderStatusCode(IntEnum):
    CREATED = 0
    APPROVED = 1
    DEPOSITED = 2
    REVERSED = 3
    REFUNDED = 4
    ACS_PENDING = 5
    DECLINED = 6


STATE_NAMES: dict[int, str] = {
    OrderStatusCode.CREATED: "CREATED",
    OrderStatusCode.APPROVED: "APPROVED",
    OrderStatusCode.DEPOSITED: "DEPOSITED",
    OrderStatusCode.REVERSED: "REVERSED",
    OrderStatusCode.REFUNDED: "REFUNDED",
    OrderStatusCode.ACS_PENDING: "CREATED",
    OrderStatusCode.DECLINED: "DECLINED",
}


@dataclass
class OperationRecord:
    operation: str
    amount: int
    status: str
    created_at_ms: int
    action_code: int = 0
    note: str = ""
    op_type: str | None = None
    approval_code: str | None = None
    reference_number: str | None = None


@dataclass
class OrderState:
    order_id: str
    order_number: str
    merchant: str
    terminal_id: str
    amount: int
    currency: str
    return_url: str
    fail_url: str | None
    two_stage: bool
    description: str
    language: str
    client_id: str | None
    email: str | None
    phone: str | None
    ip: str | None
    json_params: dict[str, Any] | None
    order_bundle: dict[str, Any] | None
    dynamic_callback_url: str | None
    binding_id: str | None
    created_at_ms: int
    expires_at_ms: int
    status: int = OrderStatusCode.CREATED
    approved_amount: int = 0
    deposited_amount: int = 0
    refunded_amount: int = 0
    action_code: int = 0
    action_code_description: str = "Transaction registered"
    approval_code: str | None = None
    auth_ref_num: str | None = None
    auth_date_time_ms: int | None = None
    deposited_date_ms: int | None = None
    refunded_date_ms: int | None = None
    masked_pan: str | None = None
    card_expiration: str | None = None
    payment_system: str | None = None
    cardholder_name: str | None = None
    eci: int | None = None
    pending_3ds_code: str | None = None
    pending_card: dict[str, Any] | None = None
    operations: list[OperationRecord] = field(default_factory=list)


@dataclass
class BindingState:
    binding_id: str
    merchant: str
    client_id: str
    masked_pan: str
    expiry_date: str
    payment_system: str
    card_profile: str = "generic"
    card_fingerprint: str = ""
    active: bool = True
    created_at_ms: int = 0
    initial_order_id: str | None = None


@dataclass
class OutboxIntent:
    order_id: str
    order_hash: str
    name: str
    delivery_id: str
    order_number: str
    merchant: str
    operation: str
    status: int
    url: str
    fmt: str
    mode: str
    max_tries: int
    due_at_ms: int
    retry_delay_ms: int


@dataclass
class CallbackDelivery:
    delivery_id: str
    order_id: str
    order_number: str
    operation: str
    status: int
    target_url: str
    format: str
    checksum: str | None
    attempts: int
    http_status: int | None
    success: bool
    error: str | None
    timestamp_ms: int
    payload: dict[str, Any]

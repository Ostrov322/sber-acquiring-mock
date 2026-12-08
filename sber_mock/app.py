"""FastAPI gateway application, dual request parser, hosted UI routes, and Control API."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import hmac
import json
import logging
import os
import time
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse
import uuid

from fastapi import BackgroundTasks, FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
import httpx

from . import __version__
from .callbacks import CallbackDispatcher, OutboxWorker
from .config import Settings, load_settings
from .engine import GatewayEngine
from .facts import FactStore
from .logging_setup import configure_logging, log_event
from .models import STATE_NAMES
from .ui import render_3ds_page, render_inspector_page, render_payment_page

logger = logging.getLogger("sber_mock.http")

INT_FIELDS = frozenset({"amount", "sessionTimeoutSecs"})
BOOL_FIELDS = frozenset({"showExpired", "showInactive"})
JSON_FIELDS = frozenset({"jsonParams", "orderBundle"})


def _find_null_key(value: Any, prefix: str = "") -> str | None:
    if value is None:
        return prefix or "root"
    if isinstance(value, dict):
        for key, item in value.items():
            path = f"{prefix}.{key}" if prefix else str(key)
            found = _find_null_key(item, path)
            if found:
                return found
    elif isinstance(value, list):
        for idx, item in enumerate(value):
            found = _find_null_key(item, f"{prefix}[{idx}]")
            if found:
                return found
    return None


def _coerce_flat_params(raw: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in raw.items():
        if isinstance(value, str):
            if key in INT_FIELDS:
                try:
                    out[key] = int(value)
                except ValueError:
                    out[key] = value
            elif key in BOOL_FIELDS:
                out[key] = value.strip().lower() in {"1", "true", "yes"}
            elif key in JSON_FIELDS:
                if value.strip():
                    out[key] = json.loads(value)
                else:
                    out[key] = {}
            else:
                out[key] = value
        else:
            out[key] = value
    return out


async def _parse_gateway_params(
    request: Request, strict_null: bool
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    content_type = (request.headers.get("content-type") or "").lower()
    raw_body = await request.body()

    if "application/json" in content_type or (
        raw_body.strip().startswith(b"{") and "application/x-www-form-urlencoded" not in content_type
    ):
        try:
            parsed = json.loads(raw_body.decode("utf-8")) if raw_body.strip() else {}
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None, {"errorCode": "5", "errorMessage": "Invalid JSON body"}
        if not isinstance(parsed, dict):
            return None, {"errorCode": "5", "errorMessage": "JSON body must be an object"}
        if strict_null:
            null_key = _find_null_key(parsed)
            if null_key:
                return None, {
                    "errorCode": "5",
                    "errorMessage": f"Null value is not allowed for parameter: {null_key}",
                }
        return parsed, None

    merged: dict[str, Any] = dict(request.query_params)
    if raw_body.strip():
        try:
            form_pairs = parse_qsl(raw_body.decode("utf-8"), keep_blank_values=True)
            for k, v in form_pairs:
                merged[k] = v
        except UnicodeDecodeError:
            return None, {"errorCode": "5", "errorMessage": "Invalid form body"}

    try:
        coerced = _coerce_flat_params(merged)
    except json.JSONDecodeError:
        return None, {"errorCode": "5", "errorMessage": "Invalid JSON in form field"}
    if strict_null:
        null_key = _find_null_key(coerced)
        if null_key:
            return None, {
                "errorCode": "5",
                "errorMessage": f"Null value is not allowed for parameter: {null_key}",
            }
    return coerced, None


def _append_order_query(url: str, order_id: str) -> str:
    parsed = urlparse(url)
    query = dict(parse_qsl(parsed.query, keep_blank_values=True))
    query["orderId"] = order_id
    return urlunparse(parsed._replace(query=urlencode(query)))


def create_app(
    settings: Settings | None = None,
    *,
    callback_transport: httpx.AsyncBaseTransport | None = None,
    clock: Any = None,
) -> FastAPI:
    cfg = settings or load_settings()
    configure_logging(cfg.log_level, cfg.log_format)

    store = FactStore(data_dir=cfg.data_dir, ephemeral=cfg.ephemeral)
    engine = GatewayEngine(cfg, store, clock=clock)
    dispatcher = CallbackDispatcher(
        retries=cfg.callback_retries,
        retry_delay=cfg.callback_retry_delay,
        transport=callback_transport,
    )
    outbox_worker = OutboxWorker(
        store,
        cfg,
        dispatcher,
        clock=clock,
        attempt_timeout_ms=int(cfg.outbox_attempt_timeout_secs * 1000),
    )

    async def _periodic_maintenance() -> None:
        while True:
            await asyncio.sleep(2.0)
            try:
                await outbox_worker.sweep()
                store.cleanup_ttl(
                    ttl_orders_secs=cfg.ttl_orders_secs,
                    ttl_bindings_secs=cfg.ttl_bindings_secs,
                    ttl_tmp_secs=cfg.ttl_tmp_secs,
                )
            except Exception as exc:
                log_event(
                    logger,
                    logging.WARNING,
                    "outbox.periodic_sweep_error",
                    pid=os.getpid(),
                    error=str(exc),
                )

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        try:
            await outbox_worker.sweep(force=True, reconcile_limit=None)
        except Exception as exc:
            log_event(
                logger,
                logging.WARNING,
                "outbox.startup_sweep_error",
                pid=os.getpid(),
                error=str(exc),
            )
        sweep_task = asyncio.create_task(_periodic_maintenance())
        try:
            yield
        finally:
            sweep_task.cancel()
            try:
                await sweep_task
            except asyncio.CancelledError:
                pass
            store.close()

    app = FastAPI(title="sber-acquiring-mock", version=__version__, lifespan=lifespan)
    app.state.settings = cfg
    app.state.store = store
    app.state.engine = engine
    app.state.dispatcher = dispatcher
    app.state.outbox_worker = outbox_worker

    async def _deliver_outbox(intents: list[tuple[str, str]]) -> None:
        for order_id, name in intents:
            await outbox_worker.deliver_intent(order_id, name)
        await outbox_worker.sweep()
        store.cleanup_ttl(
            ttl_orders_secs=cfg.ttl_orders_secs,
            ttl_bindings_secs=cfg.ttl_bindings_secs,
            ttl_tmp_secs=cfg.ttl_tmp_secs,
        )

    def _schedule_outbox(
        background_tasks: BackgroundTasks,
        intents: list[tuple[str, str]],
        *,
        maintain: bool = False,
    ) -> None:
        if intents or maintain:
            background_tasks.add_task(_deliver_outbox, intents)

    @app.middleware("http")
    async def structured_request_logging(request: Request, call_next: Any):
        request_id = request.headers.get("x-request-id") or str(uuid.uuid4())
        start = time.perf_counter()
        response = await call_next(request)
        duration_ms = round((time.perf_counter() - start) * 1000.0, 2)
        response.headers["X-Request-Id"] = request_id
        log_event(
            logger,
            logging.INFO,
            "http.request",
            pid=os.getpid(),
            request_id=request_id,
            method=request.method,
            path=request.url.path,
            status_code=response.status_code,
            duration_ms=duration_ms,
        )
        return response

    def _register_gateway_endpoint(path_suffix: str, handler: Any) -> None:
        app.add_api_route(
            f"/ecomm/gw/partner/api/v1/{path_suffix}",
            handler,
            methods=["POST", "GET"],
        )
        app.add_api_route(
            f"/payment/rest/{path_suffix}",
            handler,
            methods=["POST", "GET"],
        )

    async def _handle_register(request: Request, background_tasks: BackgroundTasks, two_stage: bool):
        params, err = await _parse_gateway_params(request, cfg.strict_null)
        if err or params is None:
            return JSONResponse(err or {"errorCode": "5", "errorMessage": "Bad request"})
        res = engine.register_order(
            params,
            two_stage=two_stage,
            idempotency_key=request.headers.get("x-idempotencyKey"),
        )
        _schedule_outbox(background_tasks, res.outbox_intents)
        return JSONResponse(res.response)

    async def register_ep(request: Request, background_tasks: BackgroundTasks):
        return await _handle_register(request, background_tasks, two_stage=False)

    async def register_pre_auth_ep(request: Request, background_tasks: BackgroundTasks):
        return await _handle_register(request, background_tasks, two_stage=True)

    async def deposit_ep(request: Request, background_tasks: BackgroundTasks):
        params, err = await _parse_gateway_params(request, cfg.strict_null)
        if err or params is None:
            return JSONResponse(err)
        res = engine.deposit(params, idempotency_key=request.headers.get("x-idempotencyKey"))
        _schedule_outbox(background_tasks, res.outbox_intents)
        return JSONResponse(res.response)

    async def reverse_ep(request: Request, background_tasks: BackgroundTasks):
        params, err = await _parse_gateway_params(request, cfg.strict_null)
        if err or params is None:
            return JSONResponse(err)
        res = engine.reverse(params, idempotency_key=request.headers.get("x-idempotencyKey"))
        _schedule_outbox(background_tasks, res.outbox_intents)
        return JSONResponse(res.response)

    async def refund_ep(request: Request, background_tasks: BackgroundTasks):
        params, err = await _parse_gateway_params(request, cfg.strict_null)
        if err or params is None:
            return JSONResponse(err)
        res = engine.refund(params, idempotency_key=request.headers.get("x-idempotencyKey"))
        _schedule_outbox(background_tasks, res.outbox_intents)
        return JSONResponse(res.response)

    async def status_ep(request: Request, background_tasks: BackgroundTasks):
        params, err = await _parse_gateway_params(request, cfg.strict_null)
        if err or params is None:
            return JSONResponse(err)
        res = engine.get_order_status_extended(params)
        _schedule_outbox(background_tasks, res.outbox_intents, maintain=True)
        return JSONResponse(res.response)

    async def decline_ep(request: Request, background_tasks: BackgroundTasks):
        params, err = await _parse_gateway_params(request, cfg.strict_null)
        if err or params is None:
            return JSONResponse(err)
        res = engine.decline(params, idempotency_key=request.headers.get("x-idempotencyKey"))
        _schedule_outbox(background_tasks, res.outbox_intents)
        return JSONResponse(res.response)

    async def payment_binding_ep(request: Request, background_tasks: BackgroundTasks):
        params, err = await _parse_gateway_params(request, cfg.strict_null)
        if err or params is None:
            return JSONResponse(err)
        res = engine.payment_order_binding(
            params, idempotency_key=request.headers.get("x-idempotencyKey")
        )
        _schedule_outbox(background_tasks, res.outbox_intents)
        return JSONResponse(res.response)

    async def get_bindings_ep(request: Request):
        params, err = await _parse_gateway_params(request, cfg.strict_null)
        if err or params is None:
            return JSONResponse(err)
        return JSONResponse(engine.get_bindings(params).response)

    async def bind_card_ep(request: Request):
        params, err = await _parse_gateway_params(request, cfg.strict_null)
        if err or params is None:
            return JSONResponse(err)
        return JSONResponse(engine.bind_card(params).response)

    async def unbind_card_ep(request: Request):
        params, err = await _parse_gateway_params(request, cfg.strict_null)
        if err or params is None:
            return JSONResponse(err)
        return JSONResponse(engine.unbind_card(params).response)

    _register_gateway_endpoint("register.do", register_ep)
    _register_gateway_endpoint("registerPreAuth.do", register_pre_auth_ep)
    _register_gateway_endpoint("deposit.do", deposit_ep)
    _register_gateway_endpoint("reverse.do", reverse_ep)
    _register_gateway_endpoint("refund.do", refund_ep)
    _register_gateway_endpoint("getOrderStatusExtended.do", status_ep)
    _register_gateway_endpoint("decline.do", decline_ep)
    _register_gateway_endpoint("paymentOrderBinding.do", payment_binding_ep)
    _register_gateway_endpoint("getBindings.do", get_bindings_ep)
    _register_gateway_endpoint("bindCard.do", bind_card_ep)
    _register_gateway_endpoint("unbindCard.do", unbind_card_ep)

    # ------------------------------------------------------------------
    # Hosted Payment Page & 3-D Secure Challenge
    # ------------------------------------------------------------------
    @app.get("/pp/pay", response_class=HTMLResponse)
    async def hosted_payment_page(orderId: str = ""):
        order = engine.get_order(orderId, include_meta=True)
        if not order:
            return HTMLResponse("<h1>Order not found</h1>", status_code=404)
        return HTMLResponse(render_payment_page(order))

    @app.post("/pp/submit")
    async def hosted_payment_submit(request: Request, background_tasks: BackgroundTasks):
        form = await request.form()
        order_id = str(form.get("orderId") or "")
        action = str(form.get("action") or "pay")
        order = engine.get_order(order_id, include_meta=True)
        if not order:
            return HTMLResponse("<h1>Order not found</h1>", status_code=404)

        if action == "decline":
            res = engine.force_decline(order_id, action_code=-2006, reason="Cancelled by payer")
            _schedule_outbox(background_tasks, res.outbox_intents)
            target = order.fail_url or order.return_url
            return RedirectResponse(_append_order_query(target, order_id), status_code=303)

        outcome, intents, info = engine.submit_card_payment(
            order_id,
            pan=str(form.get("pan") or ""),
            expiration=str(form.get("expiration") or ""),
            cvc=str(form.get("cvc") or ""),
            cardholder=str(form.get("cardholder") or "").strip() or None,
        )
        _schedule_outbox(background_tasks, intents)

        if outcome == "error":
            return HTMLResponse(
                render_payment_page(order, error=str(info.get("errorMessage") or "Invalid card")),
                status_code=400,
            )
        if outcome == "3ds":
            return RedirectResponse(f"/pp/3ds?orderId={order_id}", status_code=303)
        if outcome == "declined":
            target = order.fail_url or order.return_url
            return RedirectResponse(_append_order_query(target, order_id), status_code=303)
        return RedirectResponse(_append_order_query(order.return_url, order_id), status_code=303)

    @app.get("/pp/3ds", response_class=HTMLResponse)
    async def hosted_3ds_page(orderId: str = ""):
        order = engine.get_order(orderId)
        if not order:
            return HTMLResponse("<h1>Order not found</h1>", status_code=404)
        return HTMLResponse(render_3ds_page(order))

    @app.post("/pp/3ds/submit")
    async def hosted_3ds_submit(request: Request, background_tasks: BackgroundTasks):
        form = await request.form()
        order_id = str(form.get("orderId") or "")
        action = str(form.get("action") or "confirm")
        otp = str(form.get("otp") or "")
        order = engine.get_order(order_id)
        if not order:
            return HTMLResponse("<h1>Order not found</h1>", status_code=404)

        outcome, intents, info = engine.complete_3ds(
            order_id, otp, cancelled=(action == "cancel")
        )
        _schedule_outbox(background_tasks, intents)

        if outcome == "error":
            return HTMLResponse(
                render_3ds_page(order, error=str(info.get("errorMessage") or "3DS error")),
                status_code=400,
            )
        if outcome == "declined":
            target = order.fail_url or order.return_url
            return RedirectResponse(_append_order_query(target, order_id), status_code=303)
        return RedirectResponse(_append_order_query(order.return_url, order_id), status_code=303)

    # ------------------------------------------------------------------
    # Headless Control API & Inspector UI
    # ------------------------------------------------------------------
    def _check_control_access(request: Request) -> JSONResponse | None:
        if not cfg.control_api_enabled:
            return JSONResponse({"error": "Control API is disabled"}, status_code=403)
        if cfg.control_api_token:
            provided = (request.headers.get("x-mock-control-token") or "").strip()
            if not provided:
                auth_hdr = (request.headers.get("authorization") or "").strip()
                if auth_hdr.lower().startswith("bearer "):
                    provided = auth_hdr[7:].strip()
            if not provided or not hmac.compare_digest(
                cfg.control_api_token.encode("utf-8"),
                provided.encode("utf-8"),
            ):
                return JSONResponse({"error": "Unauthorized control request"}, status_code=401)
        return None

    @app.get("/_mock/health")
    async def mock_health():
        return {
            "ok": True,
            "version": __version__,
            "ephemeral": cfg.ephemeral,
            "pid": os.getpid(),
            "storage": "immutable_facts",
        }

    @app.get("/_mock/state")
    async def mock_state(request: Request):
        denied = _check_control_access(request)
        if denied is not None:
            return denied
        return {
            "orders": [
                {
                    "orderId": o.order_id,
                    "orderNumber": o.order_number,
                    "merchant": o.merchant,
                    "twoStage": o.two_stage,
                    "orderStatus": int(o.status),
                    "paymentState": STATE_NAMES.get(o.status, "CREATED"),
                    "amount": o.amount,
                    "approvedAmount": o.approved_amount,
                    "depositedAmount": o.deposited_amount,
                    "refundedAmount": o.refunded_amount,
                    "maskedPan": o.masked_pan,
                    "bindingId": o.binding_id,
                    "operations": [
                        {"operation": op.operation, "amount": op.amount, "status": op.status}
                        for op in o.operations
                    ],
                }
                for o in engine.list_orders()
            ],
            "bindings": [
                {
                    "bindingId": b.binding_id,
                    "merchant": b.merchant,
                    "clientId": b.client_id,
                    "maskedPan": b.masked_pan,
                    "paymentSystem": b.payment_system,
                    "active": b.active,
                }
                for b in engine.list_bindings()
            ],
        }

    @app.post("/_mock/orders/{order_id}/pay")
    async def mock_force_pay(order_id: str, request: Request, background_tasks: BackgroundTasks):
        denied = _check_control_access(request)
        if denied is not None:
            return denied
        raw = await request.body()
        body = json.loads(raw.decode("utf-8")) if raw.strip() else {}
        res = engine.force_pay(order_id, pan=body.get("pan"))
        _schedule_outbox(background_tasks, res.outbox_intents)
        status_code = 404 if res.response.get("error") == "Order not found" else 200
        return JSONResponse(res.response, status_code=status_code)

    @app.post("/_mock/orders/{order_id}/decline")
    async def mock_force_decline(order_id: str, request: Request, background_tasks: BackgroundTasks):
        denied = _check_control_access(request)
        if denied is not None:
            return denied
        raw = await request.body()
        body = json.loads(raw.decode("utf-8")) if raw.strip() else {}
        res = engine.force_decline(
            order_id,
            action_code=int(body.get("actionCode", 116)),
            reason=str(body.get("reason") or "Declined by mock"),
        )
        _schedule_outbox(background_tasks, res.outbox_intents)
        status_code = 404 if res.response.get("error") == "Order not found" else 200
        return JSONResponse(res.response, status_code=status_code)

    @app.post("/_mock/orders/{order_id}/expire")
    async def mock_force_expire(order_id: str, request: Request, background_tasks: BackgroundTasks):
        denied = _check_control_access(request)
        if denied is not None:
            return denied
        res = engine.force_expire(order_id)
        _schedule_outbox(background_tasks, res.outbox_intents)
        status_code = 404 if res.response.get("error") == "Order not found" else 200
        return JSONResponse(res.response, status_code=status_code)

    @app.post("/_mock/reset")
    async def mock_reset(request: Request):
        denied = _check_control_access(request)
        if denied is not None:
            return denied
        engine.reset()
        return {"ok": True}

    @app.get("/_mock/callbacks")
    async def mock_callbacks(request: Request):
        denied = _check_control_access(request)
        if denied is not None:
            return denied
        return {
            "deliveries": [
                {
                    "deliveryId": d.delivery_id,
                    "orderId": d.order_id,
                    "orderNumber": d.order_number,
                    "operation": d.operation,
                    "status": d.status,
                    "targetUrl": d.target_url,
                    "format": d.format,
                    "checksum": d.checksum,
                    "attempts": d.attempts,
                    "httpStatus": d.http_status,
                    "success": d.success,
                    "error": d.error,
                    "timestampMs": d.timestamp_ms,
                }
                for d in outbox_worker.list_deliveries()
            ]
        }

    @app.post("/_mock/callbacks/{delivery_id}/resend")
    async def mock_resend_callback(delivery_id: str, request: Request):
        denied = _check_control_access(request)
        if denied is not None:
            return denied
        created_intent = engine.create_resend_intent(delivery_id)
        if not created_intent:
            return JSONResponse({"error": "Delivery not found"}, status_code=404)
        order_id, resend_name = created_intent
        delivery = await outbox_worker.deliver_intent(order_id, resend_name)
        if not delivery:
            return JSONResponse({"error": "Delivery failed to dispatch"}, status_code=500)
        return {
            "ok": delivery.success,
            "deliveryId": delivery.delivery_id,
            "httpStatus": delivery.http_status,
        }

    @app.get("/", include_in_schema=False)
    async def root_redirect():
        return RedirectResponse("/_ui/", status_code=302)

    @app.get("/_ui", include_in_schema=False)
    async def ui_redirect():
        return RedirectResponse("/_ui/", status_code=308)

    @app.get("/_ui/", response_class=HTMLResponse)
    async def inspector_ui():
        return HTMLResponse(render_inspector_page())

    return app

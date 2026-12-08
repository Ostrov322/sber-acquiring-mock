import json

from fastapi.testclient import TestClient
import httpx

from sber_mock.app import create_app
from sber_mock.callbacks import (
    build_checksum_string,
    compute_callback_checksum,
    verify_callback_checksum,
)
from sber_mock.config import MerchantCredential, Settings


def test_checksum_canonical_format_and_verification():
    params = {
        "status": 1,
        "orderNumber": "ord-100",
        "operation": "deposited",
        "mdOrder": "uuid-123",
        "checksum": "IGNORED",
    }
    assert (
        build_checksum_string(params)
        == "mdOrder;uuid-123;operation;deposited;orderNumber;ord-100;status;1;"
    )
    sig = compute_callback_checksum(params, "secret-key")
    assert sig == sig.upper()
    assert len(sig) == 64
    assert verify_callback_checksum(params, "secret-key", sig)
    assert verify_callback_checksum(params, "secret-key", sig.lower())
    assert not verify_callback_checksum(params, "wrong-key", sig)


def test_callback_dispatch_retries_and_hmac_headers():
    seen_requests: list[tuple[str, dict, dict]] = []
    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        body = json.loads(request.content.decode("utf-8")) if request.content else {}
        seen_requests.append((str(request.url), dict(request.headers), body))
        # Fail first attempt, succeed on second
        if attempts["count"] == 1:
            return httpx.Response(503, text="retry later")
        return httpx.Response(200, json={"received": True})

    settings = Settings(
        ephemeral=True,
        merchants={"m": MerchantCredential("m", "p")},
        callback_secret="super-secret-hmac",
        callback_format="json_checksum",
        callback_retries=3,
        callback_retry_delay=0.0,
    )
    client = TestClient(create_app(settings, callback_transport=httpx.MockTransport(handler)))

    reg = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "cb-order-1",
            "amount": 10000,
            "returnUrl": "https://shop.local/ok",
            "dynamicCallbackUrl": "https://merchant.local/webhook",
        },
    ).json()
    order_id = reg["orderId"]
    # Registration callback failed once then succeeded on attempt 2
    assert attempts["count"] == 2

    client.post(f"/_mock/orders/{order_id}/pay", json={})
    assert len(seen_requests) == 3

    url, headers, payload = seen_requests[-1]
    assert url == "https://merchant.local/webhook"
    assert payload["mdOrder"] == order_id
    assert payload["orderNumber"] == "cb-order-1"
    assert payload["operation"] == "deposited"
    assert payload["status"] == 1
    assert verify_callback_checksum(payload, "super-secret-hmac", payload["checksum"])
    assert headers.get("x-callback-checksum") == payload["checksum"]


def test_legacy_hmac_callback_format_uses_query_params():
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200)

    settings = Settings(
        ephemeral=True,
        merchants={"m": MerchantCredential("m", "p")},
        callback_url="https://merchant.local/legacy-cb",
        callback_secret="legacy-sec",
        callback_format="legacy_hmac",
        callback_retries=1,
        callback_retry_delay=0.0,
    )
    client = TestClient(create_app(settings, callback_transport=httpx.MockTransport(handler)))
    reg = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "legacy-cb-1",
            "amount": 5000,
            "returnUrl": "https://shop.local/ok",
        },
    ).json()
    assert len(seen) == 1
    assert seen[0].method == "GET"
    params = dict(seen[0].url.params)
    assert params["mdOrder"] == reg["orderId"]
    assert params["operation"] == "created"
    assert verify_callback_checksum(params, "legacy-sec", params["checksum"])

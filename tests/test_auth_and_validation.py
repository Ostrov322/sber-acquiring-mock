from fastapi.testclient import TestClient

from sber_mock.app import create_app
from sber_mock.config import MerchantCredential, Settings


def _make_client(**kwargs) -> TestClient:
    settings = Settings(
        ephemeral=True,
        merchants={
            "merchant_a": MerchantCredential("merchant_a", "pass_a", terminal_id="20000001"),
            "merchant_b": MerchantCredential("merchant_b", "pass_b", terminal_id="20000002"),
        },
        **kwargs,
    )
    return TestClient(create_app(settings))


def test_rejects_invalid_and_missing_credentials():
    client = _make_client()

    bad_pass = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "merchant_a",
            "password": "wrong",
            "orderNumber": "ord-1",
            "amount": 10000,
            "returnUrl": "https://shop.local/ok",
        },
    )
    assert bad_pass.status_code == 200
    assert bad_pass.json()["errorCode"] == "5"

    unknown_user = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "nobody",
            "password": "pass_a",
            "orderNumber": "ord-2",
            "amount": 10000,
            "returnUrl": "https://shop.local/ok",
        },
    )
    assert unknown_user.json()["errorCode"] == "5"


def test_strict_null_validation_rejects_null_fields_and_nested_nulls():
    client = _make_client(strict_null=True)

    top_null = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "merchant_a",
            "password": "pass_a",
            "orderNumber": "ord-null-1",
            "amount": 10000,
            "returnUrl": "https://shop.local/ok",
            "failUrl": None,
        },
    )
    assert top_null.json()["errorCode"] == "5"
    assert "failUrl" in top_null.json()["errorMessage"]

    nested_null = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "merchant_a",
            "password": "pass_a",
            "orderNumber": "ord-null-2",
            "amount": 10000,
            "returnUrl": "https://shop.local/ok",
            "jsonParams": {"nested": None},
        },
    )
    assert nested_null.json()["errorCode"] == "5"
    assert "jsonParams.nested" in nested_null.json()["errorMessage"]


def test_duplicate_order_number_and_cross_merchant_isolation():
    client = _make_client()

    first = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "merchant_a",
            "password": "pass_a",
            "orderNumber": "ord-shared",
            "amount": 15000,
            "returnUrl": "https://shop.local/ok",
        },
    ).json()
    assert first["errorCode"] == "0"

    dup = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "merchant_a",
            "password": "pass_a",
            "orderNumber": "ord-shared",
            "amount": 15000,
            "returnUrl": "https://shop.local/ok",
        },
    ).json()
    assert dup["errorCode"] == "1"

    # Cross-merchant lookup by orderId is blocked
    cross = client.post(
        "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
        json={
            "userName": "merchant_b",
            "password": "pass_b",
            "orderId": first["orderId"],
        },
    ).json()
    assert cross["errorCode"] == "5"

    # Same orderNumber for merchant_b is allowed independently
    other = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "merchant_b",
            "password": "pass_b",
            "orderNumber": "ord-shared",
            "amount": 15000,
            "returnUrl": "https://shop.local/ok",
        },
    ).json()
    assert other["errorCode"] == "0"
    assert other["orderId"] != first["orderId"]


def test_idempotency_key_and_order_bundle_sum_validation():
    client = _make_client()

    bad_bundle = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "merchant_a",
            "password": "pass_a",
            "orderNumber": "ord-bundle-bad",
            "amount": 10000,
            "returnUrl": "https://shop.local/ok",
            "orderBundle": {"cartItems": {"items": [{"itemAmount": 5000}]}},
        },
    ).json()
    assert bad_bundle["errorCode"] == "5"

    headers = {"x-idempotencyKey": "idem-123"}
    payload = {
        "userName": "merchant_a",
        "password": "pass_a",
        "orderNumber": "ord-idem-1",
        "amount": 10000,
        "returnUrl": "https://shop.local/ok",
        "orderBundle": {"cartItems": {"items": [{"itemAmount": 10000}]}},
    }
    res1 = client.post("/ecomm/gw/partner/api/v1/register.do", json=payload, headers=headers).json()
    res2 = client.post("/ecomm/gw/partner/api/v1/register.do", json=payload, headers=headers).json()
    assert res1["errorCode"] == "0"
    assert res1 == res2


def test_supports_legacy_payment_rest_form_urlencoded():
    client = _make_client()

    res = client.post(
        "/payment/rest/register.do",
        data={
            "userName": "merchant_a",
            "password": "pass_a",
            "orderNumber": "legacy-form-1",
            "amount": "25000",
            "returnUrl": "https://shop.local/ok",
        },
    )
    assert res.status_code == 200
    body = res.json()
    assert body["errorCode"] == "0"

    status = client.post(
        "/payment/rest/getOrderStatusExtended.do",
        data={
            "userName": "merchant_a",
            "password": "pass_a",
            "orderId": body["orderId"],
        },
    ).json()
    assert status["orderStatus"] == 0
    assert status["amount"] == 25000

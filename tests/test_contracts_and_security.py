import json
import re

from fastapi.testclient import TestClient
import httpx

from sber_mock.app import create_app
from sber_mock.config import MerchantCredential, Settings
from sber_mock.engine import GatewayEngine
from sber_mock.facts import FactStore


def test_v113_operations_schema_and_expiration_date_precedence():
    now_ms = [1_700_000_000_000]  # 2023-11-14T22:13:20Z
    settings = Settings(
        ephemeral=True,
        merchants={"m": MerchantCredential("m", "p")},
    )
    client = TestClient(create_app(settings, clock=lambda: now_ms[0]))

    # Pre-auth -> authorize -> capture -> refund verifies strict operations[] schema
    reg = client.post(
        "/ecomm/gw/partner/api/v1/registerPreAuth.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "op-schema-1",
            "amount": 30000,
            "returnUrl": "https://shop.local/ok",
        },
    ).json()
    oid = reg["orderId"]
    client.post(f"/_mock/orders/{oid}/pay", json={})
    client.post(
        "/ecomm/gw/partner/api/v1/deposit.do",
        json={"userName": "m", "password": "p", "orderId": oid, "amount": 30000},
    )
    client.post(
        "/ecomm/gw/partner/api/v1/refund.do",
        json={"userName": "m", "password": "p", "orderId": oid, "amount": 5000},
    )

    st = client.post(
        "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
        json={"userName": "m", "password": "p", "orderId": oid},
    ).json()
    allowed_keys = {"date", "type", "amount", "referenceNumber", "approvalCode", "actionCode"}
    assert [op["type"] for op in st["operations"]] == [
        "PREAUTHORIZATION",
        "COMPLETION",
        "REFUND",
    ]
    for op in st["operations"]:
        assert set(op.keys()).issubset(allowed_keys)
        assert "operation" not in op
        assert "createdAt" not in op
        assert "status" not in op
        assert isinstance(op["date"], int)
        assert isinstance(op["actionCode"], int)

    # expirationDate takes precedence over longer sessionTimeoutSecs
    reg_exp = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "exp-date-prec-1",
            "amount": 10000,
            "returnUrl": "https://shop.local/ok",
            "sessionTimeoutSecs": 3600,
            "expirationDate": "2023-11-14T22:13:50",
        },
    ).json()
    assert reg_exp["errorCode"] == "0"
    now_ms[0] += 35_000  # 35s elapsed (< 3600s, > 30s expirationDate)
    expired = client.post(
        "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
        json={"userName": "m", "password": "p", "orderId": reg_exp["orderId"]},
    ).json()
    assert expired["orderStatus"] == 6
    assert expired["actionCode"] == -2007


def test_declined_payment_leaves_no_binding_and_distinct_pan_fingerprints(tmp_path):
    settings = Settings(
        data_dir=tmp_path,
        ephemeral=False,
        merchants={"m": MerchantCredential("m", "p")},
    )
    client = TestClient(create_app(settings))
    reg_fail = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "dec-no-bind",
            "amount": 5000,
            "returnUrl": "https://shop.local/ok",
            "clientId": "c-nobind",
        },
    ).json()
    client.post(
        "/pp/submit",
        data={
            "orderId": reg_fail["orderId"],
            "action": "pay",
            "pan": "2202202107593166",  # Expired -> decline 101
            "expiration": "06/22",
            "cvc": "123",
        },
        follow_redirects=False,
    )
    assert (
        client.post(
            "/ecomm/gw/partner/api/v1/getBindings.do",
            json={"userName": "m", "password": "p", "clientId": "c-nobind", "showExpired": True},
        ).json()["bindings"]
        == []
    )

    # Distinct Luhn-valid cards sharing same first6/last4 do not merge bindings
    for idx, pan in enumerate(("2202205000012424", "2202205000012424")):
        r = client.post(
            "/ecomm/gw/partner/api/v1/register.do",
            json={
                "userName": "m",
                "password": "p",
                "orderNumber": f"same-card-{idx}",
                "amount": 5000,
                "returnUrl": "https://shop.local/ok",
                "clientId": "c-dedup",
            },
        ).json()
        client.post(f"/_mock/orders/{r['orderId']}/pay", json={"pan": pan})
    r_diff_exp = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "diff-exp-card",
            "amount": 5000,
            "returnUrl": "https://shop.local/ok",
            "clientId": "c-dedup",
        },
    ).json()
    client.post(
        "/pp/submit",
        data={
            "orderId": r_diff_exp["orderId"],
            "action": "pay",
            "pan": "2202205000012424",
            "expiration": "12/36",
            "cvc": "669",
        },
        follow_redirects=False,
    )
    dedup_bindings = client.post(
        "/ecomm/gw/partner/api/v1/getBindings.do",
        json={"userName": "m", "password": "p", "clientId": "c-dedup"},
    ).json()["bindings"]
    assert len(dedup_bindings) == 2


def test_acs_pending_blocks_card_switch_and_decline_idempotency():
    client = TestClient(
        create_app(Settings(ephemeral=True, merchants={"m": MerchantCredential("m", "p")}))
    )

    # 1. ACS_PENDING rejects switching card cleanly
    oid = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={"userName": "m", "password": "p", "orderNumber": "acs-lock-1", "amount": 5000, "returnUrl": "https://shop.local/ok"},
    ).json()["orderId"]
    step1 = client.post(
        "/pp/submit",
        data={"orderId": oid, "action": "pay", "pan": "4006800900962514", "expiration": "05/30", "cvc": "706"},
        follow_redirects=False,
    )
    assert step1.status_code == 303

    switch_res = client.post(
        "/pp/submit",
        data={"orderId": oid, "action": "pay", "pan": "2202205000012424", "expiration": "05/35", "cvc": "669"},
    )
    assert switch_res.status_code == 400
    assert "Resume 3-D Secure Verification" in switch_res.text

    # Confirm original 3DS still works
    done = client.post(
        "/pp/3ds/submit",
        data={"orderId": oid, "action": "confirm", "otp": "111111"},
        follow_redirects=False,
    )
    assert done.status_code == 303

    # 2. decline.do supports x-idempotencyKey
    oid2 = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={"userName": "m", "password": "p", "orderNumber": "dec-idem-2", "amount": 5000, "returnUrl": "https://shop.local/ok"},
    ).json()["orderId"]
    d1 = client.post(
        "/ecomm/gw/partner/api/v1/decline.do",
        json={"userName": "m", "password": "p", "orderId": oid2},
        headers={"x-idempotencyKey": "dec-k1"},
    ).json()
    d2 = client.post(
        "/ecomm/gw/partner/api/v1/decline.do",
        json={"userName": "m", "password": "p", "orderId": oid2},
        headers={"x-idempotencyKey": "dec-k1"},
    ).json()
    assert d1["errorCode"] == "0"
    assert d2 == d1


def test_form_null_validation_non_ascii_password_url_allowlist_and_control_auth():
    seen_targets: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_targets.append(str(request.url))
        return httpx.Response(200)

    settings = Settings(
        ephemeral=True,
        strict_null=True,
        merchants={"m": MerchantCredential("m", "p")},
        allowed_callback_hosts=("allowed.local",),
        control_api_token="ctrl-secret-123",
    )
    client = TestClient(create_app(settings, callback_transport=httpx.MockTransport(handler)))

    # 1. Non-ASCII password returns errorCode "5" gracefully (HTTP 200, not 500)
    non_ascii = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "пароль-не-ascii",
            "orderNumber": "u-1",
            "amount": 1000,
            "returnUrl": "https://shop.local/ok",
        },
    )
    assert non_ascii.status_code == 200
    assert non_ascii.json()["errorCode"] == "5"

    # 2. Form-urlencoded jsonParams/orderBundle with nested null rejected cleanly
    form_null = client.post(
        "/payment/rest/register.do",
        data={
            "userName": "m",
            "password": "p",
            "orderNumber": "form-null-1",
            "amount": "1000",
            "returnUrl": "https://shop.local/ok",
            "jsonParams": json.dumps({"note": None}),
        },
    )
    assert form_null.status_code == 200
    assert form_null.json()["errorCode"] == "5"

    # 3. Disallowed URL schemes & disallowed callback hosts rejected
    bad_scheme = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "bad-scheme-1",
            "amount": 1000,
            "returnUrl": "javascript:alert(1)",
        },
    ).json()
    assert bad_scheme["errorCode"] == "5"

    bad_host = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "bad-host-1",
            "amount": 1000,
            "returnUrl": "https://shop.local/ok",
            "dynamicCallbackUrl": "https://evil.internal/hook",
        },
    ).json()
    assert bad_host["errorCode"] == "5"

    # 4. Callback query token delivered cleanly over HTTP, redacted in /_mock/callbacks
    secret_cb = "https://user:pass@allowed.local/webhook?token=topsecret99"
    ok_reg = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "<script>alert(1)</script>",
            "amount": 5000,
            "returnUrl": "https://shop.local/ok",
            "description": "<img src=x onerror=alert(2)>",
            "dynamicCallbackUrl": secret_cb,
        },
    ).json()
    assert ok_reg["errorCode"] == "0"
    assert seen_targets == [secret_cb]

    # Control API auth check (/mock/health open, /mock/state requires token)
    assert client.get("/_mock/health").status_code == 200
    assert client.get("/_mock/state").status_code == 401
    auth_hdr = {"X-Mock-Control-Token": "ctrl-secret-123"}
    cbs = client.get("/_mock/callbacks", headers=auth_hdr)
    assert cbs.status_code == 200
    display_url = cbs.json()["deliveries"][0]["targetUrl"]
    assert "user:pass" not in display_url
    assert "topsecret99" not in display_url
    assert "token=***" in display_url

    # UI HTML escaping regression on /pp/pay
    pay_html = client.get(f"/pp/pay?orderId={ok_reg['orderId']}").text
    assert "<script>alert(1)</script>" not in pay_html
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in pay_html
    assert "<img src=x onerror=alert(2)>" not in pay_html
    assert "&lt;img src=x onerror=alert(2)&gt;" in pay_html

    # Disabled control API returns 403
    disabled_client = TestClient(
        create_app(Settings(ephemeral=True, control_api_enabled=False))
    )
    assert disabled_client.get("/_mock/health").status_code == 200
    assert disabled_client.get("/_mock/state").status_code == 403

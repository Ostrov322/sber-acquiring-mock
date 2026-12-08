import re

from fastapi.testclient import TestClient

from sber_mock.app import create_app
from sber_mock.config import MerchantCredential, Settings


def test_binding_lifecycle_payment_unbind_rebind_and_client_mismatch():
    now_ms = [1_750_000_000_000]
    client = TestClient(
        create_app(
            Settings(ephemeral=True, merchants={"m": MerchantCredential("m", "p")}),
            clock=lambda: now_ms[0],
        )
    )

    # 1. Register with clientId & pay to create binding
    reg1 = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "bind-init-1",
            "amount": 10000,
            "returnUrl": "https://shop.local/ok",
            "clientId": "user-42",
        },
    ).json()
    assert client.post(f"/_mock/orders/{reg1['orderId']}/pay", json={}).json()["orderStatus"] == 2

    bindings = client.post(
        "/ecomm/gw/partner/api/v1/getBindings.do",
        json={"userName": "m", "password": "p", "clientId": "user-42"},
    ).json()
    assert bindings["errorCode"] == "0"
    assert len(bindings["bindings"]) == 1
    b0 = bindings["bindings"][0]
    binding_id = b0["bindingId"]
    assert b0["bindingStatus"] == "1"
    assert re.fullmatch(r"\d{2}\.\d{2}\.\d{2}", b0["creationDate"])
    assert b0["paymentWay"] == "CARD"
    assert b0["merchantLogin"] == "m"
    assert b0["initialOrderId"] == reg1["orderId"]

    # 2. Pay second order with bindingId (missing ip rejected; valid ip + idempotency works)
    reg2 = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "bind-pay-2",
            "amount": 12000,
            "returnUrl": "https://shop.local/ok",
            "clientId": "user-42",
        },
    ).json()
    no_ip = client.post(
        "/ecomm/gw/partner/api/v1/paymentOrderBinding.do",
        json={
            "userName": "m",
            "password": "p",
            "mdOrder": reg2["orderId"],
            "bindingId": binding_id,
        },
    ).json()
    assert no_ip["errorCode"] == "4"

    pay2_headers = {"x-idempotencyKey": "bind-idem-2"}
    pay2_payload = {
        "userName": "m",
        "password": "p",
        "mdOrder": reg2["orderId"],
        "bindingId": binding_id,
        "ip": "127.0.0.1",
    }
    pay2 = client.post(
        "/ecomm/gw/partner/api/v1/paymentOrderBinding.do",
        json=pay2_payload,
        headers=pay2_headers,
    ).json()
    assert pay2["errorCode"] == "0"
    assert pay2["redirect"] == "https://shop.local/ok"

    pay2_retry = client.post(
        "/ecomm/gw/partner/api/v1/paymentOrderBinding.do",
        json=pay2_payload,
        headers=pay2_headers,
    ).json()
    assert pay2_retry == pay2

    # 3. Client mismatch must be rejected
    reg_other = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "bind-mismatch",
            "amount": 10000,
            "returnUrl": "https://shop.local/ok",
            "clientId": "user-999",
        },
    ).json()
    bad_pay = client.post(
        "/ecomm/gw/partner/api/v1/paymentOrderBinding.do",
        json={
            "userName": "m",
            "password": "p",
            "mdOrder": reg_other["orderId"],
            "bindingId": binding_id,
            "ip": "127.0.0.1",
        },
    ).json()
    assert bad_pay["errorCode"] == "1"

    # 4. Unbind deactivates binding and blocks payments until rebound
    assert (
        client.post(
            "/ecomm/gw/partner/api/v1/unbindCard.do",
            json={"userName": "m", "password": "p", "bindingId": binding_id},
        ).json()["errorCode"]
        == "0"
    )
    active_list = client.post(
        "/ecomm/gw/partner/api/v1/getBindings.do",
        json={"userName": "m", "password": "p", "clientId": "user-42"},
    ).json()
    assert active_list["bindings"] == []

    inactive_list = client.post(
        "/ecomm/gw/partner/api/v1/getBindings.do",
        json={"userName": "m", "password": "p", "clientId": "user-42", "showInactive": True},
    ).json()
    assert len(inactive_list["bindings"]) == 1
    assert inactive_list["bindings"][0]["bindingStatus"] == "0"

    reg3 = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "bind-inactive",
            "amount": 5000,
            "returnUrl": "https://shop.local/ok",
            "clientId": "user-42",
        },
    ).json()
    assert (
        client.post(
            "/ecomm/gw/partner/api/v1/paymentOrderBinding.do",
            json={
                "userName": "m",
                "password": "p",
                "mdOrder": reg3["orderId"],
                "bindingId": binding_id,
                "ip": "127.0.0.1",
            },
        ).json()["errorCode"]
        == "1"
    )

    # Re-activate via bindCard.do and succeed
    assert (
        client.post(
            "/ecomm/gw/partner/api/v1/bindCard.do",
            json={"userName": "m", "password": "p", "bindingId": binding_id},
        ).json()["errorCode"]
        == "0"
    )
    assert (
        client.post(
            "/ecomm/gw/partner/api/v1/paymentOrderBinding.do",
            json={
                "userName": "m",
                "password": "p",
                "mdOrder": reg3["orderId"],
                "bindingId": binding_id,
                "ip": "127.0.0.1",
            },
        ).json()["errorCode"]
        == "0"
    )

    # 5. Expiry filtering (showExpired=false hides expired bindings; showExpired=true reveals)
    now_ms[0] = 2_200_000_000_000  # Year 2039 > 203505
    hidden_expired = client.post(
        "/ecomm/gw/partner/api/v1/getBindings.do",
        json={"userName": "m", "password": "p", "clientId": "user-42"},
    ).json()
    assert hidden_expired["bindings"] == []

    shown_expired = client.post(
        "/ecomm/gw/partner/api/v1/getBindings.do",
        json={"userName": "m", "password": "p", "clientId": "user-42", "showExpired": True},
    ).json()
    assert len(shown_expired["bindings"]) == 1

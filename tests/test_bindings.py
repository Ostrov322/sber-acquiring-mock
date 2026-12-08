from fastapi.testclient import TestClient

from sber_mock.app import create_app
from sber_mock.config import MerchantCredential, Settings


def test_binding_lifecycle_payment_unbind_rebind_and_client_mismatch():
    client = TestClient(
        create_app(
            Settings(ephemeral=True, merchants={"m": MerchantCredential("m", "p")})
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
    binding_id = bindings["bindings"][0]["bindingId"]

    # 2. Pay second order with bindingId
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
    pay2 = client.post(
        "/ecomm/gw/partner/api/v1/paymentOrderBinding.do",
        json={
            "userName": "m",
            "password": "p",
            "mdOrder": reg2["orderId"],
            "bindingId": binding_id,
            "ip": "127.0.0.1",
        },
    ).json()
    assert pay2["errorCode"] == "0"
    assert pay2["redirect"] == "https://shop.local/ok"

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

from fastapi.testclient import TestClient

from sber_mock.app import create_app
from sber_mock.config import MerchantCredential, Settings


def _client(clock=None) -> TestClient:
    settings = Settings(
        ephemeral=True,
        merchants={"m": MerchantCredential("m", "p")},
    )
    return TestClient(create_app(settings, clock=clock))


def test_one_stage_payment_partial_refunds_and_over_refund_rejection():
    client = _client()
    reg = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "one-stage-1",
            "amount": 50000,
            "returnUrl": "https://shop.local/ok",
        },
    ).json()
    order_id = reg["orderId"]

    assert client.post(f"/_mock/orders/{order_id}/pay", json={}).json()["orderStatus"] == 2

    # Partial refund 20000
    ref1 = client.post(
        "/ecomm/gw/partner/api/v1/refund.do",
        json={"userName": "m", "password": "p", "orderId": order_id, "amount": 20000},
    ).json()
    assert ref1["errorCode"] == "0"

    # Second partial refund 30000
    ref2 = client.post(
        "/ecomm/gw/partner/api/v1/refund.do",
        json={"userName": "m", "password": "p", "orderId": order_id, "amount": 30000},
    ).json()
    assert ref2["errorCode"] == "0"

    # Exceeding deposited - refunded must fail
    over = client.post(
        "/ecomm/gw/partner/api/v1/refund.do",
        json={"userName": "m", "password": "p", "orderId": order_id, "amount": 1},
    ).json()
    assert over["errorCode"] == "5"

    st = client.post(
        "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
        json={"userName": "m", "password": "p", "orderId": order_id},
    ).json()
    assert st["orderStatus"] == 4
    assert st["paymentAmountInfo"] == {
        "paymentState": "REFUNDED",
        "approvedAmount": 50000,
        "depositedAmount": 50000,
        "refundedAmount": 50000,
    }


def test_two_stage_preauth_partial_deposit_and_full_reverse():
    client = _client()

    reg = client.post(
        "/ecomm/gw/partner/api/v1/registerPreAuth.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "two-stage-1",
            "amount": 40000,
            "returnUrl": "https://shop.local/ok",
        },
    ).json()
    order_id = reg["orderId"]

    assert client.post(f"/_mock/orders/{order_id}/pay", json={}).json()["orderStatus"] == 1

    # Partial deposit 30000
    dep = client.post(
        "/ecomm/gw/partner/api/v1/deposit.do",
        json={"userName": "m", "password": "p", "orderId": order_id, "amount": 30000},
    ).json()
    assert dep["errorCode"] == "0"

    # Second deposit must fail
    dep_again = client.post(
        "/ecomm/gw/partner/api/v1/deposit.do",
        json={"userName": "m", "password": "p", "orderId": order_id, "amount": 10000},
    ).json()
    assert dep_again["errorCode"] == "7"

    # Pre-auth then full reverse
    reg2 = client.post(
        "/ecomm/gw/partner/api/v1/registerPreAuth.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "two-stage-rev",
            "amount": 25000,
            "returnUrl": "https://shop.local/ok",
        },
    ).json()
    oid2 = reg2["orderId"]
    assert client.post(f"/_mock/orders/{oid2}/pay", json={}).json()["orderStatus"] == 1
    rev = client.post(
        "/ecomm/gw/partner/api/v1/reverse.do",
        json={"userName": "m", "password": "p", "orderId": oid2},
    ).json()
    assert rev["errorCode"] == "0"
    st2 = client.post(
        "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
        json={"userName": "m", "password": "p", "orderId": oid2},
    ).json()
    assert st2["orderStatus"] == 3
    assert st2["paymentAmountInfo"]["paymentState"] == "REVERSED"


def test_decline_unpaid_and_session_timeout_expiry():
    now_ms = [1_700_000_000_000]
    client = _client(clock=lambda: now_ms[0])

    # Explicit decline before payment
    reg = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "decline-me",
            "amount": 10000,
            "returnUrl": "https://shop.local/ok",
        },
    ).json()
    dec = client.post(
        "/ecomm/gw/partner/api/v1/decline.do",
        json={"userName": "m", "password": "p", "orderId": reg["orderId"]},
    ).json()
    assert dec["errorCode"] == "0"
    assert (
        client.post(
            "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
            json={"userName": "m", "password": "p", "orderId": reg["orderId"]},
        ).json()["orderStatus"]
        == 6
    )

    # Expiry after sessionTimeoutSecs
    reg_exp = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "expire-me",
            "amount": 10000,
            "returnUrl": "https://shop.local/ok",
            "sessionTimeoutSecs": 60,
        },
    ).json()
    now_ms[0] += 61_000
    st_exp = client.post(
        "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
        json={"userName": "m", "password": "p", "orderId": reg_exp["orderId"]},
    ).json()
    assert st_exp["orderStatus"] == 6
    assert st_exp["actionCode"] == -2007

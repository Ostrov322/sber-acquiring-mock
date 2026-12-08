from fastapi.testclient import TestClient

from sber_mock.app import create_app
from sber_mock.config import MerchantCredential, Settings


def _client() -> TestClient:
    return TestClient(
        create_app(
            Settings(ephemeral=True, merchants={"m": MerchantCredential("m", "p")})
        )
    )


def _register(client: TestClient, order_number: str, amount: int) -> str:
    res = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": order_number,
            "amount": amount,
            "returnUrl": "https://shop.local/return",
            "failUrl": "https://shop.local/fail",
        },
    ).json()
    return res["orderId"]


def test_frictionless_mir_card_approves_directly():
    client = _client()
    oid = _register(client, "card-ok-1", 15000)

    res = client.post(
        "/pp/submit",
        data={
            "orderId": oid,
            "action": "pay",
            "pan": "2202205000012424",
            "expiration": "05/35",
            "cvc": "669",
        },
        follow_redirects=False,
    )
    assert res.status_code == 303
    assert res.headers["location"].startswith("https://shop.local/return?orderId=")

    status = client.post(
        "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
        json={"userName": "m", "password": "p", "orderId": oid},
    ).json()
    assert status["orderStatus"] == 2
    assert status["cardAuthInfo"]["maskedPan"] == "220220******2424"
    assert status["cardAuthInfo"]["paymentSystem"] == "MIR"


def test_3ds_challenge_flow_and_fixed_100_rub_balance_limit():
    client = _client()
    # Amount <= 100 RUB (10000 kopecks) passes 3DS with code 111111
    oid_ok = _register(client, "card-3ds-ok", 10000)
    step1 = client.post(
        "/pp/submit",
        data={
            "orderId": oid_ok,
            "action": "pay",
            "pan": "2202205300068092",
            "expiration": "12/31",
            "cvc": "583",
        },
        follow_redirects=False,
    )
    assert step1.status_code == 303
    assert step1.headers["location"] == f"/pp/3ds?orderId={oid_ok}"

    mid_status = client.post(
        "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
        json={"userName": "m", "password": "p", "orderId": oid_ok},
    ).json()
    assert mid_status["orderStatus"] == 5

    step2 = client.post(
        "/pp/3ds/submit",
        data={"orderId": oid_ok, "action": "confirm", "otp": "111111"},
        follow_redirects=False,
    )
    assert step2.status_code == 303
    assert step2.headers["location"].startswith("https://shop.local/return?orderId=")
    assert (
        client.post(
            "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
            json={"userName": "m", "password": "p", "orderId": oid_ok},
        ).json()["orderStatus"]
        == 2
    )

    # Amount > 100 RUB on 2202205300068092 declines with 116 after 3DS
    oid_over = _register(client, "card-3ds-over", 10001)
    client.post(
        "/pp/submit",
        data={
            "orderId": oid_over,
            "action": "pay",
            "pan": "2202205300068092",
            "expiration": "12/31",
            "cvc": "583",
        },
        follow_redirects=False,
    )
    fail_step = client.post(
        "/pp/3ds/submit",
        data={"orderId": oid_over, "action": "confirm", "otp": "111111"},
        follow_redirects=False,
    )
    assert fail_step.headers["location"].startswith("https://shop.local/fail?orderId=")
    over_status = client.post(
        "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
        json={"userName": "m", "password": "p", "orderId": oid_over},
    ).json()
    assert over_status["orderStatus"] == 6
    assert over_status["actionCode"] == 116


def test_expired_card_101_and_invalid_luhn_rejection():
    client = _client()
    oid_exp = _register(client, "card-exp", 5000)
    res_exp = client.post(
        "/pp/submit",
        data={
            "orderId": oid_exp,
            "action": "pay",
            "pan": "2202202107593166",
            "expiration": "06/22",
            "cvc": "123",
        },
        follow_redirects=False,
    )
    assert res_exp.headers["location"].startswith("https://shop.local/fail?orderId=")
    st = client.post(
        "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
        json={"userName": "m", "password": "p", "orderId": oid_exp},
    ).json()
    assert st["orderStatus"] == 6
    assert st["actionCode"] == 101

    oid_bad = _register(client, "card-bad-luhn", 5000)
    res_bad = client.post(
        "/pp/submit",
        data={
            "orderId": oid_bad,
            "action": "pay",
            "pan": "4111111111111112",
            "expiration": "12/30",
            "cvc": "123",
        },
    )
    assert res_bad.status_code == 400
    assert "Invalid card number" in res_bad.text

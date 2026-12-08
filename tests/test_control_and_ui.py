from fastapi.testclient import TestClient
import httpx

from sber_mock.app import create_app
from sber_mock.config import MerchantCredential, Settings


def test_control_api_inspector_ui_and_callback_resend():
    delivered: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        delivered.append(request.read().decode("utf-8"))
        return httpx.Response(200)

    settings = Settings(
        ephemeral=True,
        merchants={"m": MerchantCredential("m", "p")},
        callback_url="https://merchant.local/hook",
        callback_retry_delay=0.0,
    )
    client = TestClient(create_app(settings, callback_transport=httpx.MockTransport(handler)))

    assert client.get("/_mock/health").json()["ok"] is True
    ui_res = client.get("/_ui/")
    assert ui_res.status_code == 200
    assert "sber-acquiring-mock" in ui_res.text

    reg = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "ctrl-1",
            "amount": 10000,
            "returnUrl": "https://shop.local/ok",
        },
    ).json()
    oid = reg["orderId"]

    pay_page = client.get(f"/pp/pay?orderId={oid}")
    assert pay_page.status_code == 200
    assert "Sandbox Checkout" in pay_page.text

    assert client.post(f"/_mock/orders/{oid}/pay", json={}).json()["orderStatus"] == 2
    state = client.get("/_mock/state").json()
    assert len(state["orders"]) == 1
    assert state["orders"][0]["paymentState"] == "DEPOSITED"

    cbs = client.get("/_mock/callbacks").json()
    assert len(cbs["deliveries"]) == 2
    delivery_id = cbs["deliveries"][0]["deliveryId"]
    resend = client.post(f"/_mock/callbacks/{delivery_id}/resend").json()
    assert resend["ok"] is True
    assert len(delivered) == 3

    assert client.post("/_mock/reset").json()["ok"] is True
    assert client.get("/_mock/state").json()["orders"] == []

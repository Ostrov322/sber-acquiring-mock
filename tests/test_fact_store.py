import logging

from fastapi.testclient import TestClient

from sber_mock.app import create_app
from sber_mock.config import MerchantCredential, Settings
from sber_mock.logging_setup import log_event, mask_sensitive


def test_fact_store_persists_and_rebuilds_state_across_restarts(tmp_path):
    settings = Settings(
        data_dir=tmp_path,
        ephemeral=False,
        merchants={"m": MerchantCredential("m", "p")},
    )
    client1 = TestClient(create_app(settings))
    reg = client1.post(
        "/ecomm/gw/partner/api/v1/registerPreAuth.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "persist-1",
            "amount": 30000,
            "returnUrl": "https://shop.local/ok",
            "clientId": "client-persist",
        },
    ).json()
    oid = reg["orderId"]
    client1.post(f"/_mock/orders/{oid}/pay", json={})
    client1.post(
        "/ecomm/gw/partner/api/v1/deposit.do",
        json={"userName": "m", "password": "p", "orderId": oid, "amount": 25000},
    )

    events_file = tmp_path / "events.jsonl"
    assert events_file.exists()
    assert len(events_file.read_text(encoding="utf-8").splitlines()) >= 3

    # Create a brand new app pointing at the same data_dir
    client2 = TestClient(create_app(settings))
    status = client2.post(
        "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
        json={"userName": "m", "password": "p", "orderId": oid},
    ).json()
    assert status["orderStatus"] == 2
    assert status["paymentAmountInfo"]["depositedAmount"] == 25000

    bindings = client2.post(
        "/ecomm/gw/partner/api/v1/getBindings.do",
        json={"userName": "m", "password": "p", "clientId": "client-persist"},
    ).json()
    assert len(bindings["bindings"]) == 1


def test_structured_logging_masks_passwords_cvc_and_raw_pans(caplog):
    scrubbed = mask_sensitive(
        {
            "userName": "m",
            "password": "top-secret-password",
            "cvc": "999",
            "pan": "2202205000012424",
            "nested": {"callback_secret": "hmac-secret-value"},
        }
    )
    assert scrubbed["password"] == "***"
    assert scrubbed["cvc"] == "***"
    assert scrubbed["pan"] == "220220******2424"
    assert scrubbed["nested"]["callback_secret"] == "***"

    logger = logging.getLogger("sber_mock.test_masking")
    with caplog.at_level(logging.INFO):
        log_event(
            logger,
            logging.INFO,
            "payment.attempt",
            password="never-log-this-password",
            pan="4006800900962514",
        )
    joined = "\n".join(str(r.__dict__) for r in caplog.records)
    assert "never-log-this-password" not in joined
    assert "4006800900962514" not in joined
    assert "400680******2514" in joined

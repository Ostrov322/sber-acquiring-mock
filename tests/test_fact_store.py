import asyncio
import builtins
import errno
import json
import logging
import multiprocessing
import os
from pathlib import Path
import threading
import time

from fastapi.testclient import TestClient
import httpx
import pytest

from sber_mock.app import create_app
from sber_mock.callbacks import CallbackDispatcher, OutboxWorker
from sber_mock.config import MerchantCredential, Settings
from sber_mock.engine import GatewayEngine
from sber_mock.facts import FactStore, hash_key
from sber_mock.logging_setup import log_event, mask_sensitive


# ----------------------------------------------------------------------
# Top-level multiprocessing workers (picklable under spawn & fork)
# ----------------------------------------------------------------------
def _mp_race_deposit_or_reverse(
    data_dir: str, order_id: str, action: str, barrier, queue
) -> None:
    settings = Settings(
        data_dir=Path(data_dir),
        ephemeral=False,
        merchants={"m": MerchantCredential("m", "p")},
    )
    store = FactStore(data_dir=Path(data_dir), ephemeral=False)
    engine = GatewayEngine(settings, store)
    barrier.wait(timeout=10)
    if action == "deposit":
        res = engine.deposit({"userName": "m", "password": "p", "orderId": order_id, "amount": 25000})
    else:
        res = engine.reverse({"userName": "m", "password": "p", "orderId": order_id})
    status = engine.get_order_status_extended(
        {"userName": "m", "password": "p", "orderId": order_id}
    ).response["orderStatus"]
    queue.put((action, res.response["errorCode"], status))


def _mp_race_reverse_or_refund(
    data_dir: str, order_id: str, action: str, barrier, queue
) -> None:
    settings = Settings(
        data_dir=Path(data_dir),
        ephemeral=False,
        merchants={"m": MerchantCredential("m", "p")},
    )
    store = FactStore(data_dir=Path(data_dir), ephemeral=False)
    engine = GatewayEngine(settings, store)
    barrier.wait(timeout=10)
    if action == "reverse":
        res = engine.reverse({"userName": "m", "password": "p", "orderId": order_id})
    else:
        res = engine.refund({"userName": "m", "password": "p", "orderId": order_id, "amount": 10000})
    st = engine.get_order_status_extended(
        {"userName": "m", "password": "p", "orderId": order_id}
    ).response
    queue.put((action, res.response["errorCode"], st["orderStatus"], st["paymentAmountInfo"]["refundedAmount"]))


def _mp_race_refund(
    data_dir: str,
    order_id: str,
    amount: int,
    idem_key: str | None,
    barrier,
    queue,
) -> None:
    settings = Settings(
        data_dir=Path(data_dir),
        ephemeral=False,
        merchants={"m": MerchantCredential("m", "p")},
    )
    store = FactStore(data_dir=Path(data_dir), ephemeral=False)
    engine = GatewayEngine(settings, store)
    barrier.wait(timeout=10)
    res = engine.refund(
        {"userName": "m", "password": "p", "orderId": order_id, "amount": amount},
        idempotency_key=idem_key,
    )
    queue.put(res.response["errorCode"])


def _mp_append_numbered(data_dir: str, order_id: str, worker_idx: int, barrier, queue) -> None:
    store = FactStore(data_dir=Path(data_dir), ephemeral=False)
    odir = store.order_dir(order_id)
    barrier.wait(timeout=10)
    n, _ = store.append_numbered_fact(odir, "event_status", order_id, {"worker": worker_idx})
    queue.put(n)


# ----------------------------------------------------------------------
# Layout, cross-instance visibility, and secret-free persistence
# ----------------------------------------------------------------------
def test_immutable_facts_cross_instance_visibility_and_no_secrets_on_disk(tmp_path):
    settings = Settings(
        data_dir=tmp_path,
        ephemeral=False,
        callback_secret="top-secret-hmac-never-on-disk",
        merchants={"m": MerchantCredential("m", "super-secret-merchant-pass")},
    )
    # Two separate instances pointing at the same data_dir simultaneously (zero shared RAM)
    client_a = TestClient(create_app(settings))
    client_b = TestClient(create_app(settings))

    reg = client_a.post(
        "/ecomm/gw/partner/api/v1/registerPreAuth.do",
        json={
            "userName": "m",
            "password": "super-secret-merchant-pass",
            "orderNumber": "persist-1",
            "amount": 10000,
            "returnUrl": "https://shop.local/ok",
            "clientId": "client-persist",
        },
    ).json()
    oid = reg["orderId"]

    # Immediately visible to client_b without restarting
    st0 = client_b.post(
        "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
        json={"userName": "m", "password": "super-secret-merchant-pass", "orderId": oid},
    ).json()
    assert st0["orderStatus"] == 0

    # Submit 3DS card via client_b, complete 3DS & capture via client_a
    step1 = client_b.post(
        "/pp/submit",
        data={
            "orderId": oid,
            "action": "pay",
            "pan": "2202205300068092",
            "expiration": "12/31",
            "cvc": "583",
        },
        follow_redirects=False,
    )
    assert step1.status_code == 303
    assert step1.headers["location"].startswith("/pp/3ds?orderId=")

    step2 = client_a.post(
        "/pp/3ds/submit",
        data={"orderId": oid, "action": "confirm", "otp": "111111"},
        follow_redirects=False,
    )
    assert step2.status_code == 303

    dep = client_b.post(
        "/ecomm/gw/partner/api/v1/deposit.do",
        json={
            "userName": "m",
            "password": "super-secret-merchant-pass",
            "orderId": oid,
            "amount": 9000,
        },
    ).json()
    assert dep["errorCode"] == "0"

    status = client_a.post(
        "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
        json={"userName": "m", "password": "super-secret-merchant-pass", "orderId": oid},
    ).json()
    assert status["orderStatus"] == 2
    assert status["paymentAmountInfo"]["depositedAmount"] == 9000

    bindings = client_b.post(
        "/ecomm/gw/partner/api/v1/getBindings.do",
        json={"userName": "m", "password": "super-secret-merchant-pass", "clientId": "client-persist"},
    ).json()
    assert len(bindings["bindings"]) == 1
    bid = bindings["bindings"][0]["bindingId"]

    odir = tmp_path / "sber" / "orders" / hash_key(oid)
    assert (odir / "order.json").exists()
    assert (odir / "acs.json").exists()
    assert (odir / "confirmed.json").exists()
    assert (odir / "txn-1.json").exists()
    assert (tmp_path / "sber" / "index" / "binding" / f"{hash_key(bid)}.json").exists()

    # Verify raw PAN, CVC, merchant password, and HMAC secret never touch disk
    for path in tmp_path.rglob("*"):
        if path.is_file():
            text = path.read_text(encoding="utf-8")
            assert "2202205300068092" not in text
            assert "super-secret-merchant-pass" not in text
            assert "top-secret-hmac-never-on-disk" not in text
            assert '"cvc"' not in text


# ----------------------------------------------------------------------
# Size budget (< 700 B for hot facts; meta.json isolates large bundles & URLs)
# ----------------------------------------------------------------------
def test_hot_fact_files_stay_under_700_bytes_even_with_long_urls_and_large_bundle(
    tmp_path, caplog
):
    def ok_handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200)

    long_return = "https://shop.local/return?" + ("p=" + "a" * 450)
    long_cb = "https://merchant.local/hook?" + ("token=" + "b" * 450)
    settings = Settings(
        data_dir=tmp_path,
        ephemeral=False,
        merchants={"m": MerchantCredential("m", "p")},
        callback_url=long_cb,
        callback_retry_delay=0.0,
    )
    client = TestClient(create_app(settings, callback_transport=httpx.MockTransport(ok_handler)))

    items = [{"positionId": i, "name": f"Line item description #{i}", "itemAmount": 200} for i in range(50)]
    reg = client.post(
        "/ecomm/gw/partner/api/v1/registerPreAuth.do",
        json={
            "userName": "m",
            "password": "p",
            "orderNumber": "budget-1",
            "amount": 10000,
            "returnUrl": long_return,
            "dynamicCallbackUrl": long_cb,
            "failUrl": long_return,
            "clientId": "client-budget",
            "description": "Large bundle test order with extended metadata",
            "email": "buyer@shop.local",
            "phone": "+79000000000",
            "ip": "127.0.0.1",
            "jsonParams": {"source": "ci", "trace": "x" * 300},
            "orderBundle": {"cartItems": {"items": items}},
        },
        headers={"x-idempotencyKey": "k" * 200},
    ).json()
    oid = reg["orderId"]

    client.post(
        "/pp/submit",
        data={"orderId": oid, "action": "pay", "pan": "2202205300068092", "expiration": "12/31", "cvc": "583"},
        follow_redirects=False,
    )
    client.post(
        "/pp/3ds/submit",
        data={"orderId": oid, "action": "confirm", "otp": "111111"},
        follow_redirects=False,
    )
    client.post(
        "/ecomm/gw/partner/api/v1/deposit.do",
        json={"userName": "m", "password": "p", "orderId": oid, "amount": 10000},
        headers={"x-idempotencyKey": "dep-" + "z" * 180},
    )
    client.post(
        "/ecomm/gw/partner/api/v1/refund.do",
        json={"userName": "m", "password": "p", "orderId": oid, "amount": 3000},
        headers={"x-idempotencyKey": "ref-" + "y" * 180},
    )

    odir = tmp_path / "sber" / "orders" / hash_key(oid)
    meta_file = odir / "meta.json"
    assert meta_file.exists()
    assert meta_file.stat().st_size > 1000

    for fpath in (tmp_path / "sber").rglob("*.json"):
        if fpath == meta_file:
            continue
        size = fpath.stat().st_size
        assert size < 700, f"Hot fact {fpath} exceeded 700 B budget: {size} bytes"

    for fpath in odir.iterdir():
        if not fpath.name.startswith("."):
            assert len(fpath.name) <= 40

    # Verify warning triggers cleanly at exactly 1000 encoded bytes
    store = client.app.state.store
    pad_len = 1000 - len(json.dumps({"data": ""}, separators=(",", ":")).encode("utf-8"))
    with caplog.at_level(logging.WARNING, logger="sber_mock.facts"):
        store.put_once(odir, "event_status-99", {"data": "a" * pad_len})
    assert any("hot_fact_oversize" in str(r.__dict__) for r in caplog.records)


# ----------------------------------------------------------------------
# Strict registry, capability check, case sensitivity, and stream logging
# ----------------------------------------------------------------------
def test_registry_rejects_unregistered_uppercase_and_long_names(tmp_path):
    store = FactStore(data_dir=tmp_path, ephemeral=False)
    odir = store.order_dir("oid-reg-test")

    with pytest.raises(ValueError):
        store.put_order_fact("oid-reg-test", "confirm", {"ok": True})
    with pytest.raises(ValueError):
        store.put_order_fact("oid-reg-test", "final", {"ok": True})
    with pytest.raises(ValueError):
        store.put_order_fact("oid-reg-test", "Order", {"ok": True})
    with pytest.raises(ValueError):
        store.put_once(odir, "refund-1", {"ok": True})
    with pytest.raises(ValueError):
        store.put_once(odir, "unregistered_name", {"ok": True})
    with pytest.raises(ValueError):
        store.put_once(odir, "outbox_unknown", {"ok": True})
    with pytest.raises(ValueError):
        store.put_index_once("unknown_idx", "k", {"ok": True})
    with pytest.raises(ValueError):
        store.append_stream("unknown_stream", "k", {"ok": True})
    with pytest.raises(ValueError):
        store.put_once(odir, "outbox_cb_refund_123456789012345678901234567", {"ok": True})

    store.append_stream("register", "oid-reg-test", {"order_id": "oid-reg-test"})
    assert len(store.list_stream("register")) == 1


def test_startup_capability_check_fails_without_atomic_no_replace(tmp_path, monkeypatch):
    if os.name == "nt":
        def fake_unsupported(_src, _dst):
            raise OSError(errno.EOPNOTSUPP, "unsupported")
        monkeypatch.setattr(os, "rename", fake_unsupported)
    else:
        def fake_unsupported(_src, _dst):
            raise OSError(errno.EOPNOTSUPP, "hardlinks disabled")
        monkeypatch.setattr(os, "link", fake_unsupported)

    with pytest.raises(RuntimeError, match="atomic create-once"):
        FactStore(data_dir=tmp_path, ephemeral=False)


def test_case_sensitive_key_hashing_isolates_orders(tmp_path):
    settings = Settings(
        data_dir=tmp_path,
        ephemeral=False,
        merchants={"m": MerchantCredential("m", "p")},
    )
    store = FactStore(data_dir=tmp_path, ephemeral=False)
    assert store.order_dir("Order-A") != store.order_dir("order-a")

    client = TestClient(create_app(settings))
    r1 = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={"userName": "m", "password": "p", "orderNumber": "Order-Case-A", "amount": 11100, "returnUrl": "https://shop.local/ok"},
    ).json()
    r2 = client.post(
        "/ecomm/gw/partner/api/v1/register.do",
        json={"userName": "m", "password": "p", "orderNumber": "order-case-a", "amount": 22200, "returnUrl": "https://shop.local/ok"},
    ).json()
    assert r1["errorCode"] == "0" and r2["errorCode"] == "0"
    assert r1["orderId"] != r2["orderId"]

    s1 = client.post(
        "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
        json={"userName": "m", "password": "p", "orderNumber": "Order-Case-A"},
    ).json()
    s2 = client.post(
        "/ecomm/gw/partner/api/v1/getOrderStatusExtended.do",
        json={"userName": "m", "password": "p", "orderNumber": "order-case-a"},
    ).json()
    assert s1["amount"] == 11100
    assert s2["amount"] == 22200


# ----------------------------------------------------------------------
# Multi-process race proof tests & crash-recovery idempotency
# ----------------------------------------------------------------------
def test_multiprocess_deposit_vs_reverse_race(tmp_path):
    settings = Settings(
        data_dir=tmp_path,
        ephemeral=False,
        merchants={"m": MerchantCredential("m", "p")},
    )
    store = FactStore(data_dir=tmp_path, ephemeral=False)
    engine = GatewayEngine(settings, store)
    oid = engine.register_order(
        {"userName": "m", "password": "p", "orderNumber": "race-1", "amount": 25000, "returnUrl": "https://shop.local/ok"},
        two_stage=True,
    ).response["orderId"]
    assert engine.force_pay(oid).response["orderStatus"] == 1

    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(6)
    queue = ctx.Queue()
    actions = ["deposit", "reverse", "deposit", "reverse", "deposit", "reverse"]
    procs = [
        ctx.Process(
            target=_mp_race_deposit_or_reverse,
            args=(str(tmp_path), oid, act, barrier, queue),
        )
        for act in actions
    ]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=15)
        assert p.exitcode == 0

    results = [queue.get(timeout=5) for _ in range(6)]
    winners = [r for r in results if r[1] == "0"]
    losers = [r for r in results if r[1] == "7"]
    assert len(winners) == 1
    assert len(losers) == 5

    expected_status = 2 if winners[0][0] == "deposit" else 3
    assert all(r[2] == expected_status for r in results)


def test_multiprocess_reverse_vs_refund_race_on_one_stage_payment(tmp_path):
    settings = Settings(
        data_dir=tmp_path,
        ephemeral=False,
        merchants={"m": MerchantCredential("m", "p")},
    )
    store = FactStore(data_dir=tmp_path, ephemeral=False)
    engine = GatewayEngine(settings, store)
    oid = engine.register_order(
        {"userName": "m", "password": "p", "orderNumber": "race-rev-ref", "amount": 20000, "returnUrl": "https://shop.local/ok"},
        two_stage=False,
    ).response["orderId"]
    assert engine.force_pay(oid).response["orderStatus"] == 2

    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(6)
    queue = ctx.Queue()
    actions = ["reverse", "refund", "reverse", "refund", "reverse", "refund"]
    procs = [
        ctx.Process(
            target=_mp_race_reverse_or_refund,
            args=(str(tmp_path), oid, act, barrier, queue),
        )
        for act in actions
    ]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=15)
        assert p.exitcode == 0

    results = [queue.get(timeout=5) for _ in range(6)]
    txns = store.list_numbered(store.order_dir(oid), "txn")
    assert txns[0][1]["op"] in ("reverse", "refund")
    if txns[0][1]["op"] == "reverse":
        assert all(r[1] == "0" for r in results if r[0] == "reverse") or len([r for r in results if r[1] == "0"]) == 1
        assert [r for r in results if r[0] == "reverse" and r[1] == "0"]
        assert all(r[1] == "7" for r in results if r[0] == "refund")
        assert all(r[2] == 3 and r[3] == 0 for r in results)
    else:
        assert all(r[1] == "7" for r in results if r[0] == "reverse")
        assert all(r[2] == 4 for r in results)


def test_multiprocess_same_idempotency_key_commits_single_refund(tmp_path):
    settings = Settings(
        data_dir=tmp_path,
        ephemeral=False,
        merchants={"m": MerchantCredential("m", "p")},
    )
    store = FactStore(data_dir=tmp_path, ephemeral=False)
    engine = GatewayEngine(settings, store)
    oid = engine.register_order(
        {"userName": "m", "password": "p", "orderNumber": "race-idem-ref", "amount": 50000, "returnUrl": "https://shop.local/ok"},
        two_stage=False,
    ).response["orderId"]
    assert engine.force_pay(oid).response["orderStatus"] == 2

    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(6)
    queue = ctx.Queue()
    procs = [
        ctx.Process(
            target=_mp_race_refund,
            args=(str(tmp_path), oid, 3000, "same-refund-key", barrier, queue),
        )
        for _ in range(6)
    ]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=15)
        assert p.exitcode == 0

    codes = [queue.get(timeout=5) for _ in range(6)]
    assert codes == ["0"] * 6
    txns = store.list_numbered(store.order_dir(oid), "txn")
    assert len(txns) == 1
    assert txns[0][1]["amount_minor"] == 3000

    # Also verify crash-recovery replay if index/idempotency was lost before write
    for idx_file in (tmp_path / "sber" / "index" / "idempotency").glob("*.json"):
        idx_file.unlink()
    replay = engine.refund(
        {"userName": "m", "password": "p", "orderId": oid, "amount": 3000},
        idempotency_key="same-refund-key",
    ).response
    assert replay["errorCode"] == "0"
    assert len(store.list_numbered(store.order_dir(oid), "txn")) == 1


def test_multiprocess_concurrent_partial_refunds_never_over_refund(tmp_path):
    settings = Settings(
        data_dir=tmp_path,
        ephemeral=False,
        merchants={"m": MerchantCredential("m", "p")},
    )
    store = FactStore(data_dir=tmp_path, ephemeral=False)
    engine = GatewayEngine(settings, store)
    oid = engine.register_order(
        {"userName": "m", "password": "p", "orderNumber": "race-ref", "amount": 50000, "returnUrl": "https://shop.local/ok"},
        two_stage=False,
    ).response["orderId"]
    assert engine.force_pay(oid).response["orderStatus"] == 2

    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(6)
    queue = ctx.Queue()
    procs = [
        ctx.Process(
            target=_mp_race_refund,
            args=(str(tmp_path), oid, 20000, None, barrier, queue),
        )
        for _ in range(6)
    ]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=15)
        assert p.exitcode == 0

    codes = [queue.get(timeout=5) for _ in range(6)]
    assert codes.count("0") == 2
    assert codes.count("5") == 4

    txns = store.list_numbered(store.order_dir(oid), "txn")
    assert [(n, tf["op"]) for n, tf in txns] == [(1, "refund"), (2, "refund")]
    status = engine.get_order_status_extended({"userName": "m", "password": "p", "orderId": oid}).response
    assert status["paymentAmountInfo"]["refundedAmount"] == 40000


def test_multiprocess_numbered_events_exact_sequence(tmp_path):
    store = FactStore(data_dir=tmp_path, ephemeral=False)
    oid = "numbered-seq-order"
    store.put_order_fact(
        oid,
        "order",
        {
            "order_number": "seq-1",
            "merchant": "m",
            "terminal_id": "20000001",
            "amount_minor": 1000,
            "currency": "643",
            "return_url": "https://shop.local/ok",
            "two_stage": False,
            "created_at_ms": 1,
            "expires_at_ms": 999999999,
        },
    )

    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(8)
    queue = ctx.Queue()
    procs = [
        ctx.Process(target=_mp_append_numbered, args=(str(tmp_path), oid, i, barrier, queue))
        for i in range(8)
    ]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=15)
        assert p.exitcode == 0

    nums = sorted(queue.get(timeout=5) for _ in range(8))
    assert nums == list(range(1, 9))
    assert [n for n, _ in store.list_numbered(store.order_dir(oid), "event_status")] == list(range(1, 9))


# ----------------------------------------------------------------------
# Crash recovery (.tmp), coupled index TTL, outbox recovery, cursor, PermissionError
# ----------------------------------------------------------------------
def test_crashed_tmp_files_ignored_and_ttl_preserves_live_order_indexes(tmp_path):
    settings = Settings(
        data_dir=tmp_path,
        ephemeral=False,
        merchants={"m": MerchantCredential("m", "p")},
    )
    store = FactStore(data_dir=tmp_path, ephemeral=False)
    engine = GatewayEngine(settings, store)
    oid = engine.register_order(
        {"userName": "m", "password": "p", "orderNumber": "tmp-clean-1", "amount": 10000, "returnUrl": "https://shop.local/ok", "clientId": "c1"},
        two_stage=False,
    ).response["orderId"]
    oid_live = engine.register_order(
        {"userName": "m", "password": "p", "orderNumber": "live-ord-2", "amount": 15000, "returnUrl": "https://shop.local/ok"},
        two_stage=False,
        idempotency_key="live-idem-2",
    ).response["orderId"]

    odir = store.order_dir(oid)
    orphan_tmp = odir / ".confirmed.99999.deadbeef1234.tmp"
    orphan_tmp.write_text("{corrupt partial write", encoding="utf-8")
    old_ts = time.time() - 1000
    os.utime(orphan_tmp, (old_ts, old_ts))

    assert engine.force_pay(oid).response["orderStatus"] == 2
    assert orphan_tmp.exists()

    removed = store.cleanup_ttl(ttl_orders_secs=86400, ttl_bindings_secs=2592000, ttl_tmp_secs=300, force=True)
    assert removed >= 1
    assert not orphan_tmp.exists()
    assert (odir / "confirmed.json").exists()

    # Live order whose indexes are older than TTL (backdated) must NOT lose its indexes
    live_dir = store.order_dir(oid_live)
    for idx_dir in (tmp_path / "sber" / "index" / "order_number", tmp_path / "sber" / "index" / "idempotency"):
        for f in idx_dir.glob("*.json"):
            os.utime(f, (old_ts, old_ts))
    os.utime(live_dir / "order.json", (old_ts, old_ts))
    engine.force_pay(oid_live)  # freshly writes confirmed.json -> directory stays alive!

    # Expire oid completely
    for item in [odir] + list(odir.iterdir()):
        os.utime(item, (old_ts, old_ts))

    store.cleanup_ttl(ttl_orders_secs=600, ttl_bindings_secs=2592000, ttl_tmp_secs=300, force=True)
    assert not odir.exists()
    assert live_dir.exists()
    # Lookup by orderNumber and idempotency for live order must STILL work!
    live_status = engine.get_order_status_extended({"userName": "m", "password": "p", "orderNumber": "live-ord-2"}).response
    assert live_status["errorCode"] == "0"
    assert live_status["orderStatus"] == 2
    # Long-lived binding from expired order still preserved under 30d TTL
    assert len(engine.list_bindings()) == 1


def test_concurrent_reads_never_see_corrupt_or_regressing_state(tmp_path):
    settings = Settings(
        data_dir=tmp_path,
        ephemeral=False,
        merchants={"m": MerchantCredential("m", "p")},
    )
    store = FactStore(data_dir=tmp_path, ephemeral=False)
    engine = GatewayEngine(settings, store)
    oid = engine.register_order(
        {"userName": "m", "password": "p", "orderNumber": "conc-read-1", "amount": 50000, "returnUrl": "https://shop.local/ok"},
        two_stage=True,
    ).response["orderId"]

    rank = {0: 0, 5: 1, 1: 2, 2: 3, 4: 4}
    stop_event = threading.Event()
    errors: list[BaseException] = []
    seen_ranks: list[int] = []
    seen_refunds: list[int] = []

    def reader_loop() -> None:
        try:
            while not stop_event.is_set():
                res = engine.get_order_status_extended({"userName": "m", "password": "p", "orderId": oid}).response
                if res.get("errorCode") != "0":
                    raise AssertionError(f"Unexpected status error: {res}")
                seen_ranks.append(rank[res["orderStatus"]])
                seen_refunds.append(res["paymentAmountInfo"]["refundedAmount"])
        except BaseException as exc:
            errors.append(exc)

    reader = threading.Thread(target=reader_loop)
    reader.start()
    try:
        engine.submit_card_payment(oid, pan="4006800900962514", expiration="05/30", cvc="706")
        engine.complete_3ds(oid, "111111")
        engine.deposit({"userName": "m", "password": "p", "orderId": oid, "amount": 50000})
        for _ in range(5):
            engine.refund({"userName": "m", "password": "p", "orderId": oid, "amount": 5000})
    finally:
        stop_event.set()
        reader.join(timeout=5)

    assert not errors
    assert seen_ranks == sorted(seen_ranks)
    assert seen_refunds == sorted(seen_refunds)


def test_outbox_crash_recovery_reconstruct_cursor_and_shared_in_flight(tmp_path):
    now_ms = [1_000_000]
    sent: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200)

    settings = Settings(
        data_dir=tmp_path,
        ephemeral=False,
        merchants={"m": MerchantCredential("m", "p")},
        callback_url="https://merchant.local/hook",
        callback_retries=3,
        callback_retry_delay=0.0,
        outbox_attempt_timeout_secs=5.0,
    )
    store = FactStore(data_dir=tmp_path, ephemeral=False)
    engine = GatewayEngine(settings, store, clock=lambda: now_ms[0])
    dispatcher = CallbackDispatcher(retries=3, retry_delay=0.0, transport=httpx.MockTransport(handler))
    worker = OutboxWorker(
        store, settings, dispatcher, clock=lambda: now_ms[0], attempt_timeout_ms=5000
    )

    # 1. Simulate crash AFTER writing order + confirmed + txn-1 WITHOUT calling outbox writer at all
    oid1 = engine.register_order(
        {"userName": "m", "password": "p", "orderNumber": "reconcile-1", "amount": 10000, "returnUrl": "https://shop.local/ok"},
        two_stage=False,
    ).response["orderId"]
    engine.force_pay(oid1)
    odir1 = store.order_dir(oid1)
    # Delete all outbox_*.json files & ptrs to simulate crash strictly between fact write & outbox creation
    for f in list(odir1.glob("outbox_*")) + list((tmp_path / "sber" / "_outbox").glob("*.ptr")):
        f.unlink()

    executed = asyncio.run(worker.sweep(force=True, reconcile_limit=None))
    assert executed == 2  # cb_created and cb_deposited reconstructed & delivered
    ops = sorted(item["operation"] for item in sent)
    assert ops == ["created", "deposited"]
    assert asyncio.run(worker.sweep(force=True)) == 0
    assert len(sent) == 2

    # 2. Fast-path deliver_intent skips if sweep already claimed try-1 within timeout
    oid2 = engine.register_order(
        {"userName": "m", "password": "p", "orderNumber": "inflight-2", "amount": 5000, "returnUrl": "https://shop.local/ok"},
        two_stage=False,
    ).response["orderId"]
    store.claim_outbox_try(oid2, "cb_created", 1, now_ms[0])
    asyncio.run(worker.deliver_intent(oid2, "cb_created"))
    # Must NOT have claimed try-2 or sent while try-1 is in-flight
    state2 = store.read_outbox_state(store.order_dir(oid2), "cb_created")
    assert state2 and [n for n, _ in state2["tries"]] == [1]
    assert len(sent) == 2

    # Advance past timeout -> sweep reclaims try-2 & delivers
    now_ms[0] += 6000
    assert asyncio.run(worker.sweep(force=True)) == 1
    assert len(sent) == 3

    # 3. Rotating reconciliation cursor covers orders beyond batch size 50
    for i in range(60):
        o = engine.register_order(
            {"userName": "m", "password": "p", "orderNumber": f"cursor-{i}", "amount": 1000, "returnUrl": "https://shop.local/ok"},
            two_stage=False,
        ).response["orderId"]
        # Mark all already done except the 58th in sorted hash order? Keep pointer removed only on all & verify batches
        store.remove_outbox_ptr(hash_key(o), "cb_created")

    before = len(sent)
    asyncio.run(worker.sweep(force=True, reconcile_limit=30))
    after_first = len(sent) - before
    asyncio.run(worker.sweep(force=True, reconcile_limit=30))
    after_second = len(sent) - before
    asyncio.run(worker.sweep(force=True, reconcile_limit=30))
    after_third = len(sent) - before
    assert after_first <= 30
    assert after_second >= after_first
    assert after_third == 60

    # 4. at_most_once after try-1 claim writes stop.json and never sends a second request
    oid_once = "order-at-most-once"
    store.create_outbox_intent(
        oid_once,
        "cb_declined",
        {
            "delivery_id": "del-once",
            "order_number": "ord-once",
            "merchant": "m",
            "operation": "declined",
            "status": 0,
            "url": "https://merchant.local/hook",
            "fmt": "json",
            "mode": "at_most_once",
            "max_tries": 1,
            "retry_delay_ms": 0,
        },
        due_at_ms=now_ms[0],
    )
    store.claim_outbox_try(oid_once, "cb_declined", 1, now_ms[0])
    now_ms[0] += 6000
    count_before = len(sent)
    assert asyncio.run(worker.sweep(force=True)) == 0
    assert len(sent) == count_before
    st_once = store.read_outbox_state(store.order_dir(oid_once), "cb_declined")
    assert st_once and st_once["stop"] and st_once["stop"]["reason"] == "at_most_once_claimed"


def test_permission_error_retries_including_tmp_and_ptr_and_not_exists(tmp_path, monkeypatch):
    store = FactStore(data_dir=tmp_path, ephemeral=False)
    monkeypatch.setattr(time, "sleep", lambda _: None)

    # 1. PermissionError on link/rename retries twice then succeeds
    publish_attr = "rename" if os.name == "nt" else "link"
    real_publish = getattr(os, publish_attr)
    publish_calls = {"count": 0}

    def flaky_publish(src, dst):
        publish_calls["count"] += 1
        if publish_calls["count"] <= 2:
            raise PermissionError("transient AV lock")
        return real_publish(src, dst)

    monkeypatch.setattr(os, publish_attr, flaky_publish)
    odir = store.order_dir("perm-order")
    created, saved = store.put_numbered_fact_at(
        odir, "txn", 1, "perm-order", {"op": "deposit", "amount_minor": 100, "ts_ms": 1}
    )
    assert created is True
    assert saved["op"] == "deposit"
    assert publish_calls["count"] == 3

    # 2. PermissionError on temp-file open retries with fresh filename cleanly
    monkeypatch.setattr(os, publish_attr, real_publish)
    real_os_open = os.open
    tmp_open_calls = {"count": 0}

    def flaky_os_open(path, flags, mode=0o777, *args, **kwargs):
        if str(path).endswith(".tmp"):
            tmp_open_calls["count"] += 1
            if tmp_open_calls["count"] <= 2:
                raise PermissionError("sharing violation on tmp")
        return real_os_open(path, flags, mode, *args, **kwargs)

    monkeypatch.setattr(os, "open", flaky_os_open)
    created_tmp, _ = store.put_numbered_fact_at(
        odir, "txn", 2, "perm-order", {"op": "refund", "amount_minor": 50, "ts_ms": 2}
    )
    assert created_tmp is True
    assert tmp_open_calls["count"] == 3

    # 3. FileExistsError must NEVER retry
    monkeypatch.setattr(os, "open", real_os_open)
    exists_calls = {"count": 0}

    def counting_publish(src, dst):
        exists_calls["count"] += 1
        return real_publish(src, dst)

    monkeypatch.setattr(os, publish_attr, counting_publish)
    created2, _ = store.put_numbered_fact_at(
        odir, "txn", 1, "perm-order", {"op": "reverse", "amount_minor": 100, "ts_ms": 3}
    )
    assert created2 is False
    assert exists_calls["count"] == 1

    # 4. PermissionError on .ptr read retries instead of aborting sweep; FileNotFoundError never retries
    monkeypatch.setattr(os, publish_attr, real_publish)
    store.ensure_outbox_ptr("perm-order", odir.name, "cb_deposited", 100)
    real_open = builtins.open
    ptr_calls = {"count": 0}

    def flaky_ptr_open(file, mode="r", *args, **kwargs):
        if str(file).endswith(".ptr") and "r" in mode:
            ptr_calls["count"] += 1
            if ptr_calls["count"] <= 2:
                raise PermissionError("indexer holding ptr")
        return real_open(file, mode, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", flaky_ptr_open)
    ptrs = store.list_outbox_ptrs()
    assert len(ptrs) == 1
    assert ptr_calls["count"] == 3

    missing_calls = {"count": 0}

    def counting_missing_open(file, mode="r", *args, **kwargs):
        if str(file).endswith("confirmed.json") and "r" in mode:
            missing_calls["count"] += 1
        return real_open(file, mode, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", counting_missing_open)
    assert store.get_order_fact("perm-order", "confirmed") is None
    assert missing_calls["count"] == 1


def test_structured_logging_masks_passwords_cvc_urls_and_raw_pans(caplog):
    scrubbed = mask_sensitive(
        {
            "userName": "m",
            "password": "top-secret-password",
            "cvc": "999",
            "pan": "2202205000012424",
            "target_url": "https://user:pass@hook.local:8443/cb?token=supersecret&v=1",
            "nested": {"callback_secret": "hmac-secret-value"},
        }
    )
    assert scrubbed["password"] == "***"
    assert scrubbed["cvc"] == "***"
    assert scrubbed["pan"] == "220220******2424"
    assert scrubbed["nested"]["callback_secret"] == "***"
    assert "user:pass" not in scrubbed["target_url"]
    assert "supersecret" not in scrubbed["target_url"]
    assert "token=***" in scrubbed["target_url"]

    test_logger = logging.getLogger("sber_mock.test_masking")
    with caplog.at_level(logging.INFO):
        log_event(
            test_logger,
            logging.INFO,
            "payment.attempt",
            password="never-log-this-password",
            pan="4006800900962514",
            dynamicCallbackUrl="https://merchant.local/hook?secret=abc",
        )
    joined = "\n".join(str(r.__dict__) for r in caplog.records)
    assert "never-log-this-password" not in joined
    assert "4006800900962514" not in joined
    assert "secret=abc" not in joined
    assert "400680******2514" in joined

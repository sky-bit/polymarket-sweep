import sys
import pathlib
import pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from pathlib import Path
from executor.client import Executor, FakeClobClient
from executor.order_tracker import OrderTracker
from executor.config import ExecutorConfig


def _cfg(tmp_path):
    return ExecutorConfig(host="http://127.0.0.1:18080", chain_id=137, api_key="k", api_secret="s",
                          api_passphrase="p", signer_key="0x" + "1" * 64, funder="0xfunder",
                          signature_type="0", allow_real=False, db_path=tmp_path / "t.db",
                          sidecar_host="127.0.0.1", sidecar_port=8899)


@pytest.fixture()
def tracker(tmp_path):
    return OrderTracker(tmp_path / "t.db")


# ---- Executor.get_open_orders / get_order ----

def test_executor_get_open_orders_filters_by_asset():
    fake = FakeClobClient()
    fake.open_orders = [
        {"id": "ex1", "asset_id": "t1", "status": "live", "price": "0.99",
         "original_size": "100", "size_matched": "0"},
        {"id": "ex2", "asset_id": "t2", "status": "live", "price": "0.99",
         "original_size": "50", "size_matched": "0"},
    ]
    ex = Executor(_cfg(Path(".")), client=fake)
    rows = ex.get_open_orders(asset_id="t1")
    assert [r["id"] for r in rows] == ["ex1"]


def test_executor_get_order():
    fake = FakeClobClient()
    fake.orders = {"ex1": {"id": "ex1", "asset_id": "t1", "status": "matched", "size_matched": "100"}}
    ex = Executor(_cfg(Path(".")), client=fake)
    assert ex.get_order("ex1")["status"] == "matched"


def test_executor_get_order_missing_raises():
    fake = FakeClobClient()
    ex = Executor(_cfg(Path(".")), client=fake)
    with pytest.raises(Exception):
        ex.get_order("nope")


# ---- OrderTracker.needs_reconcile / update(force) ----

def test_needs_reconcile_covers_active_and_ambiguous_failed(tracker):
    a = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1)        # SUBMITTED
    tracker.update(a.order_id, status="OPEN")
    b = tracker.submit("c2", "t2", 100.0, 0.99, "FOK", 2)        # SUBMITTED
    c = tracker.submit("c3", "t3", 100.0, 0.99, "FOK", 3)
    tracker.update(c.order_id, status="FAILED")                  # FAILED 空 id → 歧义
    d = tracker.submit("c4", "t4", 100.0, 0.99, "FOK", 4)
    tracker.update(d.order_id, status="FILLED", exchange_order_id="ex4",
                   filled_size=100.0, avg_price=0.99)            # FILLED 有 id → 不需
    e = tracker.submit("c5", "t5", 100.0, 0.99, "FOK", 5)
    tracker.update(e.order_id, status="FAILED", exchange_order_id="ex5")  # FAILED 有 id → 不需
    ids = {r.order_id for r in tracker.needs_reconcile()}
    assert {a.order_id, b.order_id, c.order_id} <= ids
    assert d.order_id not in ids
    assert e.order_id not in ids


def test_update_force_bypasses_transition(tracker):
    a = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1)
    tracker.update(a.order_id, status="FAILED")
    with pytest.raises(ValueError):
        tracker.update(a.order_id, status="REFUNDED")  # FAILED 是终态,非法迁移
    rec = tracker.update(a.order_id, status="REFUNDED", force=True)  # 对账强写
    assert rec.status == "REFUNDED"


def test_update_force_adopts_filled(tracker):
    a = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1)
    tracker.update(a.order_id, status="FAILED")
    rec = tracker.update(a.order_id, status="FILLED", exchange_order_id="ex1",
                         filled_size=100.0, avg_price=0.99, force=True)
    assert rec.status == "FILLED" and rec.exchange_order_id == "ex1"

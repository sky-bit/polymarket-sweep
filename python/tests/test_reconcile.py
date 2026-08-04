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
                          sidecar_host="127.0.0.1", sidecar_port=8899,
                          max_order_usdc=1000.0)  # app 走 /order 的测试需要大名义额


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

def test_needs_reconcile_covers_active_and_all_failed(tracker):
    a = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1)        # SUBMITTED
    tracker.update(a.order_id, status="OPEN")
    b = tracker.submit("c2", "t2", 100.0, 0.99, "FOK", 2)        # SUBMITTED
    c = tracker.submit("c3", "t3", 100.0, 0.99, "FOK", 3)
    tracker.update(c.order_id, status="FAILED")                  # FAILED 空 id → 歧义
    d = tracker.submit("c4", "t4", 100.0, 0.99, "FOK", 4)
    tracker.update(d.order_id, status="FILLED", exchange_order_id="ex4",
                   filled_size=100.0, avg_price=0.99)            # FILLED → 不需对账
    e = tracker.submit("c5", "t5", 100.0, 0.99, "FOK", 5)
    tracker.update(e.order_id, status="FAILED", exchange_order_id="ex5")  # FAILED 带单号 → 也须对账(可能实际成交)
    ids = {r.order_id for r in tracker.needs_reconcile()}
    assert {a.order_id, b.order_id, c.order_id, e.order_id} <= ids
    assert d.order_id not in ids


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


# ---- ReconciliationService ----

from executor.reconcile import ReconciliationService


def _svc(tmp_path, **fake_kw):
    cfg = _cfg(tmp_path)
    fake = FakeClobClient(**fake_kw)
    # 注入 positions_fetcher:get_positions 走 data-api(网络),测试必须确定性返回空。
    ex = Executor(cfg, client=fake, positions_fetcher=lambda: {"data": []})
    tr = OrderTracker(cfg.db_path)
    return ReconciliationService(ex, tr), ex, fake, tr


def test_startup_adopts_filled_by_exchange_id(tmp_path):
    svc, ex, fake, tr = _svc(tmp_path)
    a = tr.submit("c1", "t1", 100.0, 0.99, "FOK", 1)
    tr.update(a.order_id, exchange_order_id="ex1")  # 保持 SUBMITTED,只补真实单号
    fake.orders = {"ex1": {"id": "ex1", "asset_id": "t1", "status": "matched",
                           "size_matched": "100", "price": "0.99"}}
    rep = svc.reconcile_startup()
    assert rep["adopted"] == 1
    rec = tr.get(a.order_id)
    assert rec.status == "FILLED" and rec.filled_size == 100.0


def test_startup_unqueryable_exchange_id_reports_unresolved(tmp_path):
    # 有真实单号但 get_order 查不到:无法区分"幽灵单"与"查询失败"→ 保守 unresolved,
    # 保留原状态(fail-closed,交给上层停开仓),绝不误标 REFUNDED 释放条件。
    svc, ex, fake, tr = _svc(tmp_path)
    a = tr.submit("c1", "t1", 100.0, 0.99, "FOK", 1)
    tr.update(a.order_id, status="OPEN", exchange_order_id="ghost")
    fake.orders = {}
    rep = svc.reconcile_startup()
    assert rep["unresolved"] == 1
    assert tr.get(a.order_id).status == "OPEN"


def test_startup_adopts_by_token_when_no_exchange_id(tmp_path):
    svc, ex, fake, tr = _svc(tmp_path)
    a = tr.submit("c1", "t1", 100.0, 0.99, "FOK", 1)
    tr.update(a.order_id, status="FAILED")  # 空 id → 歧义
    fake.open_orders = [{"id": "ex1", "asset_id": "t1", "status": "matched",
                         "price": "0.99", "original_size": "100", "size_matched": "100"}]
    rep = svc.reconcile_startup()
    assert rep["adopted"] == 1
    rec = tr.get(a.order_id)
    assert rec.status == "FILLED" and rec.exchange_order_id == "ex1"


def test_startup_ambiguous_no_order_refunds(tmp_path):
    svc, ex, fake, tr = _svc(tmp_path)
    a = tr.submit("c1", "t1", 100.0, 0.99, "FOK", 1)
    tr.update(a.order_id, status="FAILED")  # 空 id,CLOB 也没有该 token 订单
    rep = svc.reconcile_startup()
    assert rep["resolved_refunded"] == 1
    assert tr.get(a.order_id).status == "REFUNDED"


def test_startup_error_reports_unresolved(tmp_path):
    svc, ex, fake, tr = _svc(tmp_path)
    a = tr.submit("c1", "t1", 100.0, 0.99, "FOK", 1)
    tr.update(a.order_id, status="OPEN", exchange_order_id="ex1")
    fake.orders = {}  # get_order 会抛(找不到)
    fake.open_orders = []  # 但这条有 exchange_order_id,不走 token 查
    # get_order 抛 → 计入 unresolved
    # 注意:FakeClobClient.get_order 对 ex1 抛 RuntimeError → reconcile 捕获 → errors
    rep = svc.reconcile_startup()
    assert rep["unresolved"] == 1
    assert tr.get(a.order_id).status == "OPEN"  # 未改动(未知状态保留)


def test_remote_orders_reported(tmp_path):
    svc, ex, fake, tr = _svc(tmp_path)
    fake.open_orders = [
        {"id": "remote1", "asset_id": "t9", "status": "live", "price": "0.5",
         "original_size": "10", "size_matched": "0"},
    ]
    remote = svc.reconcile_remote()
    assert [o["id"] for o in remote] == ["remote1"]


def test_refunded_condition_retradeable(tmp_path):
    # 对账把歧义行标 REFUNDED 后,同 condition 可再次下单(app 幂等预检排除 REFUNDED)
    from executor.app import create_app
    from fastapi.testclient import TestClient
    cfg = _cfg(tmp_path)
    fake = FakeClobClient(book=[("0.99", 500.0)], fill_policy="full")
    ex = Executor(cfg, client=fake)
    tr = OrderTracker(cfg.db_path)
    svc = ReconciliationService(ex, tr)
    app = create_app(cfg, tr, ex, None, reconciliation=svc)
    c = TestClient(app)
    a = tr.submit("c1", "t1", 100.0, 0.99, "FOK", 1)
    tr.update(a.order_id, status="REFUNDED", force=True)
    r = c.post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                               "price": 0.99, "tif": "FOK", "entry_ts": 2})
    assert r.status_code == 201  # REFUNDED 不拦,允许重试


def test_app_reconcile_endpoint(tmp_path):
    from executor.app import create_app
    from fastapi.testclient import TestClient
    cfg = _cfg(tmp_path)
    fake = FakeClobClient()
    ex = Executor(cfg, client=fake, positions_fetcher=lambda: {"data": []})
    tr = OrderTracker(cfg.db_path)
    svc = ReconciliationService(ex, tr)
    a = tr.submit("c1", "t1", 100.0, 0.99, "FOK", 1)
    tr.update(a.order_id, status="FAILED")
    app = create_app(cfg, tr, ex, None, reconciliation=svc)
    r = TestClient(app).post("/reconcile")
    assert r.status_code == 200
    assert r.json()["resolved_refunded"] == 1


def test_startup_adopts_filled_from_positions(tmp_path):
    # H1:市价单成交后不挂单(open orders 看不到),但持仓(data-api)能看到 → 必须采纳 FILLED,
    # 不能误判 REFUNDED 弃仓。
    from executor.client import Executor
    from executor.config import ExecutorConfig
    from executor.order_tracker import OrderTracker
    from executor.reconcile import ReconciliationService
    from pathlib import Path
    cfg = _cfg(tmp_path)
    fake = FakeClobClient()
    ex = Executor(cfg, client=fake, positions_fetcher=lambda: {"data": [{"asset": "t1", "size": "2.0", "avgPrice": "0.51"}]})
    tr = OrderTracker(cfg.db_path)
    svc = ReconciliationService(ex, tr)
    a = tr.submit("c1", "t1", 1.0, 0.99, "FOK", 1)
    tr.update(a.order_id, status="FAILED")  # 空单号 → 歧义
    rep = svc.reconcile_startup()
    assert rep["adopted"] == 1
    assert tr.get(a.order_id).status == "FILLED"
    assert tr.get(a.order_id).filled_size == 2.0


def test_startup_positions_query_failure_is_unresolved(tmp_path):
    # positions 查询失败 → 未知,保留原状态(fail-closed),不能误判 REFUNDED
    from executor.client import Executor
    from executor.order_tracker import OrderTracker
    from executor.reconcile import ReconciliationService
    def boom():
        raise RuntimeError("data-api down")
    cfg = _cfg(tmp_path)
    fake = FakeClobClient()
    ex = Executor(cfg, client=fake, positions_fetcher=boom)
    tr = OrderTracker(cfg.db_path)
    svc = ReconciliationService(ex, tr)
    a = tr.submit("c1", "t1", 1.0, 0.99, "FOK", 1)
    tr.update(a.order_id, status="FAILED")
    rep = svc.reconcile_startup()
    assert rep["unresolved"] == 1
    assert tr.get(a.order_id).status == "FAILED"


def test_startup_refunded_order_with_id_becomes_refunded(tmp_path):
    # M4:带单号的确认零成交(refunded)→ REFUNDED(可重试),不再锁死 FAILED
    svc, ex, fake, tr = _svc(tmp_path)
    a = tr.submit("c1", "t1", 100.0, 0.99, "FOK", 1)
    tr.update(a.order_id, exchange_order_id="ex1")
    fake.orders = {"ex1": {"id": "ex1", "asset_id": "t1", "status": "refunded",
                           "size_matched": "0", "price": "0.99"}}
    rep = svc.reconcile_startup()
    assert rep["adopted"] == 1
    assert tr.get(a.order_id).status == "REFUNDED"

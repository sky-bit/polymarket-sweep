import sys
import pathlib

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from fastapi.testclient import TestClient
from executor.app import create_app
from executor.client import Executor, FakeClobClient
from executor.order_tracker import OrderTracker
from executor.config import ExecutorConfig


class _StubRedemption:
    """独立于 Task 6 的最小双:接口与 RedemptionService.redeem 一致。"""
    def __init__(self):
        self.redeemed = None

    def redeem(self, condition_id, winner=None):
        self.redeemed = condition_id
        return {"condition_id": condition_id, "winner": winner, "redeemed": winner is not None}


def _cfg(tmp_path):
    return ExecutorConfig(host="http://127.0.0.1:18080", chain_id=137, api_key="k", api_secret="s",
                          api_passphrase="p", signer_key="0x" + "1" * 64, funder="0xfunder",
                          signature_type="0", allow_real=False, db_path=tmp_path / "t.db",
                          sidecar_host="127.0.0.1", sidecar_port=8899,
                          max_order_usdc=1000.0)  # 测试允许大名义额;上限逻辑单独测


@pytest.fixture()
def app(tmp_path):
    cfg = _cfg(tmp_path)
    tracker = OrderTracker(cfg.db_path)
    fake = FakeClobClient(book=[("0.99", 500.0)], tick_size="0.01", fill_policy="full")
    ex = Executor(cfg, client=fake, positions_fetcher=lambda: {"data": []})
    red = _StubRedemption()
    return create_app(cfg, tracker, ex, red)


def test_health(app):
    r = TestClient(app).get("/health")
    assert r.status_code == 200 and r.json()["ok"] is True

def test_order_full_flow(app):
    c = TestClient(app)
    r = c.post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                               "price": 0.99, "tif": "FOK", "entry_ts": 1700000000})
    assert r.status_code == 201
    body = r.json()
    assert body["status"] == "FILLED" and body["filled_size"] == 100.0

def test_order_nan_rejected(app):
    c = TestClient(app)
    r = c.post("/order", json={"condition_id": "c1", "token_id": "t1", "size": "NaN",
                               "price": 0.99, "tif": "FOK", "entry_ts": 1700000000})
    assert r.status_code == 422

def test_order_duplicate_rejected(app):
    c = TestClient(app)
    body = {"condition_id": "c1", "token_id": "t1", "size": 100, "price": 0.99,
            "tif": "FOK", "entry_ts": 1700000000}
    assert c.post("/order", json=body).status_code == 201
    r = c.post("/order", json=body)
    assert r.status_code == 409

def test_order_book_depth_reject(app, tmp_path):
    cfg = _cfg(tmp_path)
    tracker = OrderTracker(cfg.db_path)
    fake = FakeClobClient(book=[("0.99", 10.0)], fill_policy="full")  # 深度不足
    ex = Executor(cfg, client=fake)
    a = create_app(cfg, tracker, ex, _StubRedemption())
    r = TestClient(a).post("/order", json={"condition_id": "c9", "token_id": "t1", "size": 100,
                                           "price": 0.99, "tif": "FOK", "entry_ts": 1700000000})
    assert r.status_code == 400
    assert "depth" in r.json()["error"]

def test_open_orders_and_redeem_endpoint(app):
    c = TestClient(app)
    c.post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                           "price": 0.99, "tif": "FOK", "entry_ts": 1700000000})
    assert len(c.get("/open_orders").json()["orders"]) == 0  # 已 FILLED 不在 open
    r = c.post("/redeem/c1", json={"winner": "t1"})
    assert r.status_code == 200


# ---- Finding 1 回归:FILLED 后重放同 condition 必须在 place_buy 之前拦成 409 ----

def test_repost_after_filled_409_and_no_second_place(tmp_path):
    cfg = _cfg(tmp_path)
    tracker = OrderTracker(cfg.db_path)
    fake = FakeClobClient(book=[("0.99", 500.0)], tick_size="0.01", fill_policy="full")
    ex = Executor(cfg, client=fake)
    a = create_app(cfg, tracker, ex, _StubRedemption())
    c = TestClient(a)
    body = {"condition_id": "c1", "token_id": "t1", "size": 100, "price": 0.99,
            "tif": "FOK", "entry_ts": 1700000000}
    assert c.post("/order", json=body).status_code == 201
    assert len(fake.placed) == 1  # 第一次真实下单
    r = c.post("/order", json=body)
    assert r.status_code == 409  # FILLED 后重放 → 409,不是二次建仓
    assert len(fake.placed) == 1  # 没有任何第二次 place_buy

def test_order_invalid_entry_ts_422(app):
    c = TestClient(app)
    r = c.post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                               "price": 0.99, "tif": "FOK", "entry_ts": "abc"})
    assert r.status_code == 422
    r2 = c.post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                                "price": 0.99, "tif": "FOK", "entry_ts": None})
    assert r2.status_code == 422  # null 也 422,不是 500


# ---- Finding 2:真实 CLOB 单号落库 + cancel 发真实单号 ----

def test_order_persists_exchange_order_id(tmp_path):
    cfg = _cfg(tmp_path)
    tracker = OrderTracker(cfg.db_path)
    fake = FakeClobClient(book=[("0.99", 500.0)], tick_size="0.01", fill_policy="full")
    ex = Executor(cfg, client=fake)
    a = create_app(cfg, tracker, ex, _StubRedemption())
    c = TestClient(a)
    r = c.post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                               "price": 0.99, "tif": "FOK", "entry_ts": 1700000000})
    assert r.status_code == 201
    rec = tracker.get(r.json()["order_id"])
    assert rec.exchange_order_id == "mock-t1"  # FakeClobClient → orderID=f"mock-{token}"


class _RecordingClob(FakeClobClient):
    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.cancelled_ids = []

    def cancel_order(self, payload):
        self.cancelled_ids.append(getattr(payload, "orderID", None))
        return {"success": True, "status": "cancelled"}


def test_cancel_uses_exchange_order_id(tmp_path):
    # 合成 id(condition_id-entry_ts)绝不能发给 CLOB;必须发 exchange_order_id。
    # 直接在 tracker 造一个 SUBMITTED 预留行 + 真实单号(跳过 /order 的满成→FILLED 路径)。
    cfg = _cfg(tmp_path)
    tracker = OrderTracker(cfg.db_path)
    fake = _RecordingClob(book=[("0.99", 500.0)], tick_size="0.01", fill_policy="full")
    ex = Executor(cfg, client=fake)
    a = create_app(cfg, tracker, ex, _StubRedemption())
    c = TestClient(a)
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    rec = tracker.update(rec.order_id, exchange_order_id="real-ex-123")
    rr = c.post(f"/cancel/{rec.order_id}")  # URL 里是合成 id
    assert rr.status_code == 200
    assert fake.cancelled_ids == ["real-ex-123"]  # 发的是真实单号,不是合成 id
    assert tracker.get(rec.order_id).status == "CANCELLED"


def test_cancel_filled_order_409(app):
    c = TestClient(app)
    r = c.post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                               "price": 0.99, "tif": "FOK", "entry_ts": 1700000000})
    assert r.status_code == 201
    rr = c.post(f"/cancel/{r.json()['order_id']}")
    assert rr.status_code == 409
    assert "FILLED" in rr.json()["error"]


# ---------------------------------------------------------------------------
# Task 10 覆盖率补强:app.py fail-closed 分支 + 只读端点(此前全部无测试)
# ---------------------------------------------------------------------------

def test_order_missing_condition_token_422(app):
    r = TestClient(app).post("/order", json={"size": 100, "price": 0.99, "tif": "FOK"})
    assert r.status_code == 422  # condition_id/token_id required


def test_order_book_moved_reject(app):
    # 盘口卖一高于报价(best_ask > price)→ fail-closed 拒单,不落任何订单
    c = TestClient(app)
    r = c.post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                               "price": 0.50, "tif": "FOK", "entry_ts": 1700000000})
    assert r.status_code == 400
    assert "book moved" in r.json()["error"]


class _ExplodingBookClob(FakeClobClient):
    def get_order_book(self, token_id):
        raise RuntimeError("clob unreachable")


def test_order_book_check_failure_503(tmp_path):
    # 盘口复核本身失败 → 503 fail-closed,绝不冒险下单
    cfg = _cfg(tmp_path)
    tracker = OrderTracker(cfg.db_path)
    ex = Executor(cfg, client=_ExplodingBookClob(book=[("0.99", 500.0)]))
    a = create_app(cfg, tracker, ex, _StubRedemption())
    r = TestClient(a).post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                                           "price": 0.99, "tif": "FOK", "entry_ts": 1700000000})
    assert r.status_code == 503
    assert "book check failed" in r.json()["error"]
    assert len(tracker.all_open()) == 0  # 预检失败 → 无 SUBMITTED 残留


def test_order_rejected_marks_failed(tmp_path):
    # CLOB 拒单(OrderRejected)→ 400 + 预留行 FAILED(fail-closed:绝不复买)
    cfg = _cfg(tmp_path)
    tracker = OrderTracker(cfg.db_path)
    ex = Executor(cfg, client=FakeClobClient(book=[("0.99", 500.0)], fill_policy="reject"))
    a = create_app(cfg, tracker, ex, _StubRedemption())
    r = TestClient(a).post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                                           "price": 0.99, "tif": "FOK", "entry_ts": 1700000000})
    assert r.status_code == 400
    rec = tracker.any_for_condition("c1")
    assert rec is not None and rec.status == "FAILED"


class _ExplodingPlaceClob(FakeClobClient):
    def create_and_post_order(self, order_args, options=None, order_type=None, post_only=False, defer_exec=False):
        raise ConnectionError("clob down")


def test_order_place_error_marks_failed_502(tmp_path):
    cfg = _cfg(tmp_path)
    tracker = OrderTracker(cfg.db_path)
    ex = Executor(cfg, client=_ExplodingPlaceClob(book=[("0.99", 500.0)]))
    a = create_app(cfg, tracker, ex, _StubRedemption())
    r = TestClient(a).post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                                           "price": 0.99, "tif": "FOK", "entry_ts": 1700000000})
    assert r.status_code == 502
    assert tracker.get(r.json().get("order_id") or tracker.any_for_condition("c1").order_id).status == "FAILED"


class _LivePlaceClob(FakeClobClient):
    """下单成功但未成交(status live / matched 0)→ 走 FAILED 落库分支。"""
    def create_and_post_order(self, order_args, options=None, order_type=None, post_only=False, defer_exec=False):
        return {"success": True, "orderID": "mock-live-1", "status": "live",
                "matchedAmount": "0", "averagePrice": "0"}


def test_order_unfilled_marks_failed(tmp_path):
    cfg = _cfg(tmp_path)
    tracker = OrderTracker(cfg.db_path)
    ex = Executor(cfg, client=_LivePlaceClob(book=[("0.99", 500.0)]))
    a = create_app(cfg, tracker, ex, _StubRedemption())
    r = TestClient(a).post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                                           "price": 0.99, "tif": "FOK", "entry_ts": 1700000000})
    assert r.status_code == 201
    rec = tracker.any_for_condition("c1")
    assert rec.status == "FAILED"  # 零成交 → 不是 FILLED,落 FAILED
    assert rec.exchange_order_id == "mock-live-1"


def test_get_order_roundtrip_and_404(app):
    c = TestClient(app)
    r = c.post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                               "price": 0.99, "tif": "FOK", "entry_ts": 1700000000})
    oid = r.json()["order_id"]
    got = c.get(f"/order/{oid}")
    assert got.status_code == 200 and got.json()["order_id"] == oid
    assert c.get("/order/does-not-exist").status_code == 404


def test_cancel_missing_404(app):
    assert TestClient(app).post("/cancel/does-not-exist").status_code == 404


class _ExplodingCancelClob(FakeClobClient):
    def cancel_order(self, payload):
        raise RuntimeError("cancel failed")


def test_cancel_clob_error_502(tmp_path):
    cfg = _cfg(tmp_path)
    tracker = OrderTracker(cfg.db_path)
    ex = Executor(cfg, client=_ExplodingCancelClob(book=[("0.99", 500.0)]))
    a = create_app(cfg, tracker, ex, _StubRedemption())
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    r = TestClient(a).post(f"/cancel/{rec.order_id}")
    assert r.status_code == 502
    assert "cancel failed" in r.json()["error"]


def test_balance_and_positions_endpoints(app):
    c = TestClient(app)
    assert c.get("/balance").json() == {"balance": "10000.0", "allowance": "10000.0"}
    assert c.get("/positions").json() == {"data": []}


def test_order_market_flow(app):
    c = TestClient(app)
    r = c.post("/order", json={"condition_id": "c-mkt", "token_id": "t1", "size": 1.0,
                               "price": 0, "tif": "FOK", "market": True, "entry_ts": 1700000000})
    assert r.status_code == 201
    body = r.json()
    assert body["status"] == "FILLED"
    assert body["filled_size"] > 0


def test_order_over_cap_rejected(tmp_path):
    # H2:服务端金额硬上限(不依赖 config)——任何进程连上 /order 都只能下小单。
    import dataclasses
    cfg = dataclasses.replace(_cfg(tmp_path), max_order_usdc=5.0)  # 低上限
    tracker = OrderTracker(cfg.db_path)
    fake = FakeClobClient(book=[("0.99", 500.0)], fill_policy="full")
    ex = Executor(cfg, client=fake, positions_fetcher=lambda: {"data": []})
    a = create_app(cfg, tracker, ex, _StubRedemption())
    r = TestClient(a).post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                                           "price": 0.99, "tif": "FOK", "entry_ts": 1})  # 名义 99 > 5
    assert r.status_code == 400
    assert "cap" in r.json()["error"]


def test_order_market_insufficient_depth_rejected(tmp_path):
    # M3:市价单深度 < size/best_ask → 拒(防止恰好 1.0 却装不下 $1@0.99 → FOK 零成交)。
    fake = FakeClobClient(book=[("0.99", 1.0)], fill_policy="full")  # 深度 1,需 1.01
    ex = Executor(_cfg(tmp_path), client=fake, positions_fetcher=lambda: {"data": []})
    a = create_app(_cfg(tmp_path), OrderTracker(_cfg(tmp_path).db_path), ex, _StubRedemption())
    r = TestClient(a).post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 1.0,
                                           "price": 0.99, "tif": "FOK", "market": True, "entry_ts": 1})
    assert r.status_code == 400
    assert "depth" in r.json()["error"]

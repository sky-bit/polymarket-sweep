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
                          sidecar_host="127.0.0.1", sidecar_port=8899)


@pytest.fixture()
def app(tmp_path):
    cfg = _cfg(tmp_path)
    tracker = OrderTracker(cfg.db_path)
    fake = FakeClobClient(book=[("0.99", 500.0)], tick_size="0.01", fill_policy="full")
    ex = Executor(cfg, client=fake)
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

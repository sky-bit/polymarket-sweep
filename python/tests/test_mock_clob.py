import pathlib
import sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from fastapi.testclient import TestClient
from executor.mock_clob import create_mock_clob


@pytest.fixture()
def st():
    s = {"balances": {"USDC": 10000.0}, "positions": {},
         "markets": {"c1": {"winner": "t1"}},
         "books": {"t1": [("0.99", 500.0)]},
         "orders": {}, "tick_sizes": {}, "next_error": None, "log": [], "auth_ok": True}
    return s


def test_auth_ok(st):
    c = TestClient(create_mock_clob(st))
    assert c.get("/auth").json() == {"ok": True}

def test_order_full_fill_fok(st):
    c = TestClient(create_mock_clob(st))
    r = c.post("/order", json={"token": "t1", "price": 0.99, "size": 100, "order_type": "FOK"})
    body = r.json()
    assert body["status"] == "matched" and float(body["matched"]) == 100.0
    assert st["balances"]["USDC"] == 10000.0 - 99.0
    assert st["positions"]["t1"] == 100.0

def test_order_fok_zero_fill(st):
    st["books"]["t1"] = [("0.99", 5.0)]  # 深度不足
    c = TestClient(create_mock_clob(st))
    r = c.post("/order", json={"token": "t1", "price": 0.99, "size": 100, "order_type": "FOK"})
    assert r.json()["status"] == "refunded"

def test_market_winner(st):
    c = TestClient(create_mock_clob(st))
    assert c.get("/markets/c1").json()["winner"] == "t1"

def test_balance_and_positions(st):
    c = TestClient(create_mock_clob(st))
    assert c.get("/data/balance").json()["USDC"] == 10000.0
    assert c.get("/data/positions").json() == {"positions": {}}


# ---- Task 10 覆盖率补强:mock HTTP 面其余端点(fail-closed/404/V2 解析) ----

def test_auth_fail(st):
    st["auth_ok"] = False
    assert TestClient(create_mock_clob(st)).get("/auth").status_code == 401


def test_version_and_tick_size(st):
    c = TestClient(create_mock_clob(st))
    assert c.get("/version").json() == {"version": 2}
    assert c.get("/tick-size", params={"token_id": "t1"}).json()["minimum_tick_size"] == "0.01"
    st["tick_sizes"]["t1"] = "0.001"
    assert c.get("/tick-size", params={"token_id": "t1"}).json()["minimum_tick_size"] == "0.001"


def test_order_next_error_400(st):
    st["next_error"] = "boom"
    c = TestClient(create_mock_clob(st))
    r = c.post("/order", json={"token": "t1", "price": 0.99, "size": 100, "order_type": "FOK"})
    assert r.status_code == 400 and r.json()["error"] == "boom"


def test_order_below_best_ask_zero_fill(st):
    # 报价低于卖一 → 盘口循环 break,零成交 → FOK refunded
    c = TestClient(create_mock_clob(st))
    r = c.post("/order", json={"token": "t1", "price": 0.50, "size": 100, "order_type": "FOK"})
    assert r.json()["status"] == "refunded"


def test_sdk_style_v2_order_amounts(st):
    # 真实 py-clob-client-v2 v1.1.0 请求体(V2 订单):maker/taker 为 6 位小数缩放整数。
    # BUY: price=maker/taker=99000000/100000000=0.99, size=taker/1e6=100。
    c = TestClient(create_mock_clob(st))
    r = c.post("/order", json={
        "order": {"tokenId": "t1", "makerAmount": 99000000, "takerAmount": 100000000,
                  "side": "BUY"},
        "orderType": "FOK"})
    assert r.json()["status"] == "matched"
    assert float(r.json()["matched"]) == 100.0
    assert st["positions"]["t1"] == 100.0


def test_data_order_and_orders(st):
    c = TestClient(create_mock_clob(st))
    assert c.get("/data/order/zzz").status_code == 404
    c.post("/order", json={"token": "t1", "price": 0.99, "size": 100, "order_type": "FOK"})
    oid = list(st["orders"])[0]
    assert c.get(f"/data/order/{oid}").json()["status"] == "matched"
    assert len(c.get("/data/orders").json()["data"]) == 1  # SDK 形状 {"data","next_cursor"}
    assert c.get("/data/orders").json()["next_cursor"] == "MA=="


def test_market_404(st):
    assert TestClient(create_mock_clob(st)).get("/markets/does-not-exist").status_code == 404


def test_cancel_endpoint(st):
    c = TestClient(create_mock_clob(st))
    assert c.delete("/orders/zzz").status_code == 404
    c.post("/order", json={"token": "t1", "price": 0.99, "size": 100, "order_type": "FOK"})
    oid = list(st["orders"])[0]
    assert c.delete(f"/orders/{oid}").json()["status"] == "cancelled"
    assert st["orders"][oid]["status"] == "cancelled"


def test_log_endpoint(st):
    c = TestClient(create_mock_clob(st))
    assert c.get("/__log").json()["log"] == []
    c.post("/order", json={"token": "t1", "price": 0.99, "size": 100, "order_type": "FOK"})
    assert len(c.get("/__log").json()["log"]) == 1


# ---------------------------------------------------------------------------
# Wire probe: 真实 py-clob-client-v2 v1.1.0 打 mock。离线(localhost)+ 快速,
# 默认运行 —— 这是唯一真正触达 SDK 表面的测试。mock server 绑临时端口
# (uvicorn port=0,从实际 socket 读端口),就绪后再打,单次运行不残留状态。
# 探针结论(实测,见 task-4-report.md):
#   - SDK 走 L2 POST /order,请求体是 V2 签名订单 {"order": {tokenId, makerAmount,
#     takerAmount, side, ...}, "owner", "orderType", "deferExec", "postOnly"}。
#     maker/takerAmount 为 6 位小数缩放整数(BUY: price=maker/taker, size=taker/1e6)。
#   - create_order 路径额外调用 GET /version、GET /tick-size(token_id)。
#   - 必须显式传 ApiCreds(api_secret 须是合法 base64,SDK 本地 HMAC 签名会 decode);
#     SDK 方法名是 create_or_derive_api_key(不是 create_or_derive_api_creds)。
#   - OrderArgs.price/size 须为数值(price_valid 做 float<=price 比较),token_id 须为
#     数字串(V2 builder int(order.tokenId))。
# ---------------------------------------------------------------------------
def test_sdk_wire_probe():
    import base64
    import threading
    import time
    import uvicorn
    import httpx
    from py_clob_client_v2 import (ApiCreds, ClobClient, OrderArgs, OrderType,
                                   PartialCreateOrderOptions, Side)
    from executor.mock_clob import create_mock_clob

    token = "52184979353269331979115669083722946780287745353692439033604850903611594179958"
    st = {"books": {token: [("0.99", 500.0)]}}
    server = uvicorn.Server(uvicorn.Config(create_mock_clob(st), host="127.0.0.1",
                                           port=0, log_level="warning"))
    t = threading.Thread(target=server.run, daemon=True)
    t.start()

    # port=0 → 等 server 绑定后从实际 socket 读端口(不用硬编码端口,避免冲突)
    port = None
    for _ in range(100):
        if getattr(server, "servers", None):
            port = server.servers[0].sockets[0].getsockname()[1]
            break
        time.sleep(0.05)
    assert port, "mock server did not bind an ephemeral port"
    for _ in range(50):
        try:
            httpx.get(f"http://127.0.0.1:{port}/auth")
            break
        except httpx.ConnectError:
            time.sleep(0.1)

    try:
        client = ClobClient(
            host=f"http://127.0.0.1:{port}", chain_id=137, key="0x" + "1" * 64,
            signature_type=0, funder="0x" + "2" * 40,
            creds=ApiCreds(api_key="mockkey",
                           api_secret=base64.urlsafe_b64encode(b"mocksecret").decode(),
                           api_passphrase="mockpass"),
        )
        resp = client.create_and_post_order(
            order_args=OrderArgs(token_id=token, price=0.99, size=100, side=Side.BUY),
            options=PartialCreateOrderOptions(tick_size="0.01", neg_risk=True),
            order_type=OrderType.FOK,
        )
        assert resp.get("orderID"), f"SDK 返回无 orderID: {resp!r}"
        assert str(resp.get("status")).lower() == "matched"
        # 真实填充:USDC 10000 - 99,仓位 +100
        assert httpx.get(f"http://127.0.0.1:{port}/data/balance").json()["USDC"] == 9901.0
        assert httpx.get(f"http://127.0.0.1:{port}/data/positions").json()["positions"][token] == 100.0
    finally:
        # 干净停机:释放临时端口,不留后台 server 残留状态
        server.should_exit = True
        t.join(timeout=5)

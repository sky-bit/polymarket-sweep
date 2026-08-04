import os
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
         "books": {"t1": [("0.99", 500.0)]}}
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


# ---------------------------------------------------------------------------
# Wire probe: 真实 py-clob-client-v2 v1.1.0 打 mock。
#   默认跳过(仓库无 pytest 配置,@pytest.mark.manual 不会自动跳过,故叠加
#   RUN_MANUAL 环境守卫);显式运行:
#     RUN_MANUAL=1 python -m pytest python/tests/test_mock_clob.py -m manual -q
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
@pytest.mark.manual
@pytest.mark.skipif(os.environ.get("RUN_MANUAL") != "1",
                    reason="wire probe: set RUN_MANUAL=1 to run (-m manual)")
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
    port = 18089
    st = {"books": {token: [("0.99", 500.0)]}}
    server = uvicorn.Server(uvicorn.Config(create_mock_clob(st), host="127.0.0.1",
                                           port=port, log_level="warning"))
    t = threading.Thread(target=server.run, daemon=True)
    t.start()
    for _ in range(50):
        try:
            httpx.get(f"http://127.0.0.1:{port}/auth")
            break
        except httpx.ConnectError:
            time.sleep(0.1)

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

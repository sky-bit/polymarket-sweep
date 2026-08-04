"""本地 mock CLOB:模拟 CLOB 的 HTTP 面,供骨架/集成测试。状态可注入、可断言。

两种 POST /order 请求体都支持:
- mock 直接测试面: {"token","price","size","order_type"}
- py-clob-client-v2 真实面: {"order": {tokenId, makerAmount, takerAmount, side, ...}, "orderType", ...}
  (V2 订单的 maker/takerAmount 为 6 位小数缩放整数;BUY 时 price=maker/taker、size=taker/1e6,
   SELL 时 price=taker/maker、size=maker/1e6。)
另外补了真实 SDK 在 create_order 路径上的依赖端点: GET /version、GET /tick-size。
"""
from __future__ import annotations

import itertools
import threading
from typing import Any

from fastapi import FastAPI
from fastapi.responses import JSONResponse


class MockState(dict):
    """带默认值的可变状态。"""


def _next_id() -> str:
    if not hasattr(_next_id, "_n"):
        _next_id._n = itertools.count(1)
    return f"mock-order-{next(_next_id._n)}"


def _parse_order(req: dict) -> tuple[str, str, float, float, str]:
    """从请求体解析 (token, side, price, size, tif)。兼容两种接口(见模块 docstring)。"""
    o = req.get("order") or {}
    token = req.get("token") or req.get("token_id") or o.get("tokenId")
    tif = str(req.get("order_type") or req.get("orderType") or "FOK").upper()
    side = str(o.get("side") or "BUY").upper()
    if "makerAmount" in o and "takerAmount" in o:
        maker = int(o.get("makerAmount") or 0)
        taker = int(o.get("takerAmount") or 0)
        denom = 10 ** 6  # Polymarket 条件代币 6 位小数
        if side == "SELL":
            size = maker / denom
            price = taker / maker if maker else 0.0
        else:
            size = taker / denom
            price = maker / taker if taker else 0.0
    else:
        price = float(req.get("price"))
        size = float(req.get("size"))
    return token, side, price, size, tif


def create_mock_clob(state: dict[str, Any] | None = None) -> FastAPI:
    app = FastAPI(title="mock-clob")
    st = {
        "orders": {},
        "balances": {"USDC": 10000.0},
        "positions": {},
        "markets": {},
        "books": {},
        "tick_sizes": {},
        "auth_ok": True,
        "next_error": None,
        "log": [],
    }
    if state:
        st.update(state)

    @app.get("/auth")
    def auth():
        if not st["auth_ok"]:
            return JSONResponse({"error": "auth failed"}, status_code=401)
        return {"ok": True}

    @app.get("/version")
    def version():
        return {"version": 2}

    @app.get("/tick-size")
    def tick_size(token_id: str):
        return {"minimum_tick_size": st["tick_sizes"].get(token_id, "0.01")}

    @app.post("/order")
    def post_order(req: dict):
        st["log"].append(dict(req))
        if st.get("next_error"):
            err, st["next_error"] = st["next_error"], None
            return JSONResponse({"error": err}, status_code=400)
        token, _side, price, size, tif = _parse_order(req)
        fills = 0.0
        remaining = size
        for ap, aq in st["books"].get(token, []):
            if float(ap) > price:
                break
            take = min(remaining, float(aq))
            fills += take
            remaining -= take
            if remaining <= 0:
                break
        if tif == "FOK" and remaining > 0:
            return {"orderID": _next_id(), "status": "refunded", "matched": 0.0, "msg": "fok zero-fill"}
        oid = _next_id()
        st["orders"][oid] = {
            "id": oid,
            "asset_id": token,
            "status": "matched" if fills > 0 else "refunded",
            "price": str(price),
            "original_size": str(size),
            "size_matched": str(fills),
            "side": "BUY",
        }
        st["balances"]["USDC"] -= fills * price
        st["positions"][token] = st["positions"].get(token, 0.0) + fills
        return {"orderID": oid, "status": "matched" if fills > 0 else "refunded",
                "matched": fills, "matchedAmount": str(fills), "averagePrice": str(price)}

    @app.get("/data/order/{oid}")
    def order(oid: str):
        if oid not in st["orders"]:
            return JSONResponse({"error": "not found"}, status_code=404)
        return st["orders"][oid]

    @app.get("/data/orders")
    def orders(asset_id: str | None = None, id: str | None = None):
        # SDK 形状:{"data": [...], "next_cursor": ...}(get_open_orders 翻页读取)。
        rows = list(st["orders"].values())
        if asset_id:
            rows = [o for o in rows if o.get("asset_id") == asset_id]
        if id:
            rows = [o for o in rows if o.get("id") == id]
        return {"data": rows, "next_cursor": "MA=="}

    @app.get("/data/balance")
    def balance():
        return st["balances"]

    @app.get("/data/positions")
    def positions():
        return {"positions": st["positions"]}

    @app.get("/markets/{condition_id}")
    def market(condition_id: str):
        m = st["markets"].get(condition_id)
        if not m:
            return JSONResponse({"error": "not found"}, status_code=404)
        return m

    @app.delete("/orders/{oid}")
    def cancel(oid: str):
        if oid not in st["orders"]:
            return JSONResponse({"error": "not found"}, status_code=404)
        st["orders"][oid]["status"] = "cancelled"
        return {"ok": True, "status": "cancelled"}

    @app.get("/__log")
    def log():
        return {"log": st["log"]}

    return app


def run_mock(host: str, port: int, state: dict | None = None):
    """在后台线程跑 mock(E2E 用)。返回 (thread, server)。"""
    import uvicorn
    server = uvicorn.Server(uvicorn.Config(create_mock_clob(state), host=host, port=port, log_level="warning"))
    t = threading.Thread(target=server.run, daemon=True)
    t.start()
    return t, server

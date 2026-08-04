"""FastAPI HTTP API:Rust 热路径 ↔ sidecar 的边界。所有拒单原因可回写 missed_windows。"""
from __future__ import annotations

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

from executor.client import Executor, OrderRejected
from executor.config import ExecutorConfig
from executor.numeric import to_decimal, NumericError
from executor.order_tracker import DuplicateOrder, OrderTracker


def create_app(cfg: ExecutorConfig, tracker: OrderTracker,
               executor: Executor, redemption) -> FastAPI:
    app = FastAPI(title="executor-sidecar")

    def _reject(reason: str, status: int = 400):
        raise HTTPException(status_code=status, detail={"error": reason})

    @app.exception_handler(HTTPException)
    async def _http_error(_request, exc: HTTPException):
        # FastAPI 默认把 detail 包成 {"detail": ...};fail-closed 拒单原因需顶层 {"error": ...},
        # 让 Rust 侧直接读 body["error"] 回写 missed_windows。
        if isinstance(exc.detail, dict) and "error" in exc.detail:
            return JSONResponse(status_code=exc.status_code, content={"error": exc.detail["error"]})
        return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})

    @app.get("/health")
    def health():
        return {"ok": True, "host": cfg.host, "real_allowed": cfg.allow_real}

    @app.post("/order", status_code=201)
    def order(body: dict):
        try:
            size = to_decimal(body.get("size"), "size")
            price = to_decimal(body.get("price"), "price")
        except NumericError as e:
            _reject(str(e), 422)
        condition_id = body.get("condition_id")
        token_id = body.get("token_id")
        tif = body.get("tif", "FOK")
        entry_ts = int(body.get("entry_ts", 0))
        if not condition_id or not token_id:
            _reject("condition_id/token_id required", 422)
        # ① 幂等
        if tracker.open_for_condition(condition_id) is not None:
            _reject(f"condition {condition_id} already has an active order", 409)
        # ② 盘口复核(fail-closed:价格/深度不符即拒,信任实时盘口而非 Rust 的 snapshot)
        try:
            tick, asks = executor.get_order_book(token_id)
        except Exception as e:
            _reject(f"book check failed: {e}", 503)
        best_ask = float(asks[0][0]) if asks else float("inf")
        depth = sum(float(s) for p, s in asks if float(p) <= float(price))
        if best_ask > float(price):
            _reject(f"best ask {best_ask} > price {price} (book moved)", 400)
        if depth < float(size):
            _reject(f"book depth {depth} < size {size}", 400)
        # ③ 下单
        try:
            filled = executor.place_buy(token_id, float(size), float(price), tif=tif)
        except OrderRejected as e:
            _reject(str(e), 400)
        except Exception as e:
            _reject(f"order failed: {e}", 502)
        # ④ 状态落库(fail-closed:submit 的 DB 级幂等冲突 → 409,不吞不炸)
        try:
            rec = tracker.submit(condition_id, token_id, float(size), float(price), tif, entry_ts)
        except DuplicateOrder as e:
            _reject(str(e), 409)
        if filled["status"] == "FILLED" and filled["filled_size"] > 0:
            rec = tracker.update(rec.order_id, status="FILLED", filled_size=filled["filled_size"],
                                 avg_price=filled["avg_price"])
        else:
            rec = tracker.update(rec.order_id, status="FAILED")
        return {"order_id": rec.order_id, "status": rec.status,
                "filled_size": rec.filled_size, "avg_price": rec.avg_price}

    @app.get("/order/{order_id}")
    def get_order(order_id: str):
        rec = tracker.get(order_id)
        if rec is None:
            raise HTTPException(status_code=404, detail={"error": "not found"})
        return rec.__dict__

    @app.post("/cancel/{order_id}")
    def cancel(order_id: str):
        rec = tracker.get(order_id)
        if rec is None:
            raise HTTPException(status_code=404, detail={"error": "not found"})
        executor.cancel(order_id)
        return tracker.update(order_id, status="CANCELLED").__dict__

    @app.get("/open_orders")
    def open_orders():
        return {"orders": [r.__dict__ for r in tracker.all_open()]}

    @app.get("/balance")
    def balance():
        return executor.get_balance()

    @app.get("/positions")
    def positions():
        return executor.get_positions()

    @app.post("/redeem/{condition_id}")
    def redeem(condition_id: str, body: dict | None = None):
        return redemption.redeem(condition_id, winner=(body or {}).get("winner"))

    return app

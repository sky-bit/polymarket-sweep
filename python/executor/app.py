"""FastAPI HTTP API:Rust 热路径 ↔ sidecar 的边界。所有拒单原因可回写 missed_windows。"""
from __future__ import annotations

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

from executor.client import Executor, OrderRejected
from executor.config import ExecutorConfig
from executor.numeric import to_decimal, NumericError
from executor.order_tracker import DuplicateOrder, OrderTracker
from executor.reconcile import ReconciliationService


def create_app(cfg: ExecutorConfig, tracker: OrderTracker,
               executor: Executor, redemption, reconciliation: ReconciliationService | None = None) -> FastAPI:
    if reconciliation is None:
        reconciliation = ReconciliationService(executor, tracker)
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
        # 1️⃣ 数值边界(422;NaN/Inf/非数字)
        try:
            size = to_decimal(body.get("size"), "size")
            price = to_decimal(body.get("price"), "price")
        except NumericError as e:
            _reject(str(e), 422)
        condition_id = body.get("condition_id")
        token_id = body.get("token_id")
        tif = body.get("tif", "FOK")
        market = bool(body.get("market", False))
        if not condition_id or not token_id:
            _reject("condition_id/token_id required", 422)
        # 2️⃣b 服务端金额硬上限(安全:任何进程连上 /order 都只能下小单,不依赖 config)。
        #    市价单 size=USDC;限价单名义 = size*price。
        try:
            notional = float(size) if market else float(size) * float(price)
        except Exception:
            _reject("size/price must be numeric", 422)
        if notional > cfg.max_order_usdc:
            _reject(f"order notional ${notional:.2f} exceeds cap ${cfg.max_order_usdc:.0f}", 400)
        try:  # 2️⃣ entry_ts 非数字(null/字母)→ 422,绝不在下单前炸 500
            entry_ts = int(body.get("entry_ts", 0))
        except (TypeError, ValueError):
            _reject("entry_ts must be an integer", 422)
        # 3️⃣ 预留预检:同 condition 已有**非 REFUNDED** 记录 → 409。先于任何真实下单,
        #    串行重放(FILLED 后重发)与并发重复(不同 entry_ts)都在这被拦下。
        #    REFUNDED = 对账确认"无仓位"的终态 → 不拦,允许零成交后重试。
        _existing = tracker.any_for_condition(condition_id)
        if _existing is not None and _existing.status != "REFUNDED":
            _reject(f"condition {condition_id} already has an order", 409)
        # 4️⃣ 盘口复核(fail-closed:价格/深度不符即拒,信任实时盘口而非 Rust 的 snapshot)
        try:
            tick, asks = executor.get_order_book(token_id)
        except Exception as e:
            _reject(f"book check failed: {e}", 503)
        best_ask = float(asks[0][0]) if asks else float("inf")
        if market:
            # 市价单无限价:要求盘口深度 ≥ size/best_ask(按最优卖价能买到 size USDC 的股数)。
            # 只查 ≥1 股会放行"恰好 1.0"却装不下 $1@0.99(需 ~1.01 股)→ FOK 零成交。
            depth = sum(float(s) for _, s in asks)
            if best_ask == float("inf") or depth < float(size) / best_ask:
                _reject(f"book depth {depth} < need {float(size)/best_ask:.2f} for market order", 400)
        elif tif != "GTC":
            # FOK/FAK 可成交限价:要求盘口价 ≤ 限价且深度足(fail-closed,不成交即 kill)。
            depth = sum(float(s) for p, s in asks if float(p) <= float(price))
            if best_ask > float(price):
                _reject(f"best ask {best_ask} > price {price} (book moved)", 400)
            if depth < float(size):
                _reject(f"book depth {depth} < size {size}", 400)
        # GTC 挂单限价(2026-08-11):跳过成交前置校验,交给 CLOB(价 ≤ 盘口→立即成交;
        # 价 > 盘口→挂盘口)。引擎收到 LIVE 会立即 cancel,不留不可见仓位。
        # 5️⃣ SUBMITTED 预留行(自身锁 + partial unique index 是并发兜底;冲突 → 409 在下单前)
        try:
            rec = tracker.submit(condition_id, token_id, float(size), float(price), tif, entry_ts)
        except DuplicateOrder as e:
            _reject(str(e), 409)
        # 6️⃣ 真实下单:任何异常先把预留行标记 FAILED(fail-closed:状态未知,绝不复买)
        try:
            if market:
                # 市价单:size = USDC 名义额(不是股数!)
                filled = executor.place_buy_market(token_id, float(size), tif=tif)
            else:
                filled = executor.place_buy(token_id, float(size), float(price), tif=tif)
        except OrderRejected as e:
            tracker.update(rec.order_id, status="FAILED")
            _reject(str(e), 400)
        except Exception as e:
            tracker.update(rec.order_id, status="FAILED")
            _reject(f"order failed: {e}", 502)
        # 7️⃣ 状态落库:exchange_order_id = 真实 CLOB 单号(供 cancel 对账使用)
        if filled["status"] == "FILLED" and filled["filled_size"] > 0:
            rec = tracker.update(rec.order_id, exchange_order_id=filled["order_id"],
                                 status="FILLED", filled_size=filled["filled_size"],
                                 avg_price=filled["avg_price"])
        else:
            # 2026-08-11:GTC 挂单未立即成交 → OPEN(挂盘口,可成交/取消/对账接管);
            # FOK/FAK 未成交 = 已被 kill → FAILED(fail-closed)。注意 tracker 状态机
            # 用 OPEN 不是 LIVE(SUBMITTED→OPEN 合法;SUBMITTED→LIVE 会 ValueError)。
            rec = tracker.update(rec.order_id, exchange_order_id=filled["order_id"],
                                 status="OPEN" if tif == "GTC" else "FAILED")
        return {"order_id": rec.order_id, "status": rec.status,
                "filled_size": rec.filled_size, "avg_price": rec.avg_price}

    @app.get("/order/{order_id}")
    def get_order(order_id: str):
        rec = tracker.get(order_id)
        if rec is None:
            raise HTTPException(status_code=404, detail={"error": "not found"})
        return rec.__dict__

    @app.post("/sell", status_code=201)
    def sell(body: dict):
        """卖出持仓(2026-08-11,hongmeng 中途止盈):size=股数,price=限价(取当前 bid)。
        FOK 市价化:盘口价 ≤ 限价且深度足则立即成交,否则取消(不产生不可见仓位)。
        卖出即减仓,无需 tracker 挂单跟踪(市场单即时成交/取消)。"""
        try:
            size = to_decimal(body.get("size"), "size")
            price = to_decimal(body.get("price"), "price")
        except NumericError as e:
            _reject(str(e), 422)
        token_id = body.get("token_id")
        tif = body.get("tif", "FOK")
        if not token_id:
            _reject("token_id required", 422)
        # 卖单名义 = size × price(防超量卖出)。
        if float(size) * float(price) > cfg.max_order_usdc:
            _reject(f"sell notional ${float(size)*float(price):.2f} exceeds cap ${cfg.max_order_usdc:.0f}", 400)
        try:
            filled = executor.place_sell(token_id, float(size), float(price), tif)
        except OrderRejected as e:
            _reject(str(e), 400)
        except Exception as e:
            _reject(f"sell failed: {e}", 502)
        if filled["status"] != "FILLED" or filled["filled_size"] <= 0:
            _reject(f"sell not filled: {filled}", 400)
        return filled

    @app.post("/cancel/{order_id}")
    def cancel(order_id: str):
        rec = tracker.get(order_id)
        if rec is None:
            raise HTTPException(status_code=404, detail={"error": "not found"})
        # 终态不可取消:干净 409,绝不把 _TRANSITIONS 的 ValueError 漏成 500
        if rec.status in ("FILLED", "REDEEMED", "CANCELLED", "FAILED", "REFUNDED"):
            raise HTTPException(status_code=409, detail={"error": f"order {order_id} is {rec.status}; cannot cancel"})
        # order_id 是合成 id;真实 CLOB 单号在 exchange_order_id。老行无该列时回退合成 id。
        exchange_id = rec.exchange_order_id or order_id
        try:
            executor.cancel(exchange_id)
        except Exception as e:
            raise HTTPException(status_code=502, detail={"error": f"cancel failed: {e}"})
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

    @app.post("/reconcile")
    def reconcile():
        """启动对账:Rust 在 sidecar 模式启动时调用;`unresolved>0` → Rust fail-closed 停开仓。"""
        return reconciliation.reconcile_startup()

    return app

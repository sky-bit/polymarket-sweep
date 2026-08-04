"""订单对账(P1B-05/06):把本地 live_orders 对齐到 CLOB 真实状态。

核心动机(最终 review 判定的实盘前最关键前置):
place_buy 网络失败时 SDK 抛异常 → 预留行被标 FAILED 且 exchange_order_id 为空,
但交易所可能已接受并成交 —— 产生"不可见仓位",没有任何层能查到。
reconcile_startup 用 CLOB 的真实 open orders 查证:
  - 有真实单号 → get_order 采纳真实状态(404 = 幽灵单 → REFUNDED 释放条件)
  - 无真实单号(歧义)→ get_open_orders(asset_id=token) 查证:
      查到 = 真实仓位,采纳;查不到 = 确定无仓位 → REFUNDED(条件可重试)
"""
from __future__ import annotations

from executor.client import Executor
from executor.order_tracker import OrderRecord, OrderTracker


def _map_status(s: str | None) -> str:
    s = (s or "").lower()
    if s in ("matched", "filled"):
        return "FILLED"
    if s in ("live", "open"):
        return "OPEN"
    if s == "cancelled":
        return "CANCELLED"
    if s in ("refunded", "expired"):
        # 确认零成交 → REFUNDED(终态"无仓位",条件可重试)。与无单号路径一致,
        # 避免"同是零成交,带单号锁死、无单号可重试"的不一致。
        return "REFUNDED"
    return "FAILED"  # delayed / 未知


class ReconciliationService:
    def __init__(self, executor: Executor, tracker: OrderTracker):
        self.executor = executor
        self.tracker = tracker

    def _adopt(self, rec: OrderRecord, order: dict) -> None:
        status = _map_status(order.get("status"))
        filled = float(order.get("size_matched") or order.get("filled") or 0.0)
        avg = float(order.get("average_price") or order.get("price") or 0.0)
        fields: dict = {
            "status": status,
            "exchange_order_id": order.get("id") or rec.exchange_order_id,
        }
        if status == "FILLED":
            fields["filled_size"] = filled
            fields["avg_price"] = avg
        self.tracker.update(rec.order_id, force=True, **fields)

    def _find_position(self, token_id: str):
        """查 data-api 持仓是否有该 token。返回 position dict | False(确定无)| None(查询失败)。"""
        try:
            positions = self.executor.get_positions().get("data", [])
        except Exception:
            return None  # 查询失败 → 未知(上层按 unresolved 保守处理)
        return next((p for p in positions if str(p.get("asset")) == token_id), None) or False

    def _adopt_from_position(self, rec: OrderRecord, pos: dict) -> None:
        """从 data-api position 采纳:持仓在 → 已成交(市价单不挂单,open orders 看不到)。"""
        size = float(pos.get("size") or 0.0)
        avg = float(pos.get("avgPrice") or 0.0)
        self.tracker.update(
            rec.order_id, force=True,
            status="FILLED" if size > 0 else "FAILED",
            filled_size=size, avg_price=avg,
        )

    def reconcile_startup(self) -> dict:
        """启动对账:处理 needs_reconcile 的行。返回报告,`unresolved` 供 Rust fail-closed。"""
        report = {"checked": 0, "adopted": 0, "resolved_refunded": 0, "unresolved": 0}
        for rec in self.tracker.needs_reconcile():
            report["checked"] += 1
            try:
                if rec.exchange_order_id:
                    order = self.executor.get_order(rec.exchange_order_id)
                    self._adopt(rec, order)
                    report["adopted"] += 1
                else:
                    # 歧义:无真实单号。① 查 open orders(FOK 市价单成交后不挂单,查不到);
                    # ② 查 data-api positions(市价单成交的股票在这里)。
                    # 只有 **两者都确定为空** 才 → REFUNDED;positions 查询失败 → 未知(unresolved)。
                    open_orders = self.executor.get_open_orders(asset_id=rec.token_id)
                    match = next((o for o in open_orders if o.get("asset_id") == rec.token_id), None)
                    if match is not None:
                        self._adopt(rec, match)
                        report["adopted"] += 1
                        continue
                    pos = self._find_position(rec.token_id)
                    if pos:
                        self._adopt_from_position(rec, pos)
                        report["adopted"] += 1
                    elif pos is False:
                        # 确定无仓位 → REFUNDED(终态"无仓位",可重试)
                        self.tracker.update(rec.order_id, status="REFUNDED", force=True)
                        report["resolved_refunded"] += 1
                    else:
                        # positions 查询失败 → 无法确认,保留原状态(fail-closed)
                        report["unresolved"] += 1
            except Exception as e:  # noqa: BLE001 —— 对账失败保留原状态,计入 unresolved(上层 fail-closed)
                report["unresolved"] += 1
                report.setdefault("error_details", []).append({rec.order_id: str(e)})
        return report

    def reconcile_remote(self) -> list[dict]:
        """全量 open orders 里 tracker 不知道的远程单(P1B-06,告警用)。
        已知 = 所有 tracker 行的真实单号(不止 open 行,防 FILLED 行误报)。
        """
        known = self.tracker.all_exchange_order_ids()
        return [o for o in self.executor.get_open_orders() if o.get("id") and o["id"] not in known]

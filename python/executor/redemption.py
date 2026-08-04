"""P1A 结算→赎回骨架:赢家确认、持仓确认、eligibility、账本关闭、余额刷新。
真实链上 redeem 广播推迟(范围外);骨架期对 FILLED 持仓记账并刷新余额。"""
from __future__ import annotations

from executor.client import Executor
from executor.order_tracker import OrderTracker


class RedemptionService:
    def __init__(self, executor: Executor, tracker: OrderTracker):
        self.executor = executor
        self.tracker = tracker

    def _winner(self, condition_id: str, winner: str | None) -> str | None:
        if winner:
            return winner
        try:
            m = self.executor.client.get_market(condition_id)
            return m.get("winner") or m.get("winningTokenId") or m.get("winning_asset_id")
        except Exception:
            return None

    def redeem(self, condition_id: str, winner: str | None = None) -> dict:
        winner = self._winner(condition_id, winner)
        # 注:用 any_for_condition 而非 open_for_condition —— open_for_condition 只返回
        # SUBMITTED/OPEN/PARTIAL,FILLED 持仓查不到(会 no-op)。any_for_condition 含 FILLED。
        rec = self.tracker.any_for_condition(condition_id)
        if rec is None or rec.status not in ("FILLED", "PARTIAL"):
            # 查不到 FILLED 持仓:可能已处理或从未下过单 → no-op。
            return {"condition_id": condition_id, "winner": winner, "redeemed": False,
                    "balance": self.executor.get_balance()}
        # eligibility:持有的 token 必须是赢家 token(骨架期:rec.token_id == winner 或允许负风险双赢)
        eligible = (winner is None) or (rec.token_id == winner)
        if not eligible:
            return {"condition_id": condition_id, "winner": winner, "redeemed": False,
                    "reason": "holding token not winner", "balance": self.executor.get_balance()}
        try:
            self.tracker.update(rec.order_id, status="REDEEMED")
        except ValueError:
            # 已是终态(如重复 redeem)→ no-op
            pass
        return {"condition_id": condition_id, "winner": winner, "redeemed": True,
                "balance": self.executor.get_balance()}

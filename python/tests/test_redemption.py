import sys, pathlib, pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from executor.redemption import RedemptionService
from executor.client import Executor, FakeClobClient
from executor.order_tracker import OrderTracker
from executor.config import ExecutorConfig
from pathlib import Path


def _setup(tmp_path):
    cfg = ExecutorConfig(host="http://127.0.0.1:18080", chain_id=137, api_key="k", api_secret="s",
                         api_passphrase="p", signer_key="0x" + "1" * 64, funder="0xfunder",
                         signature_type="0", allow_real=False, db_path=tmp_path / "t.db",
                         sidecar_host="127.0.0.1", sidecar_port=8899)
    tracker = OrderTracker(cfg.db_path)
    fake = FakeClobClient(book=[("0.99", 500.0)], fill_policy="full")
    ex = Executor(cfg, client=fake)
    return RedemptionService(ex, tracker), ex, tracker


def test_redeem_marks_filled_position(tmp_path):
    red, ex, tracker = _setup(tmp_path)
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    tracker.update(rec.order_id, status="FILLED", filled_size=100.0, avg_price=0.99)
    out = red.redeem("c1", winner="t1")
    assert out["redeemed"] is True
    assert out["winner"] == "t1"
    assert tracker.get(rec.order_id).status == "REDEEMED"

def test_redeem_no_position_is_noop(tmp_path):
    red, ex, tracker = _setup(tmp_path)
    out = red.redeem("c-none", winner="t1")
    assert out["redeemed"] is False


# ---- Task 10 覆盖率补强:winner 回源、get_market 失败、非赢家持仓 ----

class _MarketClob(FakeClobClient):
    def __init__(self, *a, market=None, **kw):
        super().__init__(*a, **kw)
        self._market = market

    def get_market(self, condition_id):
        if self._market is None:
            raise RuntimeError("market lookup failed")
        return self._market


def _setup_market(tmp_path, market=None):
    cfg = ExecutorConfig(host="http://127.0.0.1:18080", chain_id=137, api_key="k", api_secret="s",
                         api_passphrase="p", signer_key="0x" + "1" * 64, funder="0xfunder",
                         signature_type="0", allow_real=False, db_path=tmp_path / "t.db",
                         sidecar_host="127.0.0.1", sidecar_port=8899)
    tracker = OrderTracker(cfg.db_path)
    ex = Executor(cfg, client=_MarketClob(book=[("0.99", 500.0)], market=market))
    return RedemptionService(ex, tracker), ex, tracker


def test_redeem_winner_from_market_fallback(tmp_path):
    # winner 未显式传入 → _winner 回源 client.get_market 取 {"winner": token}
    red, ex, tracker = _setup_market(tmp_path, market={"winner": "t1"})
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    tracker.update(rec.order_id, status="FILLED", filled_size=100.0, avg_price=0.99)
    out = red.redeem("c1")  # 不带 winner
    assert out["winner"] == "t1" and out["redeemed"] is True
    assert tracker.get(rec.order_id).status == "REDEEMED"


def test_redeem_market_lookup_failure_fallback(tmp_path):
    # get_market 抛异常 → _winner 返回 None;fail-closed:赢家未确认 → 不标 REDEEMED
    red, ex, tracker = _setup_market(tmp_path, market=None)
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    tracker.update(rec.order_id, status="FILLED", filled_size=100.0, avg_price=0.99)
    out = red.redeem("c1")
    assert out["redeemed"] is False
    assert out["reason"] == "winner unresolved"
    assert tracker.get(rec.order_id).status == "FILLED"  # 未被标 REDEEMED


def test_redeem_recoverable_after_winner_resolved(tmp_path):
    # 赢家一度查不到(fail-closed 拒绝)后,赢家确认再 redeem → 标 REDEEMED
    red, ex, tracker = _setup_market(tmp_path, market=None)
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    tracker.update(rec.order_id, status="FILLED", filled_size=100.0, avg_price=0.99)
    first = red.redeem("c1")
    assert first["redeemed"] is False and first["reason"] == "winner unresolved"
    assert tracker.get(rec.order_id).status == "FILLED"
    out = red.redeem("c1", winner="t1")  # 赢家确认 → 成功标 REDEEMED
    assert out["redeemed"] is True
    assert tracker.get(rec.order_id).status == "REDEEMED"


def test_redeem_not_winning_token_rejected(tmp_path):
    # 持仓 token 非赢家 → 拒绝赎回,保持 FILLED
    red, ex, tracker = _setup_market(tmp_path, market=None)
    rec = tracker.submit("c1", "t2", 100.0, 0.99, "FOK", 1700000000)
    tracker.update(rec.order_id, status="FILLED", filled_size=100.0, avg_price=0.99)
    out = red.redeem("c1", winner="t1")
    assert out["redeemed"] is False
    assert out["reason"] == "holding token not winner"
    assert tracker.get(rec.order_id).status == "FILLED"  # 未被标 REDEEMED

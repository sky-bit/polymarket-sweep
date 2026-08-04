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

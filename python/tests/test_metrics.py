import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from backtest import metrics

def test_pnl_stats():
    s = metrics.pnl_stats([10, 10, 10, -100])
    assert s["total_pnl"] == -70
    assert s["win_rate"] == 0.75
    assert abs(s["avg_win"] - 10) < 1e-9
    assert s["avg_loss"] == -100

def test_max_drawdown():
    assert metrics.max_drawdown([100, 120, 90, 95, 60, 110]) == 60  # 120->60

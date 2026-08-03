import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from backtest import signal_backtest as sb

def test_parse_window():
    assert sb.parse_window("btc-updown-5m-1785762900") == ("btc", 5, 1785762900)
    assert sb.parse_window("whatever") is None

def test_run_signal_backtest_deterministic(monkeypatch):
    # 一个市场:Down 赢(price=["0","1"]),Down token 价格最后 1min ≥ 阈值
    mk = {"slug": "btc-updown-5m-100", "outcomes": ["Up", "Down"],
          "outcomePrices": ["0", "1"], "clobTokenIds": ["t_up", "t_down"]}
    ph_up = [{"t": 340, "p": 0.40}, {"t": 399, "p": 0.45}]          # 60s & 0s before end
    ph_down = [{"t": 340, "p": 0.60}, {"t": 399, "p": 0.999}]       # Down ≥ 0.99 in last min
    monkeypatch.setattr(sb, "get_market_by_slug", lambda slug: mk)
    monkeypatch.setattr(sb, "get_prices_history",
        lambda asset, s, e, fidelity=1: ph_down if asset == "t_down" else ph_up)
    res = sb.run_signal_backtest(["btc-updown-5m-100"], threshold=0.99, entry_window_s=120)
    assert res["signal_fired"] == 1
    assert res["won"] == 1
    assert res["win_rate"] == 1.0

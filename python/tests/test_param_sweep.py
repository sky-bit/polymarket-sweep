import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from backtest import param_sweep as ps

def test_sweep_ranks_by_pnl(monkeypatch):
    calls = []
    def fake_rules(conn, rules):
        calls.append(rules)
        pnl = -rules.get("max_size_per_window", 0) * 0.01
        return {"ruled": {"total_pnl": pnl}, "baseline": {"total_pnl": 0.0}}
    monkeypatch.setattr(ps, "run_rules_backtest", fake_rules)
    res = ps.sweep(None, [{"max_size_per_window": 100}, {"max_size_per_window": 10}])
    assert res[0]["rules"]["max_size_per_window"] == 10  # -0.1 > -1.0

def test_write_toml(tmp_path):
    f = tmp_path / "strategy.toml"
    ps.write_toml({"max_size_per_window": 100, "entry_window_s": 5, "price_min": 0.99,
                   "daily_stop": 100.0, "cooldown_after_loss": 1, "only_5m": True,
                   "crypto_only": True}, f)
    txt = f.read_text()
    assert "max_size_per_window = 100" in txt and "price_min = 0.99" in txt
    assert "only_5m = true" in txt  # TOML 布尔必须小写

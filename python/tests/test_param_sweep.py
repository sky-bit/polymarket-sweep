import json
import sqlite3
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

def test_persist_results_inserts_top_n_rows():
    conn = sqlite3.connect(":memory:")
    results = [
        {"rules": {"a": 1}, "total_pnl": 100.0, "win_rate": 0.9, "max_drawdown": 50.0, "n_markets": 5},
        {"rules": {"a": 2}, "total_pnl": 200.0, "win_rate": 0.8, "max_drawdown": 30.0, "n_markets": 7},
        {"rules": {"a": 3}, "total_pnl": 300.0, "win_rate": 0.7, "max_drawdown": 20.0, "n_markets": 9},
    ]
    n = ps.persist_results(conn, results)
    assert n == 3
    assert conn.execute("SELECT COUNT(*) FROM backtest_results").fetchone()[0] == 3
    row = conn.execute(
        "SELECT params, total_pnl, win_rate, max_drawdown, n_markets, run_ts "
        "FROM backtest_results ORDER BY total_pnl DESC LIMIT 1").fetchone()
    assert json.loads(row[0]) == {"a": 3}
    assert (row[1], row[2], row[3], row[4]) == (300.0, 0.7, 20.0, 9)
    assert row[5] > 0  # run_ts 为当前 Unix 时间戳

def test_persist_results_limit_and_clear():
    conn = sqlite3.connect(":memory:")
    results = [
        {"rules": {"i": i}, "total_pnl": float(i), "win_rate": 0.5, "max_drawdown": 10.0, "n_markets": 1}
        for i in range(5)
    ]
    n = ps.persist_results(conn, results, limit=2)
    assert n == 2
    rows = conn.execute("SELECT total_pnl FROM backtest_results ORDER BY total_pnl DESC").fetchall()
    assert [r[0] for r in rows] == [4.0, 3.0]  # top-2
    # 再次写入会先清空旧行
    ps.persist_results(conn, results[:1], limit=2)
    assert conn.execute("SELECT COUNT(*) FROM backtest_results").fetchone()[0] == 1

def test_write_toml(tmp_path):
    f = tmp_path / "strategy.toml"
    ps.write_toml({"max_size_per_window": 100, "entry_window_s": 5, "price_min": 0.99,
                   "daily_stop": 100.0, "cooldown_after_loss": 1, "only_5m": True,
                   "crypto_only": True}, f)
    txt = f.read_text()
    assert "max_size_per_window = 100" in txt and "price_min = 0.99" in txt
    assert "only_5m = true" in txt  # TOML 布尔必须小写

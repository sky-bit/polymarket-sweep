import sys, pathlib, sqlite3
import pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from backtest import rules_backtest as rb

def _mk(conn):
    conn.executescript("""
    INSERT OR IGNORE INTO activity VALUES
     ('tx1','c_win','1785000000','TRADE','BUY',100.0,99.0,0.99,'a','0','Up','Bitcoin Up or Down - Aug 3, 1:00PM-1:05PM ET','btc-updown-5m-1785000000'),
     ('tx2','c_win','1785000300','REDEEM','',100.0,100.0,1.0,'a',NULL,NULL,NULL,NULL),
     ('tx3','c_lose','1785000600','TRADE','BUY',100.0,99.0,0.99,'a','1','Down','Bitcoin Up or Down - Aug 3, 1:05PM-1:10PM ET','btc-updown-5m-1785000600');
    """)
    conn.commit()

def test_baseline_win_rate():
    conn = sqlite3.connect(":memory:")
    rb.init(conn)
    _mk(conn)
    res = rb.run_rules_backtest(conn, {"crypto_only": True, "price_min": 0.0,
        "entry_window_s": 999, "max_size_per_window": 1e9, "daily_stop": 0.0,
        "cooldown_after_loss": 0, "only_5m": False})
    assert res["baseline"]["n_markets"] == 2
    assert res["baseline"]["win_rate"] == 0.5

def _rows(conn, rows):
    conn.executemany(
        "INSERT OR IGNORE INTO activity VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    conn.commit()

def _default_rules(**over):
    r = {"crypto_only": True, "price_min": 0.0, "entry_window_s": 999,
         "max_size_per_window": 1e9, "daily_stop": 0.0,
         "cooldown_after_loss": 0, "only_5m": False}
    r.update(over)
    return r

def test_entry_window_trim_empties_window():
    # 单窗口:唯一成交距窗口结束 300s,超过 entry_window_s=15 → 从 ruled 中剔除
    conn = sqlite3.connect(":memory:")
    rb.init(conn)
    _rows(conn, [
        ('t1', 'c_far', '1785000000', 'TRADE', 'BUY', 100.0, 99.0, 0.99, 'a',
         '0', 'Up', 'B', 'btc-updown-5m-1785000000'),
    ])
    res = rb.run_rules_backtest(conn, _default_rules(entry_window_s=15))
    assert res["n_markets"] == 1          # baseline 仍计入该窗口
    assert res["n_ruled_windows"] == 0    # 全部被 trim,ruled 为空
    assert res["ruled"]["total_pnl"] == 0.0
    assert res["ruled"]["win_rate"] == 0.0

def test_max_size_caps_shares():
    # max_size 语义 = SHARES 而非 USDC 名义额;且 PnL 折算分母 = FULL 窗口成本(trim 前)。
    # 同一窗口两笔成交(A 在 entry window 内保留,B 被 trim):
    #   A: 80 份/40 USDC @0.5,距窗口结束 50s(entry_window_s=60 → 保留)
    #   B: 20 份/10 USDC @0.5,距窗口结束 200s(→ 被 trim)
    # total_cost=50(trim 前), win_cost=40, win_shares=80, redeemed=60
    # cap=60 份 → capped_shares=60, avg_price=0.5, capped_notional=30
    # rpnl = 60/50*30 - 30 = 6.0
    # (buggy 用 trim 后 win_cost 折算:60/40*30-30=15,该断言可暴露 bug)
    conn = sqlite3.connect(":memory:")
    rb.init(conn)
    _rows(conn, [
        ('t1', 'c_cap', '1785000250', 'TRADE', 'BUY', 80.0, 40.0, 0.5, 'a',
         '0', 'Up', 'B', 'btc-updown-5m-1785000000'),
        ('t2', 'c_cap', '1785000100', 'TRADE', 'BUY', 20.0, 10.0, 0.5, 'a',
         '0', 'Up', 'B', 'btc-updown-5m-1785000000'),
        ('t3', 'c_cap', '1785000300', 'REDEEM', '', 0.0, 60.0, 1.0, 'a',
         None, None, None, None),
    ])
    res = rb.run_rules_backtest(conn, _default_rules(entry_window_s=60,
                                                     max_size_per_window=60))
    assert res["n_ruled_windows"] == 1
    assert res["ruled"]["total_pnl"] == pytest.approx(6.0)  # 60/50*30 - 30
    assert res["ruled"]["n_wins"] == 1

def test_daily_stop_skips_rest_of_day():
    # 窗口A 亏损击穿 daily_stop=200,同日后续的窗口B(本应盈利)不再处理
    conn = sqlite3.connect(":memory:")
    rb.init(conn)
    _rows(conn, [
        ('t1', 'c_a', '1785000000', 'TRADE', 'BUY', 300.0, 300.0, 0.99, 'a',
         '0', 'Up', 'B', 'btc-updown-5m-1785000000'),
        ('t2', 'c_b', '1785010000', 'TRADE', 'BUY', 100.0, 100.0, 0.99, 'a',
         '0', 'Up', 'B', 'btc-updown-5m-1785010000'),
        ('t3', 'c_b', '1785010300', 'REDEEM', '', 110.0, 110.0, 1.0, 'a',
         None, None, None, None),
    ])
    res = rb.run_rules_backtest(conn, _default_rules(daily_stop=200.0))
    assert res["n_markets"] == 2
    assert res["n_ruled_windows"] == 1     # 只有击穿日的亏损窗口计入
    assert res["ruled"]["total_pnl"] == pytest.approx(-300.0)
    assert res["ruled"]["n_wins"] == 0
    assert res["ruled"]["n_losses"] == 1

def test_cooldown_skips_next_window_allows_later():
    # 亏损窗口A 触发 cooldown=1(300s);B(300s 内)被跳过,C(之后)允许
    conn = sqlite3.connect(":memory:")
    rb.init(conn)
    _rows(conn, [
        ('t1', 'c_a', '1785000000', 'TRADE', 'BUY', 100.0, 100.0, 0.99, 'a',
         '0', 'Up', 'B', 'btc-updown-5m-1785000000'),
        ('t2', 'c_b', '1785000050', 'TRADE', 'BUY', 100.0, 100.0, 0.99, 'a',
         '0', 'Up', 'B', 'btc-updown-5m-1785000050'),
        ('t3', 'c_b', '1785000350', 'REDEEM', '', 110.0, 110.0, 1.0, 'a',
         None, None, None, None),
        ('t4', 'c_c', '1785000310', 'TRADE', 'BUY', 100.0, 100.0, 0.99, 'a',
         '0', 'Up', 'B', 'btc-updown-5m-1785000310'),
        ('t5', 'c_c', '1785000610', 'REDEEM', '', 110.0, 110.0, 1.0, 'a',
         None, None, None, None),
    ])
    res = rb.run_rules_backtest(conn, _default_rules(cooldown_after_loss=1))
    assert res["n_ruled_windows"] == 2       # A 和 C;B 被冷却跳过
    assert res["ruled"]["total_pnl"] == pytest.approx(-90.0)  # -100 + 10
    assert res["ruled"]["n_wins"] == 1
    assert res["ruled"]["n_losses"] == 1

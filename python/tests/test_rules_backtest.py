import sys, pathlib, sqlite3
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

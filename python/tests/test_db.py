import sqlite3, sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from data import db

def test_init_db_creates_tables():
    conn = db.connect()
    names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"activity", "markets", "backtest_results", "sim_fills", "sim_positions", "sim_pnl", "signals"} <= names

def test_activity_insert_idempotent():
    conn = db.connect()
    row = ("tx1", "cond1", 1785000000, "TRADE", "BUY", 100.0, 99.0, 0.99, "a", 0, "Up", "t", "s")
    conn.execute("INSERT OR IGNORE INTO activity VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", row)
    conn.execute("INSERT OR IGNORE INTO activity VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", row)
    n = conn.execute("SELECT COUNT(*) FROM activity WHERE txhash='tx1'").fetchone()[0]
    assert n == 1
    conn.execute("DELETE FROM activity WHERE txhash='tx1'")
    conn.commit()

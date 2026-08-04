import sqlite3
from pathlib import Path

DB_PATH = Path(__file__).resolve().parents[2] / "sweep.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS activity (
  txhash TEXT NOT NULL,
  condition_id TEXT NOT NULL,
  ts INTEGER NOT NULL,
  type TEXT NOT NULL,
  side TEXT,
  size REAL,
  usdc_size REAL,
  price REAL,
  asset TEXT,
  outcome_index INTEGER,
  outcome TEXT,
  title TEXT,
  slug TEXT,
  PRIMARY KEY (txhash, condition_id)
);
CREATE INDEX IF NOT EXISTS idx_activity_ts ON activity(ts);
CREATE INDEX IF NOT EXISTS idx_activity_cond ON activity(condition_id);

CREATE TABLE IF NOT EXISTS markets (
  condition_id TEXT PRIMARY KEY,
  slug TEXT,
  question TEXT,
  start_ts INTEGER,
  end_ts INTEGER,
  outcomes TEXT,
  outcome_prices TEXT,
  clob_token_ids TEXT,
  closed INTEGER DEFAULT 0,
  category TEXT
);

CREATE TABLE IF NOT EXISTS backtest_results (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  params TEXT NOT NULL,
  total_pnl REAL,
  win_rate REAL,
  max_drawdown REAL,
  n_markets INTEGER,
  run_ts INTEGER
);

CREATE TABLE IF NOT EXISTS sim_fills (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts INTEGER NOT NULL,
  condition_id TEXT,
  asset TEXT,
  side TEXT,
  size REAL,
  price REAL,
  outcome TEXT,
  window_end_ts INTEGER,
  underlying TEXT,
  minutes INTEGER
);

CREATE TABLE IF NOT EXISTS sim_positions (
  condition_id TEXT PRIMARY KEY,
  asset TEXT,
  side TEXT,
  size REAL,
  avg_price REAL,
  status TEXT,
  opened_ts INTEGER,
  resolved_ts INTEGER
);

CREATE TABLE IF NOT EXISTS sim_pnl (
  ts INTEGER PRIMARY KEY,
  realized REAL,
  equity REAL
);

CREATE TABLE IF NOT EXISTS signals (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts INTEGER,
  condition_id TEXT,
  asset TEXT,
  side TEXT,
  book_price REAL,
  chainlink_price REAL,
  reference_price REAL,
  decision TEXT,
  reason TEXT,
  underlying TEXT,
  minutes INTEGER
);

CREATE TABLE IF NOT EXISTS missed_windows (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  window_start_ts INTEGER,
  underlying TEXT,
  minutes INTEGER,
  reason TEXT,
  ts INTEGER,
  max_ask REAL DEFAULT 0,
  side TEXT DEFAULT '',
  post_end INTEGER DEFAULT 0
);
"""

def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    init_db()
    return conn

def init_db() -> None:
    with sqlite3.connect(DB_PATH) as conn:
        conn.executescript(SCHEMA)

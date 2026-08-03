// Task 10: Rust SQLite store.
//
// Writes fills / signals / positions into the shared `sweep.db` (SQLite, WAL).
// Table + column names are the Python<->Rust contract and match
// `python/data/db.py` exactly. The tables already exist (created by the Python
// side), so this module only writes rows — no schema-creation script here.

use anyhow::Result;
use rusqlite::Connection;
use std::path::Path;

#[derive(Debug, Clone)]
pub struct Fill {
    pub ts: i64,
    pub condition_id: String,
    pub asset: String,
    pub side: String,
    pub size: f64,
    pub price: f64,
    pub outcome: String,
    pub window_end_ts: i64,
}

pub struct Store {
    conn: Connection,
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let p = path.as_ref();
        let conn = Connection::open(p)?;
        // `PRAGMA journal_mode=WAL` fails on in-memory DBs ("Safety level may not
        // be changed inside a transaction"); only apply it to real file DBs. The
        // real sweep.db is already in WAL mode from the Python side.
        if p.to_string_lossy() != ":memory:" {
            conn.execute_batch("PRAGMA journal_mode=WAL;")?;
        }
        Ok(Self { conn })
    }

    pub fn insert_fill(&self, f: &Fill) -> Result<()> {
        self.conn.execute(
            "INSERT INTO sim_fills (ts, condition_id, asset, side, size, price, outcome, window_end_ts)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            rusqlite::params![f.ts, f.condition_id, f.asset, f.side, f.size, f.price, f.outcome, f.window_end_ts],
        )?;
        Ok(())
    }

    pub fn record_signal(&self, ts: i64, condition_id: &str, asset: &str, side: &str,
                         book_price: f64, chainlink_price: f64, reference_price: f64,
                         decision: &str, reason: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO signals (ts, condition_id, asset, side, book_price, chainlink_price, reference_price, decision, reason)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            rusqlite::params![ts, condition_id, asset, side, book_price, chainlink_price, reference_price, decision, reason],
        )?;
        Ok(())
    }

    pub fn record_pnl(&self, ts: i64, realized: f64, equity: f64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO sim_pnl (ts, realized, equity) VALUES (?1,?2,?3)",
            rusqlite::params![ts, realized, equity],
        )?;
        Ok(())
    }

    pub fn upsert_position(&self, condition_id: &str, asset: &str, side: &str, size: f64,
                           avg_price: f64, status: &str, opened_ts: i64, resolved_ts: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO sim_positions (condition_id, asset, side, size, avg_price, status, opened_ts, resolved_ts)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)
             ON CONFLICT(condition_id) DO UPDATE SET size=?4, avg_price=?5, status=?6, resolved_ts=?8",
            rusqlite::params![condition_id, asset, side, size, avg_price, status, opened_ts, resolved_ts],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // sim_fills is created by the Python side on the real sweep.db; an in-memory
    // DB starts empty, so the test creates the exact table it inserts into.
    const TEST_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS sim_fills (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      ts INTEGER NOT NULL,
      condition_id TEXT,
      asset TEXT,
      side TEXT,
      size REAL,
      price REAL,
      outcome TEXT,
      window_end_ts INTEGER
    );";

    #[test]
    fn roundtrip_fill() {
        let store = Store::open(":memory:").unwrap();
        store.conn.execute_batch(TEST_SCHEMA).unwrap();
        let f = Fill { ts: 1, condition_id: "c".into(), asset: "a".into(), side: "BUY".into(),
                       size: 10.0, price: 0.99, outcome: "Up".into(), window_end_ts: 300 };
        store.insert_fill(&f).unwrap();
        let n: i64 = store.conn.query_row("SELECT COUNT(*) FROM sim_fills", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 1);
    }

    // sim_pnl is the dashboard's equity curve (ts PK). Mirror the Python schema exactly.
    const PNL_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS sim_pnl (
      ts INTEGER PRIMARY KEY,
      realized REAL,
      equity REAL
    );";

    #[test]
    fn roundtrip_pnl() {
        let store = Store::open(":memory:").unwrap();
        store.conn.execute_batch(PNL_SCHEMA).unwrap();
        store.record_pnl(1000, 5.0, 10005.0).unwrap();
        store.record_pnl(1001, -3.0, 10002.0).unwrap();
        let (n, sum_realized, min_equity): (i64, f64, f64) = store.conn.query_row(
            "SELECT COUNT(*), COALESCE(SUM(realized),0), COALESCE(MIN(equity),0) FROM sim_pnl",
            [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).unwrap();
        assert_eq!(n, 2);
        assert!((sum_realized - 2.0).abs() < 1e-9);
        assert!((min_equity - 10002.0).abs() < 1e-9);
    }
}

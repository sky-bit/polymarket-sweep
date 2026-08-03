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

    // --- &Connection 级写入(供事务内复用;单写方法委托到它们,SQL 单一来源) ---

    pub fn insert_fill_conn(conn: &Connection, f: &Fill) -> Result<()> {
        conn.execute(
            "INSERT INTO sim_fills (ts, condition_id, asset, side, size, price, outcome, window_end_ts)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            rusqlite::params![f.ts, f.condition_id, f.asset, f.side, f.size, f.price, f.outcome, f.window_end_ts],
        )?;
        Ok(())
    }

    pub fn record_signal_conn(conn: &Connection, ts: i64, condition_id: &str, asset: &str, side: &str,
                              book_price: f64, chainlink_price: f64, reference_price: f64,
                              decision: &str, reason: &str) -> Result<()> {
        conn.execute(
            "INSERT INTO signals (ts, condition_id, asset, side, book_price, chainlink_price, reference_price, decision, reason)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            rusqlite::params![ts, condition_id, asset, side, book_price, chainlink_price, reference_price, decision, reason],
        )?;
        Ok(())
    }

    /// 写入一条结算 PnL 记录。同一秒可能有两笔结算落地(ts = PK),冲突时
    /// upsert:realized 累加(两笔都保留),equity 取最新一笔的余额。
    pub fn record_pnl_conn(conn: &Connection, ts: i64, realized: f64, equity: f64) -> Result<()> {
        conn.execute(
            "INSERT INTO sim_pnl (ts, realized, equity) VALUES (?1,?2,?3)
             ON CONFLICT(ts) DO UPDATE SET realized = sim_pnl.realized + ?2, equity = ?3",
            rusqlite::params![ts, realized, equity],
        )?;
        Ok(())
    }

    pub fn upsert_position_conn(conn: &Connection, condition_id: &str, asset: &str, side: &str, size: f64,
                                avg_price: f64, status: &str, opened_ts: i64, resolved_ts: i64) -> Result<()> {
        conn.execute(
            "INSERT INTO sim_positions (condition_id, asset, side, size, avg_price, status, opened_ts, resolved_ts)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)
             ON CONFLICT(condition_id) DO UPDATE SET size=?4, avg_price=?5, status=?6, resolved_ts=?8",
            rusqlite::params![condition_id, asset, side, size, avg_price, status, opened_ts, resolved_ts],
        )?;
        Ok(())
    }

    // --- &self 单写(委托到 &Connection 级,保证事务内外同一条 SQL) ---
    // 生产路径(bin)现经 transaction 原子写 conn 变体;这组单写接口按 brief 保留(供测试/调用方),
    // 与 conn 变体共享同一条 SQL。
    #[allow(dead_code)]
    pub fn insert_fill(&self, f: &Fill) -> Result<()> {
        Self::insert_fill_conn(&self.conn, f)
    }

    #[allow(dead_code)]
    pub fn record_signal(&self, ts: i64, condition_id: &str, asset: &str, side: &str,
                         book_price: f64, chainlink_price: f64, reference_price: f64,
                         decision: &str, reason: &str) -> Result<()> {
        Self::record_signal_conn(&self.conn, ts, condition_id, asset, side,
                                 book_price, chainlink_price, reference_price, decision, reason)
    }

    #[allow(dead_code)]
    pub fn record_pnl(&self, ts: i64, realized: f64, equity: f64) -> Result<()> {
        Self::record_pnl_conn(&self.conn, ts, realized, equity)
    }

    #[allow(dead_code)]
    pub fn upsert_position(&self, condition_id: &str, asset: &str, side: &str, size: f64,
                           avg_price: f64, status: &str, opened_ts: i64, resolved_ts: i64) -> Result<()> {
        Self::upsert_position_conn(&self.conn, condition_id, asset, side, size,
                                   avg_price, status, opened_ts, resolved_ts)
    }

    /// 原子事务:闭包内对同一连接的所有写入在一次 SQLite 事务中提交。
    /// `f` 返回 Err 时整体回滚(transaction drop → Rollback),不留半写状态。
    /// 主循环的 BUY(record_signal + insert_fill)与 SETTLE(record_pnl +
    /// record_signal + upsert_position)多写序列均经此提交。
    pub fn transaction<F>(&mut self, f: F) -> Result<()>
    where
        F: FnOnce(&Connection) -> Result<()>,
    {
        let tx = self.conn.unchecked_transaction()?;
        let result = f(&tx); // &Transaction 经 Deref 视为 &Connection
        if result.is_ok() {
            tx.commit()?;
        }
        result
    }

    /// 最近一次持久化的 equity(看板 equity 曲线的末点)。无记录时返回 None,
    /// 用于 PaperBroker 进程重启时以此续作起始现金(避免每次重置回 $10,000)。
    pub fn last_equity(&self) -> Result<Option<f64>> {
        match self.conn.query_row(
            "SELECT equity FROM sim_pnl ORDER BY ts DESC LIMIT 1",
            [], |r| r.get(0),
        ) {
            Ok(v) => Ok(Some(v)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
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
        // 同一秒两笔结算(ts=1001 冲突):realized 累加、equity 取最新,行数不增加。
        store.record_pnl(1001, -1.0, 10001.0).unwrap();
        let (n, sum_realized, min_equity): (i64, f64, f64) = store.conn.query_row(
            "SELECT COUNT(*), COALESCE(SUM(realized),0), COALESCE(MIN(equity),0) FROM sim_pnl",
            [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).unwrap();
        assert_eq!(n, 2); // 仍是 2 行:ts=1001 被 upsert 而非新增
        assert!((sum_realized - 1.0).abs() < 1e-9); // 5 + (-3) + (-1)
        assert!((min_equity - 10001.0).abs() < 1e-9); // equity 被最新值覆盖
    }

    #[test]
    fn transaction_commits_atomically() {
        let mut store = Store::open(":memory:").unwrap();
        store.conn.execute_batch(TEST_SCHEMA).unwrap();
        store.conn.execute_batch(PNL_SCHEMA).unwrap();
        let f = Fill { ts: 7, condition_id: "c".into(), asset: "a".into(), side: "BUY".into(),
                       size: 10.0, price: 0.99, outcome: "Up".into(), window_end_ts: 300 };
        store.transaction(|conn| {
            Store::insert_fill_conn(conn, &f)?;
            Store::record_pnl_conn(conn, 1000, 5.0, 10005.0)?;
            Ok(())
        }).unwrap();
        // 事务内两写均提交
        let n_fill: i64 = store.conn.query_row("SELECT COUNT(*) FROM sim_fills", [], |r| r.get(0)).unwrap();
        let n_pnl: i64 = store.conn.query_row("SELECT COUNT(*) FROM sim_pnl", [], |r| r.get(0)).unwrap();
        assert_eq!(n_fill, 1);
        assert_eq!(n_pnl, 1);
    }

    #[test]
    fn transaction_rolls_back_on_error() {
        let mut store = Store::open(":memory:").unwrap();
        store.conn.execute_batch(TEST_SCHEMA).unwrap();
        let f = Fill { ts: 7, condition_id: "c".into(), asset: "a".into(), side: "BUY".into(),
                       size: 10.0, price: 0.99, outcome: "Up".into(), window_end_ts: 300 };
        // 先插入一条成功,再报错 → 整个事务回滚,不留半写状态。
        let res = store.transaction(|conn| {
            Store::insert_fill_conn(conn, &f)?;
            Err(anyhow::anyhow!("boom"))
        });
        assert!(res.is_err());
        let n: i64 = store.conn.query_row("SELECT COUNT(*) FROM sim_fills", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 0, "failed transaction must roll back the earlier insert");
    }

    #[test]
    fn last_equity_none_then_latest() {
        let store = Store::open(":memory:").unwrap();
        store.conn.execute_batch(PNL_SCHEMA).unwrap();
        // 空表 -> None(起始回退 $10,000)
        assert!(store.last_equity().unwrap().is_none());
        store.record_pnl(1000, 5.0, 10005.0).unwrap();
        store.record_pnl(1002, -3.0, 10002.0).unwrap();
        // 非空 -> 取 ts 最大行的 equity(1002 -> 10002.0)
        assert_eq!(store.last_equity().unwrap(), Some(10002.0));
    }
}

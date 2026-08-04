// Task 10: Rust SQLite store.
//
// Writes fills / signals / positions into the shared `sweep.db` (SQLite, WAL).
// Table + column names are the Python<->Rust contract and match
// `python/data/db.py` exactly. Most tables already exist (created by the Python
// side), so this module only writes rows. The single exception is the small
// `risk_state` table (P0-03 restart recovery): the bot owns that migration and
// creates it idempotently in `Store::open`.

use anyhow::Result;
use rusqlite::Connection;
use std::path::Path;

/// A recovered OPEN position from `sim_positions` (P0-03 restart state).
/// `window_end_ts` is derived from the latest BUY fill for the same
/// condition_id (sim_fills.window_end_ts) — the settle-window deadline the
/// recovery needs to decide whether the position can still resolve live.
#[derive(Debug, Clone)]
pub struct OpenPosition {
    pub condition_id: String,
    pub asset: String,
    pub side: String,
    pub size: f64,
    pub avg_price: f64,
    pub opened_ts: i64,
    pub window_end_ts: i64,
}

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
        // P0-03: bot-owned migration for the small risk_state table (python does
        // not create it). Single-row (id=1) snapshot of the in-memory RiskState.
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS risk_state (
               id INTEGER PRIMARY KEY CHECK(id = 1),
               day INTEGER,
               daily_pnl REAL,
               cooldown_until INTEGER
             );",
        )?;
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

    /// 测试辅助:幂等创建 Python 侧拥有的四张表(sim_pnl / signals / sim_positions /
    /// sim_fills),供 main.rs 中依赖事务落库的测试(settle_orphan_commit)使用。
    /// 仅 #[cfg(test)] 编译;生产路径表已由 Python 侧在真实 sweep.db 建好。
    #[cfg(test)]
    pub fn create_python_tables(&self) -> Result<()> {
        self.conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS sim_pnl (
               ts INTEGER PRIMARY KEY, realized REAL, equity REAL
             );
             CREATE TABLE IF NOT EXISTS signals (
               ts INTEGER, condition_id TEXT, asset TEXT, side TEXT,
               book_price REAL, chainlink_price REAL, reference_price REAL,
               decision TEXT, reason TEXT
             );
             CREATE TABLE IF NOT EXISTS sim_positions (
               condition_id TEXT PRIMARY KEY, asset TEXT, side TEXT, size REAL,
               avg_price REAL, status TEXT, opened_ts INTEGER, resolved_ts INTEGER
             );
             CREATE TABLE IF NOT EXISTS sim_fills (
               id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL,
               condition_id TEXT, asset TEXT, side TEXT, size REAL, price REAL,
               outcome TEXT, window_end_ts INTEGER
             );",
        )?;
        Ok(())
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

    // --- P0-03 restart-state recovery: risk_state 快照 + OPEN 持仓 ---

    /// 持久化 RiskState 快照(单行 upsert,id=1)。事务内变体供 settle 原子提交使用;
    /// `&self` 变体供 kill-switch / 测试独立调用,共用同一条 SQL。
    pub fn save_risk_conn(conn: &Connection, day: i64, daily_pnl: f64, cooldown_until: i64) -> Result<()> {
        conn.execute(
            "INSERT INTO risk_state (id, day, daily_pnl, cooldown_until) VALUES (1, ?1, ?2, ?3)
             ON CONFLICT(id) DO UPDATE SET day = ?1, daily_pnl = ?2, cooldown_until = ?3",
            rusqlite::params![day, daily_pnl, cooldown_until],
        )?;
        Ok(())
    }

    pub fn save_risk(&self, day: i64, daily_pnl: f64, cooldown_until: i64) -> Result<()> {
        Self::save_risk_conn(&self.conn, day, daily_pnl, cooldown_until)
    }

    /// 读取 RiskState 快照。无记录(从未 save)→ Ok(None)(全新会话,非错误);
    /// 真正的 DB 错误 → Err(调用方据此 fail-closed)。
    pub fn load_risk(&self) -> Result<Option<(i64, f64, i64)>> {
        match self.conn.query_row(
            "SELECT day, daily_pnl, cooldown_until FROM risk_state WHERE id = 1",
            [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ) {
            Ok(v) => Ok(Some(v)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// 读取所有 status='OPEN' 的持仓(重启恢复用),并为每条补上窗口结束时刻:
    /// 从同 condition_id 最近一条 BUY fill 的 window_end_ts 推导(该列由 BUY 路径写入)。
    /// 无对应 fill 时 window_end_ts=0(调用方按"无法判定结算窗 → 保守处理")。
    pub fn load_open_positions(&self) -> Result<Vec<OpenPosition>> {
        let mut stmt = self.conn.prepare(
            "SELECT p.condition_id, p.asset, p.side, p.size, p.avg_price, p.opened_ts,
                    COALESCE((SELECT f.window_end_ts FROM sim_fills f
                              WHERE f.condition_id = p.condition_id AND f.side = 'BUY'
                              ORDER BY f.ts DESC LIMIT 1), 0) AS window_end_ts
             FROM sim_positions p
             WHERE p.status = 'OPEN'
             ORDER BY p.opened_ts ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(OpenPosition {
                condition_id: r.get(0)?,
                asset: r.get(1)?,
                side: r.get(2)?,
                size: r.get(3)?,
                avg_price: r.get(4)?,
                opened_ts: r.get(5)?,
                window_end_ts: r.get(6)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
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

    // --- P0-03: risk_state snapshot + OPEN position recovery ---

    // Store::open now creates the risk_state table itself (bot-owned migration),
    // so these tests need only the python-owned position/fill tables.

    const POSITIONS_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS sim_positions (
      condition_id TEXT PRIMARY KEY,
      asset TEXT, side TEXT, size REAL, avg_price REAL,
      status TEXT, opened_ts INTEGER, resolved_ts INTEGER
    );";

    #[test]
    fn risk_roundtrip_save_load() {
        // risk_state 单行快照:save 写入,load 读回;再次 save(同日更新)upsert 而非新增行。
        let store = Store::open(":memory:").unwrap();
        // 无记录 → Ok(None)(全新会话,非错误)。
        assert_eq!(store.load_risk().unwrap(), None);
        store.save_risk(12345, -50.0, 1300).unwrap();
        assert_eq!(store.load_risk().unwrap(), Some((12345, -50.0, 1300)));
        // 同 id 更新:day 跨日重置后重存,行数仍为 1。
        store.save_risk(12346, 10.0, 0).unwrap();
        assert_eq!(store.load_risk().unwrap(), Some((12346, 10.0, 0)));
        let n: i64 = store.conn.query_row("SELECT COUNT(*) FROM risk_state", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 1);
    }

    #[test]
    fn load_open_positions_only_open_with_fill_window_end() {
        let store = Store::open(":memory:").unwrap();
        store.conn.execute_batch(POSITIONS_SCHEMA).unwrap();
        store.conn.execute_batch(TEST_SCHEMA).unwrap(); // sim_fills
        // 两条 OPEN + 一条已结算(WON):只返回 OPEN,window_end_ts 取自最近 BUY fill。
        store.upsert_position("c_open_old", "tokA", "up", 100.0, 0.99, "OPEN", 100, 0).unwrap();
        store.upsert_position("c_open_new", "tokB", "down", 50.0, 0.90, "OPEN", 200, 0).unwrap();
        store.upsert_position("c_won", "tokC", "up", 10.0, 0.99, "WON", 300, 400).unwrap();
        store.insert_fill(&Fill { ts: 100, condition_id: "c_open_old".into(), asset: "tokA".into(),
            side: "BUY".into(), size: 100.0, price: 0.99, outcome: "up".into(), window_end_ts: 400 }).unwrap();
        store.insert_fill(&Fill { ts: 200, condition_id: "c_open_new".into(), asset: "tokB".into(),
            side: "BUY".into(), size: 50.0, price: 0.90, outcome: "down".into(), window_end_ts: 500 }).unwrap();

        let open = store.load_open_positions().unwrap();
        assert_eq!(open.len(), 2);
        let by_asset: std::collections::HashMap<String, &OpenPosition> =
            open.iter().map(|p| (p.asset.clone(), p)).collect();
        assert!(by_asset.contains_key("tokA") && by_asset.contains_key("tokB"));
        assert!(!by_asset.contains_key("tokC"));
        assert_eq!(by_asset["tokA"].window_end_ts, 400);
        assert_eq!(by_asset["tokB"].window_end_ts, 500);
        assert_eq!(by_asset["tokA"].opened_ts, 100);
    }
}

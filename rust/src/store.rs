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
use std::collections::HashMap;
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
    /// 产品维度:underlying + 窗口时长(看板按产品归集 fill)。
    pub underlying: String,
    pub minutes: i64,
}

/// 在决策时刻可见的 comeback 双边路径观测。该记录不表示交易意图；它覆盖赢家与输家，
/// 是后续构建条件胜率模型、检测数据缺口和回放影子决策的最小原始契约。
#[derive(Debug, Clone)]
pub struct ComebackObservation {
    pub window_end_ts: i64,
    pub underlying: String,
    pub condition_id: String,
    pub side: String,
    pub observed_ts: i64,
    pub best_bid: f64,
    pub best_ask: f64,
    pub cum_bid_depth: f64,
    pub cum_ask_depth: f64,
    pub anchor_price: Option<f64>,
    pub anchor_ts: Option<i64>,
    pub oracle_price: Option<f64>,
    pub oracle_ts: Option<i64>,
    pub seconds_to_end: i64,
    pub winner_p15_feature: Option<f64>,
    pub running_low: f64,
    pub rebound_bps: f64,
    pub direction: Option<String>,
    pub data_quality: String,
}

/// 旧 comeback 规则在同一观测上的影子结果。`legacy_candidate` 绝不表示下单授权。
#[derive(Debug, Clone)]
pub struct ComebackShadowDecision {
    pub observation_id: i64,
    pub window_end_ts: i64,
    pub underlying: String,
    pub side: String,
    pub strategy_version: String,
    pub price_extreme: bool,
    pub rebound_confirmed: bool,
    pub orderflow_confirmed: bool,
    pub direction_aligned: Option<bool>,
    pub legacy_candidate: bool,
    pub reason: String,
    pub decided_ts: i64,
}

/// 任意策略在决策时刻可见的可回放观测。features_json 只保存当时可用的特征，
/// 不得写入结算结果或未来价格。
#[derive(Debug, Clone)]
pub struct StrategyShadowObservation {
    pub strategy: String,
    pub window_end_ts: i64,
    pub underlying: String,
    pub condition_id: String,
    pub observed_ts: i64,
    pub up_ask: Option<f64>,
    pub down_ask: Option<f64>,
    pub reference_price: Option<f64>,
    pub observed_price: Option<f64>,
    pub data_quality: String,
    pub features_json: String,
}

/// 与影子观测关联的规则候选。candidate 表示旧规则会做什么，但不授权交易。
#[derive(Debug, Clone)]
pub struct StrategyShadowDecision {
    pub observation_id: i64,
    pub strategy: String,
    pub window_end_ts: i64,
    pub underlying: String,
    pub candidate: String,
    pub candidate_side: Option<String>,
    pub intended_price: Option<f64>,
    pub intended_usdc: Option<f64>,
    pub eligible: bool,
    pub reason: String,
    pub decided_ts: i64,
}

pub struct Store {
    pub conn: Connection,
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
        // 多产品 ledger:为共享表追加 underlying/minutes 列(仅当表已存在——共享表由 Python 侧建;
        // :memory: 测试库无这些表时跳过,由 create_python_tables 建全列)。PRAGMA 判列后幂等 ALTER。
        Self::migrate_legacy_columns(&conn)?;
        Self::migrate_comeback_dist_ts(&conn)?;
        // 看板 missed_windows(未成交窗口):bot-owned 表,与 risk_state 同模式建表。
        Self::create_missed_windows(&conn)?;
        Self::create_comeback_tables(&conn)?;
        // 红盟量化(hongmeng)独立引擎表:periods(期结算,阈值/均线数据源)+ threshold + trades(独立记账)。
        Self::create_hongmeng_tables(&conn)?;
        Self::create_strategy_shadow_tables(&conn)?;
        // 双策略:sim_pnl 加 strategy 列 + 自增 PK(同一秒 A/B 两笔结算不再冲突)。
        // 旧表 PK 是 ts(单策略),迁移为 id AUTOINCREMENT + strategy DEFAULT 'A'。
        Self::migrate_sim_pnl_dual_strategy(&conn)?;
        // 6 路矩阵:sim_positions PK 从 condition_id 单列迁移为 (condition_id, side),
        // 使各路买同一市场时各占一行(单列 PK 下后写覆盖前写致仓位丢失)。
        Self::migrate_sim_positions_composite_pk(&conn)?;
        Ok(Self { conn })
    }

    /// 表是否存在(sqlite_master 判定;供迁移 / 测试复用)。
    fn table_exists(conn: &Connection, name: &str) -> Result<bool> {
        let n: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1",
            [name], |r| r.get(0),
        )?;
        Ok(n > 0)
    }

    /// 为既有共享表追加产品维度列:sim_fills/signals 加 `underlying TEXT, minutes INTEGER`。
    /// SQLite **不支持** `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`(实测 bundled 3.45.0 报
    /// `near "EXISTS": syntax error`),故用 PRAGMA table_info 判列、仅缺失时 ALTER —— 幂等。
    /// 表不存在(测试 :memory: / 全新库,由 Python 建表)时跳过。
    /// 通用影子数据表:策略规则的输入、候选和结算标签与执行账本完全分离。
    fn create_strategy_shadow_tables(conn: &Connection) -> Result<()> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS strategy_shadow_observations (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               strategy TEXT NOT NULL,
               window_end_ts INTEGER NOT NULL,
               underlying TEXT NOT NULL,
               condition_id TEXT NOT NULL,
               observed_ts INTEGER NOT NULL,
               up_ask REAL,
               down_ask REAL,
               reference_price REAL,
               observed_price REAL,
               data_quality TEXT NOT NULL,
               features_json TEXT NOT NULL,
               final_side TEXT,
               resolved_ts INTEGER
             );
             CREATE INDEX IF NOT EXISTS idx_ssobs_window_strategy
               ON strategy_shadow_observations(strategy, window_end_ts, underlying, observed_ts);
             CREATE TABLE IF NOT EXISTS strategy_shadow_decisions (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               observation_id INTEGER NOT NULL,
               strategy TEXT NOT NULL,
               window_end_ts INTEGER NOT NULL,
               underlying TEXT NOT NULL,
               candidate TEXT NOT NULL,
               candidate_side TEXT,
               intended_price REAL,
               intended_usdc REAL,
               eligible INTEGER NOT NULL,
               reason TEXT NOT NULL,
               decided_ts INTEGER NOT NULL,
               final_side TEXT,
               resolved_ts INTEGER,
               FOREIGN KEY(observation_id) REFERENCES strategy_shadow_observations(id)
             );
             CREATE INDEX IF NOT EXISTS idx_ssdec_window_strategy
               ON strategy_shadow_decisions(strategy, window_end_ts, underlying, candidate);",
        )?;
        Ok(())
    }

    fn migrate_legacy_columns(conn: &Connection) -> Result<()> {
        for table in ["sim_fills", "signals"] {
            if !Self::table_exists(conn, table)? {
                continue;
            }
            let cols = Self::column_names(conn, table)?;
            if !cols.iter().any(|c| c == "underlying") {
                conn.execute_batch(&format!("ALTER TABLE {table} ADD COLUMN underlying TEXT;"))?;
            }
            if !cols.iter().any(|c| c == "minutes") {
                conn.execute_batch(&format!("ALTER TABLE {table} ADD COLUMN minutes INTEGER;"))?;
            }
        }
        Ok(())
    }

    /// comeback_dist 加 winner_lowest_ts 列(winner 最低价出现时刻)。幂等。
    fn migrate_comeback_dist_ts(conn: &Connection) -> Result<()> {
        if !Self::table_exists(conn, "comeback_dist")? {
            return Ok(());
        }
        let cols = Self::column_names(conn, "comeback_dist")?;
        if !cols.iter().any(|c| c == "winner_lowest_ts") {
            conn.execute_batch("ALTER TABLE comeback_dist ADD COLUMN winner_lowest_ts INTEGER;")?;
        }
        Ok(())
    }

    /// 表的列名(PRAGMA table_info),迁移 / 测试复用。
    fn column_names(conn: &Connection, table: &str) -> Result<Vec<String>> {
        let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(1))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// 双策略:sim_pnl 从单策略(ts PK)迁移为多策略(id AUTOINCREMENT PK + strategy 列)。
    /// 旧表 PK=ts → 同秒两笔结算会冲突;新表用自增 id,每笔结算独立一行,strategy 标记来源。
    /// 旧表无 strategy 列 → 重建为新 schema,历史行 strategy 默认 'A'。表不存在(测试 :memory:)
    /// 时跳过(create_python_tables 建新 schema)。幂等:已是新 schema 则不动。
    fn migrate_sim_pnl_dual_strategy(conn: &Connection) -> Result<()> {
        if !Self::table_exists(conn, "sim_pnl")? {
            return Ok(()); // 全新/测试库:由 create_python_tables 建新 schema
        }
        let cols = Self::column_names(conn, "sim_pnl")?;
        if cols.iter().any(|c| c == "strategy") && cols.iter().any(|c| c == "id") {
            return Ok(()); // 已迁移
        }
        // 重建:新 schema → 拷数据 → 替换。
        conn.execute_batch(
            "CREATE TABLE sim_pnl_new (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               ts INTEGER NOT NULL,
               realized REAL,
               equity REAL,
               strategy TEXT NOT NULL DEFAULT 'A'
             );
             INSERT INTO sim_pnl_new (ts, realized, equity, strategy)
               SELECT ts, realized, equity, 'A' FROM sim_pnl;
             DROP TABLE sim_pnl;
             ALTER TABLE sim_pnl_new RENAME TO sim_pnl;
             CREATE INDEX IF NOT EXISTS idx_sim_pnl_ts ON sim_pnl(ts);",
        )?;
        Ok(())
    }

    /// sim_positions 复合 PK 迁移:`condition_id` 单列 PK → `(condition_id, side)`。
    ///
    /// 6 路策略矩阵会买同一市场(同 condition_id,side 为各自 marker 如 CMA_T2/CMAS_T2)。
    /// 单列 PK 下后写覆盖前写 —— 实测 2 笔真实 fill 只剩 1 行 position 且数据串味
    /// (side=CMA_T2 但 size 是 CMAS 的),重启恢复 OPEN 仓位会漏掉其余各路致孤儿结算
    /// / 幂等错乱。复合 PK 让每路各占一行。SQLite 不能 ALTER PK,故重建表。
    fn migrate_sim_positions_composite_pk(conn: &Connection) -> Result<()> {
        if !Self::table_exists(conn, "sim_positions")? {
            return Ok(()); // 全新/测试库:建表时已是新 schema
        }
        // 已迁移判定:PK 含 2 列(pragma_table_info.pk > 0 的列数)。
        let pk_cols: i64 = conn.query_row(
            "SELECT COUNT(*) FROM pragma_table_info('sim_positions') WHERE pk > 0",
            [], |r| r.get(0),
        )?;
        if pk_cols >= 2 {
            return Ok(()); // 已是复合 PK
        }
        // 重建:新 schema → 拷数据(同 condition+side 去重取最后一行)→ 替换。
        conn.execute_batch(
            "CREATE TABLE sim_positions_new (
               condition_id TEXT NOT NULL,
               asset TEXT,
               side TEXT NOT NULL,
               size REAL,
               avg_price REAL,
               status TEXT,
               opened_ts INTEGER,
               resolved_ts INTEGER,
               PRIMARY KEY (condition_id, side)
             );
             INSERT OR REPLACE INTO sim_positions_new
               (condition_id, asset, side, size, avg_price, status, opened_ts, resolved_ts)
               SELECT condition_id, asset, COALESCE(side,''), size, avg_price, status, opened_ts, resolved_ts
               FROM sim_positions;
             DROP TABLE sim_positions;
             ALTER TABLE sim_positions_new RENAME TO sim_positions;",
        )?;
        Ok(())
    }

    /// 看板 missed_windows 表(bot-owned,幂等创建):每次滚动退役未成交窗口时记一行。
    /// 详情列:max_ask(favorite 峰值卖价)/ side(favorite 方向)/ post_end(是否结算滞后窗)。
    fn create_missed_windows(conn: &Connection) -> Result<()> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS missed_windows (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               window_start_ts INTEGER,
               underlying TEXT,
               minutes INTEGER,
               reason TEXT,
               ts INTEGER,
               max_ask REAL DEFAULT 0,
               side TEXT DEFAULT '',
               post_end INTEGER DEFAULT 0
             );",
        )?;
        // 老库幂等迁移:旧表无详情列 → ALTER 补上(新表已含,跳过)。
        let cols: Vec<String> = conn.prepare("PRAGMA table_info(missed_windows)")?
            .query_map([], |r| r.get::<_, String>(1))?
            .collect::<Result<_, _>>()?;
        if !cols.iter().any(|c| c == "max_ask") {
            conn.execute_batch(
                "ALTER TABLE missed_windows ADD COLUMN max_ask REAL DEFAULT 0;
                 ALTER TABLE missed_windows ADD COLUMN side TEXT DEFAULT '';
                 ALTER TABLE missed_windows ADD COLUMN post_end INTEGER DEFAULT 0;",
            )?;
        }
        Ok(())
    }

    /// comeback 策略两表(bot-owned,幂等创建):
    ///   comeback_dist:每期结算一行,永久累积(无上限),记录获胜方盘中最低 best_ask + 出现时刻;
    ///   comeback_threshold:每 underlying 一行,动态阈值缓存(最近 N 期第 15 百分位)。
    fn create_comeback_tables(conn: &Connection) -> Result<()> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS comeback_dist (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               window_end_ts INTEGER NOT NULL,
               underlying TEXT NOT NULL,
               winner_side TEXT NOT NULL,
               winner_lowest_ask REAL NOT NULL,
               winner_lowest_ts INTEGER,
               yes_final REAL,
               ts INTEGER
             );
             CREATE INDEX IF NOT EXISTS idx_cbd_underlying_end
               ON comeback_dist(underlying, window_end_ts);
             CREATE TABLE IF NOT EXISTS comeback_threshold (
               underlying TEXT PRIMARY KEY,
               percentile_15 REAL,
               sample_size INTEGER,
               updated_ts INTEGER
             );
             CREATE TABLE IF NOT EXISTS comeback_observations (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               window_end_ts INTEGER NOT NULL,
               underlying TEXT NOT NULL,
               condition_id TEXT NOT NULL,
               side TEXT NOT NULL,
               observed_ts INTEGER NOT NULL,
               best_bid REAL NOT NULL,
               best_ask REAL NOT NULL,
               cum_bid_depth REAL NOT NULL,
               cum_ask_depth REAL NOT NULL,
               anchor_price REAL,
               anchor_ts INTEGER,
               oracle_price REAL,
               oracle_ts INTEGER,
               seconds_to_end INTEGER NOT NULL,
               winner_p15_feature REAL,
               running_low REAL NOT NULL,
               rebound_bps REAL NOT NULL,
               direction TEXT,
               data_quality TEXT NOT NULL,
               final_side TEXT,
               resolved_ts INTEGER
             );
             CREATE INDEX IF NOT EXISTS idx_cbo_window_side_time
               ON comeback_observations(window_end_ts, underlying, side, observed_ts);
             CREATE TABLE IF NOT EXISTS comeback_shadow_decisions (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               observation_id INTEGER NOT NULL,
               window_end_ts INTEGER NOT NULL,
               underlying TEXT NOT NULL,
               side TEXT NOT NULL,
               strategy_version TEXT NOT NULL,
               price_extreme INTEGER NOT NULL,
               rebound_confirmed INTEGER NOT NULL,
               orderflow_confirmed INTEGER NOT NULL,
               direction_aligned INTEGER,
               legacy_candidate INTEGER NOT NULL,
               reason TEXT NOT NULL,
               decided_ts INTEGER NOT NULL,
               final_side TEXT,
               resolved_ts INTEGER,
               FOREIGN KEY(observation_id) REFERENCES comeback_observations(id)
             );
             CREATE INDEX IF NOT EXISTS idx_cbsd_window_version
               ON comeback_shadow_decisions(window_end_ts, underlying, strategy_version);",
        )?;
        Ok(())
    }

    /// 写入一次在决策时可见的双边盘口与 oracle 路径观测，并返回其不可变 ID。
    pub fn insert_comeback_observation(&self, o: &ComebackObservation) -> Result<i64> {
        self.conn.execute(
            "INSERT INTO comeback_observations (
               window_end_ts, underlying, condition_id, side, observed_ts,
               best_bid, best_ask, cum_bid_depth, cum_ask_depth,
               anchor_price, anchor_ts, oracle_price, oracle_ts, seconds_to_end,
               winner_p15_feature, running_low, rebound_bps, direction, data_quality
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)",
            rusqlite::params![
                o.window_end_ts, o.underlying, o.condition_id, o.side, o.observed_ts,
                o.best_bid, o.best_ask, o.cum_bid_depth, o.cum_ask_depth,
                o.anchor_price, o.anchor_ts, o.oracle_price, o.oracle_ts, o.seconds_to_end,
                o.winner_p15_feature, o.running_low, o.rebound_bps, o.direction, o.data_quality,
            ],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    /// 记录一个旧规则的影子结果。调用方不能从该函数取得可执行交易指令。
    pub fn insert_comeback_shadow_decision(&self, d: &ComebackShadowDecision) -> Result<()> {
        self.conn.execute(
            "INSERT INTO comeback_shadow_decisions (
               observation_id, window_end_ts, underlying, side, strategy_version,
               price_extreme, rebound_confirmed, orderflow_confirmed, direction_aligned,
               legacy_candidate, reason, decided_ts
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            rusqlite::params![
                d.observation_id, d.window_end_ts, d.underlying, d.side, d.strategy_version,
                d.price_extreme as i64, d.rebound_confirmed as i64, d.orderflow_confirmed as i64,
                d.direction_aligned.map(|v| v as i64), d.legacy_candidate as i64,
                d.reason, d.decided_ts,
            ],
        )?;
        Ok(())
    }

    /// 为一个已结算窗口的所有观测与影子决策写入最终标签。返回更新的观测行数。
    pub fn label_comeback_shadow_window(
        &self,
        underlying: &str,
        window_end_ts: i64,
        winner_side: &str,
        resolved_ts: i64,
    ) -> Result<usize> {
        let updated = self.conn.execute(
            "UPDATE comeback_observations
             SET final_side=?1, resolved_ts=?2
             WHERE underlying=?3 AND window_end_ts=?4 AND final_side IS NULL",
            rusqlite::params![winner_side, resolved_ts, underlying, window_end_ts],
        )?;
        self.conn.execute(
            "UPDATE comeback_shadow_decisions
             SET final_side=?1, resolved_ts=?2
             WHERE underlying=?3 AND window_end_ts=?4 AND final_side IS NULL",
            rusqlite::params![winner_side, resolved_ts, underlying, window_end_ts],
        )?;
        Ok(updated)
    }

    /// 写入通用策略影子观测，并返回不可变观测 ID。
    pub fn insert_strategy_shadow_observation(&self, o: &StrategyShadowObservation) -> Result<i64> {
        self.conn.execute(
            "INSERT INTO strategy_shadow_observations (
               strategy, window_end_ts, underlying, condition_id, observed_ts,
               up_ask, down_ask, reference_price, observed_price, data_quality, features_json
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            rusqlite::params![
                o.strategy, o.window_end_ts, o.underlying, o.condition_id, o.observed_ts,
                o.up_ask, o.down_ask, o.reference_price, o.observed_price, o.data_quality,
                o.features_json,
            ],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    /// 写入规则候选；eligible=true 仅表示旧规则满足自身条件，绝不表示交易授权。
    pub fn insert_strategy_shadow_decision(&self, d: &StrategyShadowDecision) -> Result<()> {
        self.conn.execute(
            "INSERT INTO strategy_shadow_decisions (
               observation_id, strategy, window_end_ts, underlying, candidate, candidate_side,
               intended_price, intended_usdc, eligible, reason, decided_ts
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            rusqlite::params![
                d.observation_id, d.strategy, d.window_end_ts, d.underlying, d.candidate,
                d.candidate_side, d.intended_price, d.intended_usdc, d.eligible as i64,
                d.reason, d.decided_ts,
            ],
        )?;
        Ok(())
    }

    /// 为某策略的已结算窗口回填赢家方向。返回更新的观测数。
    pub fn label_strategy_shadow_window(
        &self,
        strategy_prefix: &str,
        underlying: &str,
        window_end_ts: i64,
        winner_side: &str,
        resolved_ts: i64,
    ) -> Result<usize> {
        let like = format!("{strategy_prefix}%");
        let updated = self.conn.execute(
            "UPDATE strategy_shadow_observations
             SET final_side=?1, resolved_ts=?2
             WHERE strategy LIKE ?3 AND underlying=?4 AND window_end_ts=?5 AND final_side IS NULL",
            rusqlite::params![winner_side, resolved_ts, like, underlying, window_end_ts],
        )?;
        let like = format!("{strategy_prefix}%");
        self.conn.execute(
            "UPDATE strategy_shadow_decisions
             SET final_side=?1, resolved_ts=?2
             WHERE strategy LIKE ?3 AND underlying=?4 AND window_end_ts=?5 AND final_side IS NULL",
            rusqlite::params![winner_side, resolved_ts, like, underlying, window_end_ts],
        )?;
        Ok(updated)
    }

    /// 写入一条 comeback_dist 记录(每期结算后调用,永久累积)。
    /// winner_lowest_ts:winner 最低价出现时刻(epoch),用于统计最低价落在窗口哪个时间段。
    pub fn insert_comeback_dist(&self, window_end_ts: i64, underlying: &str, winner_side: &str,
                                winner_lowest_ask: f64, winner_lowest_ts: Option<i64>,
                                yes_final: f64, ts: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO comeback_dist (window_end_ts, underlying, winner_side, winner_lowest_ask, winner_lowest_ts, yes_final, ts)
             VALUES (?1,?2,?3,?4,?5,?6,?7)",
            rusqlite::params![window_end_ts, underlying, winner_side, winner_lowest_ask, winner_lowest_ts, yes_final, ts],
        )?;
        Ok(())
    }

    /// 读取某 underlying 最近 N 期(按 window_end_ts 升序)的 winner_lowest_ask。
    /// 样本不足 N 时返回全部;无记录返回空 vec。用于动态阈值 percentile_15 计算。
    ///
    /// 过滤 winner_lowest_ask > 0:某期该方向从未收到盘口(WSS 断连)时 settle 写 0.0,
    /// 0 落在 p15 最低端会拉低阈值(与 recorder.rs 旧注释"不致污染"矛盾,实测会污染;
    /// 见 H1)。0 行仍留 comeback_dist 供调优分析,但不参与阈值计算。
    pub fn recent_winner_lowests(&self, underlying: &str, window: i64) -> Result<Vec<f64>> {
        let mut stmt = self.conn.prepare(
            "SELECT winner_lowest_ask FROM comeback_dist
             WHERE underlying = ?1 AND winner_lowest_ask > 0
             ORDER BY window_end_ts DESC LIMIT ?2",
        )?;
        let rows = stmt.query_map(rusqlite::params![underlying, window], |r| r.get::<_, f64>(0))?;
        let mut out: Vec<f64> = rows.collect::<Result<_, _>>()?;
        out.reverse();
        Ok(out)
    }

    /// upsert 动态阈值缓存(每 underlying 一行)。
    pub fn upsert_comeback_threshold(&self, underlying: &str, percentile_15: f64,
                                     sample_size: i64, updated_ts: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO comeback_threshold (underlying, percentile_15, sample_size, updated_ts)
             VALUES (?1,?2,?3,?4)
             ON CONFLICT(underlying) DO UPDATE SET percentile_15=?2, sample_size=?3, updated_ts=?4",
            rusqlite::params![underlying, percentile_15, sample_size, updated_ts],
        )?;
        Ok(())
    }

    /// 读取某 underlying 的动态阈值缓存。无记录返回 None(冷启动)。
    pub fn load_comeback_threshold(&self, underlying: &str) -> Result<Option<(f64, i64)>> {
        match self.conn.query_row(
            "SELECT percentile_15, sample_size FROM comeback_threshold WHERE underlying = ?1",
            [underlying], |r| Ok((r.get(0)?, r.get(1)?)),
        ) {
            Ok(v) => Ok(Some(v)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    // ═══════════ 红盟量化(hongmeng)独立引擎表 ═══════════

    /// hongmeng_periods:每期结算一行(窗口 winner + 概率轨迹),阈值(P15 of winnerMinProb)
    /// 与策略三(动量均线,需 yes_open_prob 历史)的数据源。winner_min_prob 口径 = 红盟
    /// (每分钟粒度):winner=Yes 取 yes_min,winner=No 取 1-yes_max。
    /// hongmeng_threshold:每 underlying 一行(红盟口径 P15 ≈34-38%,非 comeback 的插值 p15)。
    /// hongmeng_trades:红盟 3 策略独立记账(RLD/RLT/RLM),不混入 sim_fills/signals。
    fn create_hongmeng_tables(conn: &Connection) -> Result<()> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS hongmeng_periods (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               window_end_ts INTEGER NOT NULL,
               underlying TEXT NOT NULL,
               winner_side TEXT NOT NULL,
               yes_open_prob REAL,
               yes_min REAL,
               yes_max REAL,
               winner_min_prob REAL NOT NULL,
               ts INTEGER
             );
             CREATE INDEX IF NOT EXISTS idx_hm_periods_uw
               ON hongmeng_periods(underlying, window_end_ts);
             CREATE TABLE IF NOT EXISTS hongmeng_threshold (
               underlying TEXT PRIMARY KEY,
               p15 REAL,
               sample_size INTEGER,
               updated_ts INTEGER
             );
             CREATE TABLE IF NOT EXISTS hongmeng_trades (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               ts INTEGER NOT NULL,
               underlying TEXT NOT NULL,
               marker TEXT NOT NULL,
               direction TEXT NOT NULL,
               entry_price REAL NOT NULL,
               bet_amount REAL NOT NULL,
               shares REAL NOT NULL,
               status TEXT NOT NULL DEFAULT 'OPEN',
               pnl REAL,
               window_end_ts INTEGER NOT NULL,
               condition_id TEXT DEFAULT '',
               order_id TEXT DEFAULT ''
             );
             CREATE INDEX IF NOT EXISTS idx_hm_trades_uw
               ON hongmeng_trades(underlying, window_end_ts);",
        )?;
        // 迁移:老库 hongmeng_trades 缺列 → ALTER 补上(新表已含,跳过)。
        // condition_id:孤儿结算直接 CLOB 解析;order_id(2026-08-11,GTC 挂单跟踪):
        // 结算前查 executor 状态,未成交挂单取消 + 标记 CANCELLED,防幻影结算。
        let cols: Vec<String> = conn
            .prepare("PRAGMA table_info(hongmeng_trades)")?
            .query_map([], |r| r.get::<_, String>(1))?
            .collect::<rusqlite::Result<_>>()?;
        if !cols.iter().any(|c| c == "condition_id") {
            conn.execute("ALTER TABLE hongmeng_trades ADD COLUMN condition_id TEXT DEFAULT ''", [])?;
        }
        if !cols.iter().any(|c| c == "order_id") {
            conn.execute("ALTER TABLE hongmeng_trades ADD COLUMN order_id TEXT DEFAULT ''", [])?;
        }
        Ok(())
    }

    /// 写一期 hongmeng 结算记录(每窗口结算后调用,永久累积)。
    pub fn insert_hongmeng_period(&self, window_end_ts: i64, underlying: &str, winner_side: &str,
                                  yes_open_prob: Option<f64>, yes_min: Option<f64>, yes_max: Option<f64>,
                                  winner_min_prob: f64, ts: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO hongmeng_periods (window_end_ts, underlying, winner_side, yes_open_prob, yes_min, yes_max, winner_min_prob, ts)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            rusqlite::params![window_end_ts, underlying, winner_side, yes_open_prob, yes_min, yes_max, winner_min_prob, ts],
        )?;
        Ok(())
    }

    /// 某 underlying 最近 N 期(升序)的 winner_min_prob(过滤 >0:窗口无盘口时写 0 不参与阈值)。
    pub fn recent_winner_min_probs(&self, underlying: &str, window: i64) -> Result<Vec<f64>> {
        let mut stmt = self.conn.prepare(
            "SELECT winner_min_prob FROM hongmeng_periods
             WHERE underlying = ?1 AND winner_min_prob > 0
             ORDER BY window_end_ts DESC LIMIT ?2",
        )?;
        let rows = stmt.query_map(rusqlite::params![underlying, window], |r| r.get::<_, f64>(0))?;
        let mut out: Vec<f64> = rows.collect::<Result<_, _>>()?;
        out.reverse();
        Ok(out)
    }

    /// 某 underlying 最近 N 期的 yes_open_prob(策略三动量均线的 MA 输入,升序)。
    pub fn recent_yes_open_probs(&self, underlying: &str, window: i64) -> Result<Vec<f64>> {
        let mut stmt = self.conn.prepare(
            "SELECT yes_open_prob FROM hongmeng_periods
             WHERE underlying = ?1 AND yes_open_prob IS NOT NULL
             ORDER BY window_end_ts DESC LIMIT ?2",
        )?;
        let rows = stmt.query_map(rusqlite::params![underlying, window], |r| r.get::<_, f64>(0))?;
        let mut out: Vec<f64> = rows.collect::<Result<_, _>>()?;
        out.reverse();
        Ok(out)
    }

    /// upsert 红盟阈值缓存(每 underlying 一行)。
    pub fn upsert_hongmeng_threshold(&self, underlying: &str, p15: f64,
                                     sample_size: i64, updated_ts: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO hongmeng_threshold (underlying, p15, sample_size, updated_ts)
             VALUES (?1,?2,?3,?4)
             ON CONFLICT(underlying) DO UPDATE SET p15=?2, sample_size=?3, updated_ts=?4",
            rusqlite::params![underlying, p15, sample_size, updated_ts],
        )?;
        Ok(())
    }

    /// 读红盟阈值。无记录返回 None(冷启动)。
    pub fn load_hongmeng_threshold(&self, underlying: &str) -> Result<Option<(f64, i64)>> {
        match self.conn.query_row(
            "SELECT p15, sample_size FROM hongmeng_threshold WHERE underlying = ?1",
            [underlying], |r| Ok((r.get(0)?, r.get(1)?)),
        ) {
            Ok(v) => Ok(Some(v)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// 红盟成交写入(hongmeng_trades,独立记账)。
    pub fn insert_hongmeng_trade(&self, ts: i64, underlying: &str, marker: &str, direction: &str,
                                 entry_price: f64, bet_amount: f64, shares: f64, window_end_ts: i64,
                                 condition_id: &str, order_id: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO hongmeng_trades (ts, underlying, marker, direction, entry_price, bet_amount, shares, status, window_end_ts, condition_id, order_id)
             VALUES (?1,?2,?3,?4,?5,?6,?7,'OPEN',?8,?9,?10)",
            rusqlite::params![ts, underlying, marker, direction, entry_price, bet_amount, shares, window_end_ts, condition_id, order_id],
        )?;
        Ok(())
    }

    /// 窗口内带 order_id 的 OPEN 挂单(GTC resting,结算前核对 executor 状态用)。
    pub fn pending_hongmeng_trades(&self, window_end_ts: i64, underlying: &str)
                                   -> Result<Vec<(i64, String)>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, order_id FROM hongmeng_trades
             WHERE window_end_ts=?1 AND underlying=?2 AND status='OPEN' AND order_id <> ''",
        )?;
        let rows = stmt.query_map(rusqlite::params![window_end_ts, underlying], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>().map_err(Into::into)
    }

    /// 标记挂单未成交 → CANCELLED(PnL=0,不计入结算/日停)。
    pub fn cancel_hongmeng_trade(&self, id: i64) -> Result<()> {
        self.conn.execute(
            "UPDATE hongmeng_trades SET status='CANCELLED', pnl=0 WHERE id=?1",
            rusqlite::params![id],
        )?;
        Ok(())
    }

    /// GTC 挂单成交后按实际成交更新(部分成交/成交价≠限价时结算才准确)。
    pub fn update_hongmeng_fill(&self, id: i64, entry_price: f64, bet_amount: f64, shares: f64) -> Result<()> {
        self.conn.execute(
            "UPDATE hongmeng_trades SET entry_price=?1, bet_amount=?2, shares=?3 WHERE id=?4",
            rusqlite::params![entry_price, bet_amount, shares, id],
        )?;
        Ok(())
    }

    /// 中途止盈卖出(2026-08-11):标记 SOLD + 记净 PnL(卖出所得-成本)。结算时跳过 SOLD。
    pub fn sold_hongmeng_trade(&self, id: i64, net_pnl: f64) -> Result<()> {
        self.conn.execute(
            "UPDATE hongmeng_trades SET status='SOLD', pnl=?1 WHERE id=?2",
            rusqlite::params![net_pnl, id],
        )?;
        Ok(())
    }

    /// 持仓的 order_id(止盈成本处理用:有 order_id=resting 挂单成交,成本未扣需补;
    /// 空=立即成交,borker 已扣成本)。
    pub fn trade_order_id(&self, id: i64) -> Result<Option<String>> {
        let oid: Option<String> = self.conn.query_row(
            "SELECT order_id FROM hongmeng_trades WHERE id=?1", [id],
            |r| r.get(0),
        ).unwrap_or(None);
        Ok(oid.filter(|s| !s.is_empty()))
    }

    /// 某窗口的 OPEN 红盟成交(结算用,恢复时也读)。
    pub fn open_hongmeng_trades(&self, window_end_ts: i64, underlying: &str) -> Result<Vec<(i64, String, String, f64, f64, f64, String)>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, marker, direction, entry_price, bet_amount, shares, condition_id FROM hongmeng_trades
             WHERE window_end_ts = ?1 AND underlying = ?2 AND status = 'OPEN'",
        )?;
        let rows = stmt.query_map(rusqlite::params![window_end_ts, underlying],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?,
                    r.get::<_, f64>(3)?, r.get::<_, f64>(4)?, r.get::<_, f64>(5)?,
                    r.get::<_, String>(6)?)))?;
        let mut out = Vec::new();
        for row in rows { out.push(row?); }
        Ok(out)
    }

    /// 某标的所有 OPEN 红盟成交的已承诺名义金额（含 resting GTC），用于入场前风险上限。
    pub fn open_hongmeng_notional_for_underlying(&self, underlying: &str) -> Result<f64> {
        let value: Option<f64> = self.conn.query_row(
            "SELECT SUM(bet_amount) FROM hongmeng_trades WHERE status='OPEN' AND underlying=?1",
            rusqlite::params![underlying], |r| r.get(0),
        )?;
        Ok(value.unwrap_or(0.0))
    }

    /// 全部 OPEN 红盟成交的已承诺名义金额（含 resting GTC），用于总组合风险上限。
    pub fn open_hongmeng_notional_total(&self) -> Result<f64> {
        let value: Option<f64> = self.conn.query_row(
            "SELECT SUM(bet_amount) FROM hongmeng_trades WHERE status='OPEN'",
            [], |r| r.get(0),
        )?;
        Ok(value.unwrap_or(0.0))
    }

    /// 结算某窗口红盟成交:winner_side 匹配 direction → WON(pnl=shares×(1-entry)),
    /// 否则 LOST(pnl=-bet_amount)。返回 (笔数, 已实现盈亏)。
    pub fn settle_hongmeng_window(&self, window_end_ts: i64, underlying: &str, winner_side: &str) -> Result<(usize, f64)> {
        let open = self.open_hongmeng_trades(window_end_ts, underlying)?;
        let n = open.len();
        let mut realized = 0.0;
        for (id, _m, dir, entry, bet, shares, _cond) in open {
            let (status, pnl) = if dir == winner_side {
                let p = shares * (1.0 - entry);
                ("WON", p)
            } else {
                ("LOST", -bet)
            };
            self.conn.execute(
                "UPDATE hongmeng_trades SET status=?1, pnl=?2 WHERE id=?3",
                rusqlite::params![status, pnl, id],
            )?;
            realized += pnl;
        }
        Ok((n, realized))
    }

    /// 孤儿结算:所有 status='OPEN' 且窗口已过期(cutoff)的红盟成交,按 (window_end_ts, underlying) 分组。
    /// 引擎错过 MarketResolved(重启/断连)时窗口不会触发 settle_hongmeng_window,成交卡 OPEN。
    pub fn stale_hongmeng_trades(
        &self,
        cutoff: i64,
    ) -> Result<Vec<(i64, String, Vec<(i64, String, String, f64, f64, f64, String)>)>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, window_end_ts, underlying, marker, direction, entry_price, bet_amount, shares, condition_id
             FROM hongmeng_trades WHERE status='OPEN' AND window_end_ts < ?1 ORDER BY window_end_ts",
        )?;
        let rows = stmt.query_map(rusqlite::params![cutoff], |r| Ok((
            r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?,
            r.get::<_, String>(3)?, r.get::<_, String>(4)?,
            r.get::<_, f64>(5)?, r.get::<_, f64>(6)?, r.get::<_, f64>(7)?,
            r.get::<_, String>(8)?,
        )))?;
        let mut groups: HashMap<(i64, String), Vec<(i64, String, String, f64, f64, f64, String)>> = HashMap::new();
        for row in rows {
            let (id, we, u, m, d, e, b, s, cond) = row?;
            groups.entry((we, u)).or_default().push((id, m, d, e, b, s, cond));
        }
        let mut out: Vec<(i64, String, Vec<(i64, String, String, f64, f64, f64, String)>)> =
            groups.into_iter().map(|((we, u), v)| (we, u, v)).collect();
        out.sort_by_key(|(we, _, _)| *we);
        Ok(out)
    }

    /// 某 (underlying, window) 的 5m 市场 condition_id(从 sim_fills 找,孤儿结算 CLOB 解析用)。
    /// 无记录(该窗口无人成交)→ None,调用方回退 REFUND。
    pub fn condition_for_window(&self, underlying: &str, window_end_ts: i64) -> Result<Option<String>> {
        match self.conn.query_row(
            "SELECT condition_id FROM sim_fills WHERE underlying=?1 AND window_end_ts=?2 LIMIT 1",
            rusqlite::params![underlying, window_end_ts],
            |r| r.get::<_, String>(0),
        ) {
            Ok(c) => Ok(Some(c)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// 孤儿结算:过期且未结算的 T4/F4 成交(4h 引擎错过 MarketResolved 的窗口)。
    /// 按 (window_end_ts, underlying) 分组,每笔 (condition_id, asset, marker, size, price, outcome)。
    /// 未结算判定:signals 无该 (condition_id, asset) 的 WON/LOST/REFUND(结算会写这些)。
    pub fn stale_fourh_fills(
        &self,
        cutoff: i64,
    ) -> Result<Vec<(i64, String, Vec<(String, String, String, f64, f64, String)>)>> {
        let mut stmt = self.conn.prepare(
            "SELECT f.window_end_ts, f.underlying, f.condition_id, f.asset, f.side, f.size, f.price, f.outcome
             FROM sim_fills f
             WHERE (f.side LIKE 'T4%' OR f.side LIKE 'F4%')
               AND f.window_end_ts < ?1
               AND NOT EXISTS (
                 SELECT 1 FROM signals s
                 WHERE s.condition_id = f.condition_id AND s.asset = f.asset
                   AND s.decision IN ('WON','LOST','REFUND')
               )
             ORDER BY f.window_end_ts",
        )?;
        let rows = stmt.query_map(rusqlite::params![cutoff], |r| Ok((
            r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?,
            r.get::<_, String>(3)?, r.get::<_, String>(4)?,
            r.get::<_, f64>(5)?, r.get::<_, f64>(6)?, r.get::<_, String>(7)?,
        )))?;
        let mut groups: HashMap<(i64, String), Vec<(String, String, String, f64, f64, String)>> = HashMap::new();
        for row in rows {
            let (we, u, cond, asset, marker, size, price, outcome) = row?;
            groups.entry((we, u)).or_default().push((cond, asset, marker, size, price, outcome));
        }
        let mut out: Vec<(i64, String, Vec<(String, String, String, f64, f64, String)>)> =
            groups.into_iter().map(|((we, u), v)| (we, u, v)).collect();
        out.sort_by_key(|(we, _, _)| *we);
        Ok(out)
    }

    /// 孤儿结算回退:找不到 condition 时把 OPEN 成交标记 REFUND(pnl=0),退回成本(Σbet)。
    /// 返回 (笔数, 退回成本)——调用方须把成本回补 hm_pb.cash。
    pub fn refund_hongmeng_trades(&self, window_end_ts: i64, underlying: &str) -> Result<(usize, f64)> {
        let open = self.open_hongmeng_trades(window_end_ts, underlying)?;
        let n = open.len();
        let mut cost = 0.0;
        for (id, _m, _d, _e, bet, _s, _cond) in open {
            cost += bet;
            self.conn.execute(
                "UPDATE hongmeng_trades SET status='REFUND', pnl=0 WHERE id=?1",
                rusqlite::params![id],
            )?;
        }
        Ok((n, cost))
    }

    /// 读取今日 sim_fills 中 side 以 "CM" 开头的(comeback 双策略触发记录:
    /// CMA_T* 策略 A / CMB_T* 策略 B),返回 (window_end_ts, underlying, side)
    /// 用于恢复幂等集。调用方按 side 前缀(CMA_/CMB_)路由到 cb_trig_a / cb_trig_b。
    ///
    /// 去掉了原 LIMIT 100(实测单日可达 300+ 触发,截断会丢 combo 致重启重复下单;
    /// 见 #2)。用 DISTINCT 去重同一 (window_end,underlying,side) 的多行,无上限。
    /// 注:sim_fills 表由 Python 侧在真实 sweep.db 建好;全新/空库调用前应建表。
    pub fn recent_comeback_fills_today(&self) -> Result<Vec<(i64, String, String)>> {
        // sim_fills 表可能不存在(:memory: 测试 / 全新库)。表不存在时返回空 vec,
        // 调用方据此安全跳过(冷启动无历史触发记录)。
        if !Self::table_exists(&self.conn, "sim_fills")? {
            return Ok(Vec::new());
        }
        let mut stmt = self.conn.prepare(
            "SELECT DISTINCT window_end_ts, underlying, side FROM sim_fills
             WHERE side LIKE 'CM%' OR side LIKE 'CD%' ORDER BY window_end_ts DESC",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        let mut out = Vec::new();
        for row in rows { out.push(row?); }
        Ok(out)
    }

    // --- &Connection 级写入(供事务内复用;单写方法委托到它们,SQL 单一来源) ---

    pub fn insert_fill_conn(conn: &Connection, f: &Fill) -> Result<()> {
        conn.execute(
            "INSERT INTO sim_fills (ts, condition_id, asset, side, size, price, outcome, window_end_ts, underlying, minutes)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            rusqlite::params![f.ts, f.condition_id, f.asset, f.side, f.size, f.price, f.outcome,
                              f.window_end_ts, f.underlying, f.minutes],
        )?;
        Ok(())
    }

    pub fn record_signal_conn(conn: &Connection, ts: i64, condition_id: &str, asset: &str, side: &str,
                              book_price: f64, chainlink_price: f64, reference_price: f64,
                              decision: &str, reason: &str, underlying: &str, minutes: i64) -> Result<()> {
        conn.execute(
            "INSERT INTO signals (ts, condition_id, asset, side, book_price, chainlink_price, reference_price, decision, reason, underlying, minutes)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            rusqlite::params![ts, condition_id, asset, side, book_price, chainlink_price, reference_price,
                              decision, reason, underlying, minutes],
        )?;
        Ok(())
    }

    /// 写入一条结算 PnL 记录(双策略:每笔独立一行,自增 id PK;strategy="A"/"B")。
    /// 旧表(ts PK + ON CONFLICT upsert)已在 Store::open 迁移为自增 id + strategy 列;
    /// 新 schema 用 plain INSERT,同秒 A/B 两笔不再冲突。
    pub fn record_pnl_conn(conn: &Connection, ts: i64, realized: f64, equity: f64, strategy: &str) -> Result<()> {
        conn.execute(
            "INSERT INTO sim_pnl (ts, realized, equity, strategy) VALUES (?1,?2,?3,?4)",
            rusqlite::params![ts, realized, equity, strategy],
        )?;
        Ok(())
    }

    pub fn upsert_position_conn(conn: &Connection, condition_id: &str, asset: &str, side: &str, size: f64,
                                avg_price: f64, status: &str, opened_ts: i64, resolved_ts: i64) -> Result<()> {
        // PK 是 (condition_id, side) 复合键(见 migrate_sim_positions_composite_pk):
        // 6 路矩阵买同一市场时各路 side(marker)不同 → 各占一行,互不覆盖。
        conn.execute(
            "INSERT INTO sim_positions (condition_id, asset, side, size, avg_price, status, opened_ts, resolved_ts)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)
             ON CONFLICT(condition_id, side) DO UPDATE SET size=?4, avg_price=?5, status=?6, resolved_ts=?8",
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
                         decision: &str, reason: &str, underlying: &str, minutes: i64) -> Result<()> {
        Self::record_signal_conn(&self.conn, ts, condition_id, asset, side,
                                 book_price, chainlink_price, reference_price, decision, reason, underlying, minutes)
    }

    #[allow(dead_code)]
    pub fn record_pnl(&self, ts: i64, realized: f64, equity: f64, strategy: &str) -> Result<()> {
        Self::record_pnl_conn(&self.conn, ts, realized, equity, strategy)
    }

    /// 记录一个未成交窗口(看板统计漏单)。调用方负责去重(每 window_start_ts+underlying 一行)。
    /// `ts` 为记录时刻(当前墙钟);`window_start_ts` 是窗口起始桶。
    pub fn record_missed_window(&self, window_start_ts: i64, underlying: &str, minutes: i64,
                                reason: &str, max_ask: f64, side: &str, post_end: bool,
                                ts: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO missed_windows (window_start_ts, underlying, minutes, reason, ts, max_ask, side, post_end)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            rusqlite::params![window_start_ts, underlying, minutes, reason, ts, max_ask, side,
                              post_end as i64],
        )?;
        Ok(())
    }

    /// 读取全部未成交窗口记录(看板/测试用),按插入顺序返回 (window_start_ts, underlying, minutes, reason, ts)。
    pub fn missed_windows(&self) -> Result<Vec<(i64, String, i64, String, i64)>> {
        let mut stmt = self.conn.prepare(
            "SELECT window_start_ts, underlying, minutes, reason, ts FROM missed_windows ORDER BY id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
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
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               ts INTEGER NOT NULL, realized REAL, equity REAL,
               strategy TEXT NOT NULL DEFAULT 'A'
             );
             CREATE TABLE IF NOT EXISTS signals (
               ts INTEGER, condition_id TEXT, asset TEXT, side TEXT,
               book_price REAL, chainlink_price REAL, reference_price REAL,
               decision TEXT, reason TEXT, underlying TEXT, minutes INTEGER
             );
             CREATE TABLE IF NOT EXISTS sim_positions (
               condition_id TEXT NOT NULL, asset TEXT, side TEXT NOT NULL, size REAL,
               avg_price REAL, status TEXT, opened_ts INTEGER, resolved_ts INTEGER,
               PRIMARY KEY (condition_id, side)
             );
             CREATE TABLE IF NOT EXISTS sim_fills (
               id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL,
               condition_id TEXT, asset TEXT, side TEXT, size REAL, price REAL,
               outcome TEXT, window_end_ts INTEGER, underlying TEXT, minutes INTEGER
             );",
        )?;
        Ok(())
    }

    /// 最近一次持久化的 equity(看板 equity 曲线的末点)。无记录时返回 None,
    /// 用于 PaperBroker 进程重启时以此续作起始现金(避免每次重置回 $10,000)。
    /// 双策略下同秒可能两行,取 id 最大(最后插入)的那行。
    pub fn last_equity(&self) -> Result<Option<f64>> {
        match self.conn.query_row(
            "SELECT equity FROM sim_pnl ORDER BY id DESC LIMIT 1",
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
    /// 从同 condition_id 最近一条 fill 的 window_end_ts 推导。
    /// 兼容扫尾(side='BUY')与 comeback(side LIKE 'CM%')两种 fill marker ——
    /// 旧版只查 side='BUY' 致 comeback OPEN 仓位 window_end_ts=0 走孤儿结算(见 F5)。
    /// 无对应 fill 时 window_end_ts=0(调用方按"无法判定结算窗 → 保守处理")。
    pub fn load_open_positions(&self) -> Result<Vec<OpenPosition>> {
        let mut stmt = self.conn.prepare(
            "SELECT p.condition_id, p.asset, p.side, p.size, p.avg_price, p.opened_ts,
                    COALESCE((SELECT f.window_end_ts FROM sim_fills f
                              WHERE f.condition_id = p.condition_id
                                AND (f.side = 'BUY' OR f.side LIKE 'CM%' OR f.side LIKE 'CD%')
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
      window_end_ts INTEGER,
      underlying TEXT,
      minutes INTEGER
    );";

    fn fill() -> Fill {
        Fill { ts: 1, condition_id: "c".into(), asset: "a".into(), side: "BUY".into(),
               size: 10.0, price: 0.99, outcome: "Up".into(), window_end_ts: 300,
               underlying: "btc".into(), minutes: 5 }
    }

    #[test]
    fn roundtrip_fill() {
        let store = Store::open(":memory:").unwrap();
        store.conn.execute_batch(TEST_SCHEMA).unwrap();
        let f = fill();
        store.insert_fill(&f).unwrap();
        let n: i64 = store.conn.query_row("SELECT COUNT(*) FROM sim_fills", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 1);
    }

    #[test]
    fn roundtrip_fill_writes_underlying_minutes() {
        let store = Store::open(":memory:").unwrap();
        store.conn.execute_batch(TEST_SCHEMA).unwrap();
        let f = Fill { ts: 2, condition_id: "c2".into(), asset: "doge_tok".into(), side: "BUY".into(),
                       size: 100.0, price: 0.999, outcome: "Up".into(), window_end_ts: 600,
                       underlying: "doge".into(), minutes: 5 };
        store.insert_fill(&f).unwrap();
        let (u, m): (String, i64) = store.conn.query_row(
            "SELECT underlying, minutes FROM sim_fills", [], |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap();
        assert_eq!(u, "doge");
        assert_eq!(m, 5);
    }

    // sim_pnl: 双策略 schema(id AUTOINCREMENT PK + strategy 列),与 Store::open 迁移后一致。
    const PNL_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS sim_pnl (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      ts INTEGER NOT NULL,
      realized REAL,
      equity REAL,
      strategy TEXT NOT NULL DEFAULT 'A'
    );";

    #[test]
    #[test]
    fn stale_hongmeng_trades_groups_and_refund_returns_cost() {
        let store = Store::open(":memory:").unwrap();
        // 两笔过期窗口(we=1000)+ 一笔未过期(we=5000)。
        store.insert_hongmeng_trade(100, "btc", "RLD", "No", 0.10, 5.0, 50.0, 1000, "condA", "").unwrap();
        store.insert_hongmeng_trade(100, "btc", "RLD", "No", 0.20, 3.0, 15.0, 1000, "condA", "").unwrap();
        store.insert_hongmeng_trade(200, "btc", "RLD", "No", 0.10, 5.0, 50.0, 5000, "condB", "").unwrap();
        // cutoff=2000:we=1000 过期入孤儿,we=5000 保留。
        let stale = store.stale_hongmeng_trades(2000).unwrap();
        assert_eq!(stale.len(), 1);
        let (we, u, trades) = &stale[0];
        assert_eq!(*we, 1000);
        assert_eq!(u, "btc");
        assert_eq!(trades.len(), 2);
        // refund:退回成本 Σbet = 8.0,PnL=0。
        let (n, cost) = store.refund_hongmeng_trades(1000, "btc").unwrap();
        assert_eq!(n, 2);
        assert!((cost - 8.0).abs() < 1e-9);
        assert!(store.open_hongmeng_trades(1000, "btc").unwrap().is_empty());
        // 未过期窗口不受影响。
        assert_eq!(store.open_hongmeng_trades(5000, "btc").unwrap().len(), 1);
    }

    #[test]
    fn stale_fourh_fills_groups_expired_unsettled() {
        let store = Store::open(":memory:").unwrap();
        store.conn.execute_batch(TEST_SCHEMA).unwrap();
        // signals 表(stale_fourh_fills 的 NOT EXISTS 子查询引用)。
        store.conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS signals (
               ts INTEGER, condition_id TEXT, asset TEXT, side TEXT,
               book_price REAL, chainlink_price REAL, reference_price REAL,
               decision TEXT, reason TEXT, underlying TEXT, minutes INTEGER
             );",
        ).unwrap();
        // 三个 T4 成交:过期未结算(c1)、过期已结算(c2,有 WON signal)、窗口未到(c3)。
        let mk = |cond: &str, outcome: &str, we: i64| Fill {
            ts: 1, condition_id: cond.into(), asset: format!("a{cond}"), side: "T4B".into(),
            size: 2.0, price: 0.5, outcome: outcome.into(),
            window_end_ts: we, underlying: "btc".into(), minutes: 240,
        };
        store.insert_fill(&mk("c1", "up", 1000)).unwrap();
        store.insert_fill(&mk("c2", "down", 1000)).unwrap();
        store.insert_fill(&mk("c3", "up", 5000)).unwrap();
        // c2 已结算:signals 有 WON。
        store.record_signal(2000, "c2", "ac2", "T4B", 0.5, 0.0, 0.0, "WON", "pnl=1.0", "btc", 240).unwrap();
        // cutoff=2000:c1 入孤儿;c2 已结算排除;c3 窗口未到排除。
        let stale = store.stale_fourh_fills(2000).unwrap();
        assert_eq!(stale.len(), 1);
        let (we, u, fills) = &stale[0];
        assert_eq!(*we, 1000);
        assert_eq!(u, "btc");
        assert_eq!(fills.len(), 1); // 只有 c1
        assert_eq!(fills[0].0, "c1");
    }

    #[test]
    fn condition_for_window_finds_fill_condition() {
        let store = Store::open(":memory:").unwrap();
        store.conn.execute_batch(TEST_SCHEMA).unwrap();
        let fill = Fill {
            ts: 1, condition_id: "condX".into(), asset: "a".into(), side: "CDB".into(),
            size: 1.0, price: 0.1, outcome: "down".into(),
            window_end_ts: 1000, underlying: "btc".into(), minutes: 5,
        };
        store.insert_fill(&fill).unwrap();
        assert_eq!(store.condition_for_window("btc", 1000).unwrap().as_deref(), Some("condX"));
        assert_eq!(store.condition_for_window("eth", 1000).unwrap(), None);
    }

    fn roundtrip_pnl() {
        let store = Store::open(":memory:").unwrap();
        store.conn.execute_batch(PNL_SCHEMA).unwrap();
        store.record_pnl(1000, 5.0, 10005.0, "A").unwrap();
        store.record_pnl(1001, -3.0, 10002.0, "A").unwrap();
        // 双策略:同秒(ts=1001)A/B 各一笔 → 各自独立一行(自增 id PK,不再 upsert)。
        store.record_pnl(1001, -1.0, 10001.0, "B").unwrap();
        let (n, sum_realized, min_equity): (i64, f64, f64) = store.conn.query_row(
            "SELECT COUNT(*), COALESCE(SUM(realized),0), COALESCE(MIN(equity),0) FROM sim_pnl",
            [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).unwrap();
        assert_eq!(n, 3); // 3 行:同秒不再合并
        assert!((sum_realized - 1.0).abs() < 1e-9); // 5 + (-3) + (-1)
        assert!((min_equity - 10001.0).abs() < 1e-9);
        // strategy 列正确写入:同秒两行,A 在前(id 小),B 在后。
        let mut stmt = store.conn.prepare(
            "SELECT strategy FROM sim_pnl WHERE ts=1001 ORDER BY id",
        ).unwrap();
        let strs: Vec<String> = stmt.query_map([], |r| r.get::<_, String>(0))
            .unwrap().map(|r| r.unwrap()).collect();
        assert_eq!(strs, vec!["A", "B"]);
    }

    #[test]
    fn transaction_commits_atomically() {
        let mut store = Store::open(":memory:").unwrap();
        store.conn.execute_batch(TEST_SCHEMA).unwrap();
        store.conn.execute_batch(PNL_SCHEMA).unwrap();
        let f = fill();
        store.transaction(|conn| {
            Store::insert_fill_conn(conn, &f)?;
            Store::record_pnl_conn(conn, 1000, 5.0, 10005.0, "A")?;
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
        let f = fill();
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
        store.record_pnl(1000, 5.0, 10005.0, "A").unwrap();
        store.record_pnl(1002, -3.0, 10002.0, "A").unwrap();
        // 非空 -> 取 id 最大(最后插入)行的 equity(1002 -> 10002.0)
        assert_eq!(store.last_equity().unwrap(), Some(10002.0));
    }

    // --- P0-03: risk_state snapshot + OPEN position recovery ---

    // Store::open now creates the risk_state table itself (bot-owned migration),
    // so these tests need only the python-owned position/fill tables.

    const POSITIONS_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS sim_positions (
      condition_id TEXT NOT NULL,
      asset TEXT, side TEXT NOT NULL, size REAL, avg_price REAL,
      status TEXT, opened_ts INTEGER, resolved_ts INTEGER,
      PRIMARY KEY (condition_id, side)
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
            side: "BUY".into(), size: 100.0, price: 0.99, outcome: "up".into(), window_end_ts: 400,
            underlying: "btc".into(), minutes: 5 }).unwrap();
        store.insert_fill(&Fill { ts: 200, condition_id: "c_open_new".into(), asset: "tokB".into(),
            side: "BUY".into(), size: 50.0, price: 0.90, outcome: "down".into(), window_end_ts: 500,
            underlying: "eth".into(), minutes: 5 }).unwrap();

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

    // --- 多产品 ledger:迁移 + 新列 + missed_windows ---

    #[test]
    fn open_migration_adds_columns_idempotently() {
        // 建一个无新列的旧库(模拟迁移前的 sweep.db):Store::open 应追加 underlying/minutes,
        // 并建 missed_windows 表;再次 open 幂等不报错、列不重复。
        let dir = std::env::temp_dir();
        let db_path = dir.join(format!("sweep-migrate-test-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&db_path);
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE sim_fills (id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL,
                   condition_id TEXT, asset TEXT, side TEXT, size REAL, price REAL,
                   outcome TEXT, window_end_ts INTEGER);
                 CREATE TABLE signals (id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER,
                   condition_id TEXT, asset TEXT, side TEXT, book_price REAL,
                   chainlink_price REAL, reference_price REAL, decision TEXT, reason TEXT);",
            ).unwrap();
        }
        let store = Store::open(&db_path).unwrap();
        let fills_cols = Store::column_names(&store.conn, "sim_fills").unwrap();
        assert!(fills_cols.iter().any(|c| c == "underlying"));
        assert!(fills_cols.iter().any(|c| c == "minutes"));
        let signals_cols = Store::column_names(&store.conn, "signals").unwrap();
        assert!(signals_cols.iter().any(|c| c == "underlying"));
        assert!(signals_cols.iter().any(|c| c == "minutes"));
        assert!(Store::table_exists(&store.conn, "missed_windows").unwrap());
        // 幂等:再次 open(重新跑迁移)不报错、列不重复。
        drop(store);
        let store2 = Store::open(&db_path).unwrap();
        let fills_cols2 = Store::column_names(&store2.conn, "sim_fills").unwrap();
        assert_eq!(fills_cols2.iter().filter(|c| c.as_str() == "underlying").count(), 1);
        drop(store2);
        let _ = std::fs::remove_file(&db_path);
    }

    #[test]
    fn record_signal_writes_underlying_minutes() {
        let store = Store::open(":memory:").unwrap();
        store.create_python_tables().unwrap();
        store.record_signal(100, "c1", "tokA", "up", 0.99, 64000.0, 64010.0, "BUY", "dual-confirm", "bnb", 5).unwrap();
        let (u, m): (String, i64) = store.conn.query_row(
            "SELECT underlying, minutes FROM signals", [], |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap();
        assert_eq!(u, "bnb");
        assert_eq!(m, 5);
    }

    #[test]
    fn record_missed_window_inserts() {
        let store = Store::open(":memory:").unwrap();
        store.record_missed_window(1000, "doge", 5, "no trade this window", 0.95, "down", true, 1200).unwrap();
        let (ws, u, m, r, ma, sd, pe): (i64, String, i64, String, f64, String, i64) = store.conn.query_row(
            "SELECT window_start_ts, underlying, minutes, reason, max_ask, side, post_end FROM missed_windows", [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?)),
        ).unwrap();
        assert_eq!(ws, 1000);
        assert_eq!(u, "doge");
        assert_eq!(m, 5);
        assert_eq!(r, "no trade this window");
        assert_eq!(ma, 0.95);
        assert_eq!(sd, "down");
        assert_eq!(pe, 1);
    }

    // --- comeback 策略:comeback_dist 写入 + 最近 N 期读取 + threshold upsert ---

    #[test]
    fn comeback_dist_roundtrip() {
        let store = Store::open(":memory:").unwrap();
        store.insert_comeback_dist(1000, "eth", "up", 0.30, Some(1200), 1.0, 1500).unwrap();
        store.insert_comeback_dist(1300, "eth", "down", 0.25, Some(1400), 0.0, 1600).unwrap();
        store.insert_comeback_dist(1600, "btc", "up", 0.20, Some(1650), 1.0, 1700).unwrap();
        let eth = store.recent_winner_lowests("eth", 50).unwrap();
        assert_eq!(eth.len(), 2);
        assert!((eth[0] - 0.30).abs() < 1e-9);
        assert!((eth[1] - 0.25).abs() < 1e-9);
        let btc = store.recent_winner_lowests("btc", 50).unwrap();
        assert_eq!(btc.len(), 1);
        assert!((btc[0] - 0.20).abs() < 1e-9);
        assert!(store.recent_winner_lowests("sol", 50).unwrap().is_empty());
    }

    #[test]
    fn comeback_threshold_upsert_and_load() {
        let store = Store::open(":memory:").unwrap();
        assert!(store.load_comeback_threshold("eth").unwrap().is_none());
        store.upsert_comeback_threshold("eth", 0.345, 50, 1700).unwrap();
        let (p, n) = store.load_comeback_threshold("eth").unwrap().unwrap();
        assert!((p - 0.345).abs() < 1e-9);
        assert_eq!(n, 50);
        store.upsert_comeback_threshold("eth", 0.340, 51, 1800).unwrap();
        let (p2, n2) = store.load_comeback_threshold("eth").unwrap().unwrap();
        assert!((p2 - 0.340).abs() < 1e-9);
        assert_eq!(n2, 51);
        let cnt: i64 = store.conn.query_row(
            "SELECT COUNT(*) FROM comeback_threshold WHERE underlying='eth'", [], |r| r.get(0),
        ).unwrap();
        assert_eq!(cnt, 1);
    }

    #[test]
    fn recent_winner_lowests_caps_at_window() {
        let store = Store::open(":memory:").unwrap();
        for i in 0..60 {
            let end_ts = 1000 + i * 300;
            let lowest = 0.10 + i as f64 * 0.001;
            store.insert_comeback_dist(end_ts, "eth", "up", lowest, Some(end_ts), 1.0, end_ts + 100).unwrap();
        }
        let v = store.recent_winner_lowests("eth", 50).unwrap();
        assert_eq!(v.len(), 50);
        assert!((v[0] - 0.110).abs() < 1e-9);
        assert!((v[49] - 0.159).abs() < 1e-9);
    }

    // --- Task 6:recent_comeback_fills_today(重启恢复幂等集)---

    #[test]
    fn recent_comeback_fills_today_returns_only_cm_marked() {
        let store = Store::open(":memory:").unwrap();
        store.create_python_tables().unwrap();
        // 两笔 comeback fill(side=CMA_T*/CMB_T*) + 一笔扫尾 fill(side=BUY)。
        store.insert_fill(&Fill { ts: 100, condition_id: "c1".into(), asset: "a1".into(),
            side: "CMA_T1".into(), size: 5.0, price: 0.10, outcome: "up".into(),
            window_end_ts: 1000, underlying: "btc".into(), minutes: 5 }).unwrap();
        store.insert_fill(&Fill { ts: 200, condition_id: "c2".into(), asset: "a2".into(),
            side: "CMB_T3".into(), size: 1.0, price: 0.30, outcome: "down".into(),
            window_end_ts: 2000, underlying: "eth".into(), minutes: 5 }).unwrap();
        store.insert_fill(&Fill { ts: 150, condition_id: "c3".into(), asset: "a3".into(),
            side: "BUY".into(), size: 100.0, price: 0.99, outcome: "up".into(),
            window_end_ts: 1500, underlying: "btc".into(), minutes: 5 }).unwrap();
        let mut rows = store.recent_comeback_fills_today().unwrap();
        // 按 ts DESC 排序:ts=200 在 ts=100 之前。
        rows.sort_by(|a, b| b.0.cmp(&a.0));
        assert_eq!(rows.len(), 2);
        // 每行 (window_end_ts, underlying, side_marker);side 前缀区分策略 A/B。
        let (ws1, u1, s1) = &rows[0];
        assert_eq!(*ws1, 2000);
        assert_eq!(u1, "eth");
        assert_eq!(s1, "CMB_T3");
        let (ws2, u2, s2) = &rows[1];
        assert_eq!(*ws2, 1000);
        assert_eq!(u2, "btc");
        assert_eq!(s2, "CMA_T1");
    }

    #[test]
    fn recent_comeback_fills_today_empty_when_table_absent() {
        // 全新 :memory: 库无 sim_fills 表 → 返回空 vec(不报错,冷启动安全跳过)。
        let store = Store::open(":memory:").unwrap();
        let rows = store.recent_comeback_fills_today().unwrap();
        assert!(rows.is_empty());
    }

    // --- 双策略:sim_pnl schema 迁移(ts PK → id AUTOINCREMENT + strategy) ---

    #[test]
    fn migrate_sim_pnl_rebuilds_legacy_table_with_strategy_column() {
        // 旧 schema(ts PK,无 strategy/id 列)→ Store::open 迁移为新 schema。
        let db = std::env::temp_dir().join(format!("sweep_test_{}.db", std::process::id()));
        let _ = std::fs::remove_file(&db);
        // 手动建旧 schema 并写入历史数据(模拟生产库)。
        {
            let c = rusqlite::Connection::open(&db).unwrap();
            c.execute_batch(
                "CREATE TABLE sim_pnl (ts INTEGER PRIMARY KEY, realized REAL, equity REAL);
                 INSERT INTO sim_pnl (ts, realized, equity) VALUES (1000, 5.0, 10005.0);
                 INSERT INTO sim_pnl (ts, realized, equity) VALUES (1001, -3.0, 10002.0);",
            ).unwrap();
        }
        // Store::open 触发迁移。
        let store = Store::open(&db).unwrap();
        // 历史行保留,strategy 默认 'A',id 自增。
        let (n, has_id, has_strategy): (i64, i64, i64) = store.conn.query_row(
            "SELECT COUNT(*),
                    (SELECT COUNT(*) FROM pragma_table_info('sim_pnl') WHERE name='id'),
                    (SELECT COUNT(*) FROM pragma_table_info('sim_pnl') WHERE name='strategy')
             FROM sim_pnl", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).unwrap();
        assert_eq!(n, 2, "legacy rows preserved");
        assert_eq!(has_id, 1, "id column added");
        assert_eq!(has_strategy, 1, "strategy column added");
        // 同秒两笔不再冲突(A/B 各一行)。
        store.record_pnl(1001, -1.0, 10001.0, "B").unwrap();
        let n_after: i64 = store.conn.query_row(
            "SELECT COUNT(*) FROM sim_pnl WHERE ts=1001", [], |r| r.get(0),
        ).unwrap();
        assert_eq!(n_after, 2, "same-ts A/B rows coexist (no upsert)");
        // 幂等:再次 open 不重复迁移。
        drop(store);
        let _store2 = Store::open(&db).unwrap();
        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn migrate_sim_positions_to_composite_pk_keeps_lanes_separate() {
        // 旧 schema(condition_id 单列 PK)→ Store::open 迁移为 (condition_id, side)。
        // 迁移后 6 路买同一 condition 各占一行,不再互相覆盖。
        let db = std::env::temp_dir().join(format!("sweep_pos_{}.db", std::process::id()));
        let _ = std::fs::remove_file(&db);
        {
            let c = rusqlite::Connection::open(&db).unwrap();
            c.execute_batch(
                "CREATE TABLE sim_positions (
                   condition_id TEXT PRIMARY KEY, asset TEXT, side TEXT, size REAL,
                   avg_price REAL, status TEXT, opened_ts INTEGER, resolved_ts INTEGER
                 );
                 INSERT INTO sim_positions VALUES ('c1','a1','CMA_T2',12.5,0.24,'OPEN',100,0);",
            ).unwrap();
        }
        let store = Store::open(&db).unwrap();
        // PK 现在是 2 列;历史行保留。
        let pk_cols: i64 = store.conn.query_row(
            "SELECT COUNT(*) FROM pragma_table_info('sim_positions') WHERE pk > 0",
            [], |r| r.get(0),
        ).unwrap();
        assert_eq!(pk_cols, 2, "composite PK (condition_id, side)");
        let n: i64 = store.conn.query_row("SELECT COUNT(*) FROM sim_positions", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 1, "legacy row preserved");
        // 同 condition 不同 marker → 各占一行(旧单列 PK 下会覆盖成 1 行)。
        Store::upsert_position_conn(&store.conn, "c1", "a1", "CMAS_T2", 15.0, 0.24, "OPEN", 100, 0).unwrap();
        Store::upsert_position_conn(&store.conn, "c1", "a1", "CMCB_T2", 12.5, 0.24, "OPEN", 100, 0).unwrap();
        let n3: i64 = store.conn.query_row(
            "SELECT COUNT(*) FROM sim_positions WHERE condition_id='c1'", [], |r| r.get(0),
        ).unwrap();
        assert_eq!(n3, 3, "three lanes coexist on same condition");
        // 同 (condition, side) 重复写 → 更新不新增。
        Store::upsert_position_conn(&store.conn, "c1", "a1", "CMAS_T2", 15.0, 0.24, "WON", 100, 200).unwrap();
        let n_after: i64 = store.conn.query_row(
            "SELECT COUNT(*) FROM sim_positions WHERE condition_id='c1'", [], |r| r.get(0),
        ).unwrap();
        assert_eq!(n_after, 3, "same (condition, side) upserts in place");
        let st: String = store.conn.query_row(
            "SELECT status FROM sim_positions WHERE condition_id='c1' AND side='CMAS_T2'", [], |r| r.get(0),
        ).unwrap();
        assert_eq!(st, "WON", "status updated on conflict");
        // 幂等:再次 open 不重复迁移。
        drop(store);
        let store2 = Store::open(&db).unwrap();
        let n_final: i64 = store2.conn.query_row("SELECT COUNT(*) FROM sim_positions", [], |r| r.get(0)).unwrap();
        assert_eq!(n_final, 3, "idempotent migration preserves rows");
        let _ = std::fs::remove_file(&db);
    }

    #[test]
    fn comeback_shadow_observation_and_decision_are_labeled_on_resolution() {
        let store = Store::open(":memory:").unwrap();
        let observation = ComebackObservation {
            window_end_ts: 1_300,
            underlying: "eth".into(),
            condition_id: "condition-1".into(),
            side: "up".into(),
            observed_ts: 1_120,
            best_bid: 0.18,
            best_ask: 0.20,
            cum_bid_depth: 120.0,
            cum_ask_depth: 80.0,
            anchor_price: Some(2_000.0),
            anchor_ts: Some(1_005),
            oracle_price: Some(2_010.0),
            oracle_ts: Some(1_118),
            seconds_to_end: 180,
            winner_p15_feature: Some(0.22),
            running_low: 0.18,
            rebound_bps: 1_111.11,
            direction: Some("up".into()),
            data_quality: "confirmed".into(),
        };
        let observation_id = store.insert_comeback_observation(&observation).unwrap();
        store.insert_comeback_shadow_decision(&ComebackShadowDecision {
            observation_id,
            window_end_ts: 1_300,
            underlying: "eth".into(),
            side: "up".into(),
            strategy_version: "comeback_legacy_shadow_v1".into(),
            price_extreme: true,
            rebound_confirmed: true,
            orderflow_confirmed: true,
            direction_aligned: Some(true),
            legacy_candidate: true,
            reason: "legacy_candidate_shadow_only".into(),
            decided_ts: 1_120,
        }).unwrap();

        assert_eq!(store.label_comeback_shadow_window("eth", 1_300, "up", 1_301).unwrap(), 1);
        let (obs_final, decision_final): (String, String) = store.conn.query_row(
            "SELECT o.final_side, d.final_side
             FROM comeback_observations o
             JOIN comeback_shadow_decisions d ON d.observation_id=o.id
             WHERE o.id=?1",
            [observation_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!(obs_final, "up");
        assert_eq!(decision_final, "up");
        let legacy_rows: i64 = store.conn.query_row(
            "SELECT COUNT(*) FROM comeback_dist", [], |row| row.get(0),
        ).unwrap();
        assert_eq!(legacy_rows, 0, "shadow samples must not require winner-only rows");
    }

    #[test]
    fn strategy_shadow_observation_and_decision_are_labeled_on_resolution() {
        let store = Store::open(":memory:").unwrap();
        let observation = StrategyShadowObservation {
            strategy: "fourh_indicator".into(),
            window_end_ts: 14_400,
            underlying: "btc".into(),
            condition_id: "fourh-condition".into(),
            observed_ts: 14_100,
            up_ask: Some(0.63),
            down_ask: Some(0.39),
            reference_price: Some(100_000.0),
            observed_price: Some(100_350.0),
            data_quality: "confirmed".into(),
            features_json: "{\"rsi\":58.0}".into(),
        };
        let observation_id = store.insert_strategy_shadow_observation(&observation).unwrap();
        store.insert_strategy_shadow_decision(&StrategyShadowDecision {
            observation_id,
            strategy: "fourh_indicator".into(),
            window_end_ts: 14_400,
            underlying: "btc".into(),
            candidate: "indicator".into(),
            candidate_side: Some("up".into()),
            intended_price: Some(0.63),
            intended_usdc: Some(3.0),
            eligible: true,
            reason: "indicator_open_candidate".into(),
            decided_ts: 14_100,
        }).unwrap();

        let other_observation_id = store.insert_strategy_shadow_observation(&StrategyShadowObservation {
            strategy: "comeback_shadow".into(),
            window_end_ts: 14_400,
            underlying: "btc".into(),
            condition_id: "other-condition".into(),
            observed_ts: 14_100,
            up_ask: None,
            down_ask: None,
            reference_price: None,
            observed_price: None,
            data_quality: "indeterminate".into(),
            features_json: "{}".into(),
        }).unwrap();
        store.insert_strategy_shadow_decision(&StrategyShadowDecision {
            observation_id: other_observation_id,
            strategy: "comeback_shadow".into(),
            window_end_ts: 14_400,
            underlying: "btc".into(),
            candidate: "legacy".into(),
            candidate_side: Some("up".into()),
            intended_price: None,
            intended_usdc: None,
            eligible: false,
            reason: "prefix_isolation".into(),
            decided_ts: 14_100,
        }).unwrap();

        assert_eq!(
            store.label_strategy_shadow_window("fourh_", "btc", 14_400, "up", 14_401).unwrap(),
            1,
        );
        let (obs_final, decision_final): (String, String) = store.conn.query_row(
            "SELECT o.final_side, d.final_side
             FROM strategy_shadow_observations o
             JOIN strategy_shadow_decisions d ON d.observation_id=o.id
             WHERE o.id=?1",
            [observation_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!(obs_final, "up");
        assert_eq!(decision_final, "up");

        let (other_obs_final, other_decision_final): (Option<String>, Option<String>) = store.conn.query_row(
            "SELECT o.final_side, d.final_side
             FROM strategy_shadow_observations o
             JOIN strategy_shadow_decisions d ON d.observation_id=o.id
             WHERE o.id=?1",
            [other_observation_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!(other_obs_final, None, "strategy prefix must not label other observations");
        assert_eq!(other_decision_final, None, "strategy prefix must not label other decisions");
    }
}

# Comeback 策略实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在现有 Rust bot 里实现 comeback 策略(模拟盘):盘中 best_ask 跌破动态阈值(最近 50 期获胜方最低价的第 15 百分位)时买入,赌反败为胜。

**Architecture:** 单 Rust 进程双模块——recorder(数据积累,跟踪每期 winner 最低 best_ask、永久累积)与 trader(实盘模拟,读动态阈值、三档分位仓位、paper 下单)。复用现有 `ws/market` WSS、`store.rs` DB、`rules.rs` 风控、`broker/paper.rs`。扫尾策略停用。

**Tech Stack:** Rust(tokio + rusqlite + tokio-tungstenite + reqwest + serde + tracing),SQLite(WAL),现有 `sweep.db`。

## Global Constraints

- **平台:** Windows 11,Rust 二进制运行中无法覆盖(改 `.rs` 须先 `STOP` 停 bot → `cargo build` → 重启)。config/DB 路径是编译期绝对路径(`CARGO_MANIFEST_DIR/../`)。
- **模式:** `broker.mode = "paper"`(模拟盘,不接 sidecar)。
- **市场:** ETH/BTC/SOL/XRP 四品种,5m 窗口(`config/strategy.toml` 的 `[market]` 段)。
- **daily_stop:** `0.0`(模拟期不设停摆,现有 `rules.rs` 的 `daily_stop > 0.0` 才生效)。
- **冷启动:** 不用历史数据,从当期实盘 WSS 采样建分布。`0.15`/`0.25` 是绝对价格分界(冷启动可交易),动态阈值始终用现有样本算 percentile_15(样本<50 也算)。
- **幂等:** 每期每方向只触发 1 次,内存 `HashSet<(window_end_ts, underlying, side)>`,重启从 `sim_fills` 恢复。
- **方向语义:** up 边 best_ask 跌破阈值 → 买 up;down 边 best_ask 跌破 → 买 down。两方向独立。
- **TWAP:** 本 spec 不耦合 TWAP 判断,`[twap]` 段保留不加载。comeback 信号链路保持纯净。
- **测试:** Rust 单元测试用 `:memory:` SQLite,TDD(先红后绿)。每个 task 末尾 `cargo test` + commit。
- **DB 表名是 Python<->Rust 契约:** 新表 `comeback_dist`/`comeback_threshold` 由 Rust 拥有(幂等 `CREATE TABLE IF NOT EXISTS`,与 `risk_state`/`missed_windows` 同模式)。
- **spec:** `docs/superpowers/specs/2026-08-07-comeback-strategy-design.md`。

---

## 文件结构

| 文件 | 操作 | 职责 |
|---|---|---|
| `rust/src/store.rs` | 修改 | 新增 `comeback_dist`/`comeback_threshold` 表建表 + 读写方法 |
| `rust/src/comeback.rs` | 新建 | 信号模块:三档判定/幂等/动态阈值计算/信号生成 |
| `rust/src/recorder.rs` | 新建 | 数据积累:跟踪每期 winner 最低 best_ask、结算写分布表 |
| `rust/src/config.rs` | 修改 | 新增 `[comeback]` 配置段 |
| `config/strategy.toml` | 修改 | 新增 `[comeback]` 段,broker.mode=paper |
| `rust/src/main.rs` | 修改 | 双模块装配(扫尾停用),WSS book 事件分发到 recorder+trader |
| `python/dashboard/` | 修改 | comeback 盈亏/阈值/触发明细面板(可选,最后) |

---

## Task 1: DB 表建表 + comeback_dist 写入

**Files:**
- Modify: `rust/src/store.rs`(在 `Store::open` 的 `create_missed_windows` 调用后加 `create_comeback_tables`;新增 4 个方法)
- Test: `rust/src/store.rs` 的 `#[cfg(test)] mod tests`

**Interfaces:**
- Consumes: 现有 `Store::open` 流程(`Connection`、`table_exists`、`column_names`)
- Produces(后续 task 依赖这些签名):
  - `Store::create_comeback_tables(conn: &Connection) -> Result<()>`(幂等建两表,在 `open` 里调用)
  - `Store::insert_comeback_dist(&self, window_end_ts: i64, underlying: &str, winner_side: &str, winner_lowest_ask: f64, yes_final: f64, ts: i64) -> Result<()>`
  - `Store::recent_winner_lowests(&self, underlying: &str, window: i64) -> Result<Vec<f64>>`(最近 N 期,升序)
  - `Store::upsert_comeback_threshold(&self, underlying: &str, percentile_15: f64, sample_size: i64, updated_ts: i64) -> Result<()>`
  - `Store::load_comeback_threshold(&self, underlying: &str) -> Result<Option<(f64, i64)>>`(返回 (percentile_15, sample_size))

- [ ] **Step 1: Write the failing test**

在 `store.rs` 的 `mod tests` 末尾(`record_missed_window_inserts` 测试之后)加:

```rust
    #[test]
    fn comeback_dist_roundtrip() {
        let store = Store::open(":memory:").unwrap();
        store.insert_comeback_dist(1000, "eth", "up", 0.30, 1.0, 1500).unwrap();
        store.insert_comeback_dist(1300, "eth", "down", 0.25, 0.0, 1600).unwrap();
        store.insert_comeback_dist(1600, "btc", "up", 0.20, 1.0, 1700).unwrap();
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
            store.insert_comeback_dist(end_ts, "eth", "up", lowest, 1.0, end_ts + 100).unwrap();
        }
        let v = store.recent_winner_lowests("eth", 50).unwrap();
        assert_eq!(v.len(), 50);
        assert!((v[0] - 0.110).abs() < 1e-9);
        assert!((v[49] - 0.159).abs() < 1e-9);
    }
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd rust && cargo test --lib comeback_dist_roundtrip comeback_threshold_upsert_and_load recent_winner_lowests_caps_at_window`
Expected: FAIL — "no method named `insert_comeback_dist` / `upsert_comeback_threshold` / `load_comeback_threshold` / `recent_winner_lowests`"

- [ ] **Step 3: Write minimal implementation**

在 `store.rs` 的 `Store::open` 里,`Self::create_missed_windows(&conn)?;` 之后加一行:

```rust
        Self::create_comeback_tables(&conn)?;
```

在 `create_missed_windows` 方法之后(`// --- &Connection 级写入` 注释之前)新增:

```rust
    /// comeback 策略两表(bot-owned,幂等创建):
    ///   comeback_dist:每期结算一行,永久累积(无上限),记录获胜方盘中最低 best_ask;
    ///   comeback_threshold:每 underlying 一行,动态阈值缓存(最近 N 期第 15 百分位)。
    fn create_comeback_tables(conn: &Connection) -> Result<()> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS comeback_dist (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               window_end_ts INTEGER NOT NULL,
               underlying TEXT NOT NULL,
               winner_side TEXT NOT NULL,
               winner_lowest_ask REAL NOT NULL,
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
             );",
        )?;
        Ok(())
    }

    /// 写入一条 comeback_dist 记录(每期结算后调用,永久累积)。
    pub fn insert_comeback_dist(&self, window_end_ts: i64, underlying: &str, winner_side: &str,
                                winner_lowest_ask: f64, yes_final: f64, ts: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO comeback_dist (window_end_ts, underlying, winner_side, winner_lowest_ask, yes_final, ts)
             VALUES (?1,?2,?3,?4,?5,?6)",
            rusqlite::params![window_end_ts, underlying, winner_side, winner_lowest_ask, yes_final, ts],
        )?;
        Ok(())
    }

    /// 读取某 underlying 最近 N 期(按 window_end_ts 升序)的 winner_lowest_ask。
    /// 样本不足 N 时返回全部;无记录返回空 vec。用于动态阈值 percentile_15 计算。
    pub fn recent_winner_lowests(&self, underlying: &str, window: i64) -> Result<Vec<f64>> {
        let mut stmt = self.conn.prepare(
            "SELECT winner_lowest_ask FROM comeback_dist
             WHERE underlying = ?1 ORDER BY window_end_ts DESC LIMIT ?2",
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
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd rust && cargo test --lib comeback_dist_roundtrip comeback_threshold_upsert_and_load recent_winner_lowests_caps_at_window`
Expected: PASS(3 tests)

- [ ] **Step 5: Commit**

```bash
cd /c/Users/sibei/polymarket-sweep
git add rust/src/store.rs
git commit -m "feat(store): comeback_dist/threshold tables + read/write methods"
```

---

## Task 2: percentile 计算 + 动态阈值更新

**Files:**
- Create: `rust/src/comeback.rs`(纯函数 percentile + 阈值更新)
- Test: `rust/src/comeback.rs` 的 `#[cfg(test)] mod tests`

**Interfaces:**
- Consumes: `Store::recent_winner_lowests`、`Store::upsert_comeback_threshold`(Task 1)
- Produces:
  - `pub fn percentile_15(samples: &[f64]) -> Option<f64>`(第 15 百分位,空样本返回 None)
  - `pub fn update_threshold(store: &Store, underlying: &str, window: i64, now: i64) -> Result<Option<f64>>`(读最近 N 期、算 p15、upsert、返回新阈值;样本 0 返回 None)

> percentile_15 实现:升序排序后取第 15 百分位。用线性插值法(NIST 兼容):index = (15/100)*(n-1),整数位取两邻值线性插值。与 Python `numpy.percentile` 默认一致,方便后续看板对账。

- [ ] **Step 1: Write the failing test**

创建 `rust/src/comeback.rs`:

```rust
// comeback 策略:动态阈值(第 15 百分位)计算 + 更新。
//
// 纯函数 percentile_15 与 DB 读写 update_threshold 分离:前者便于单测对照 numpy,
// 后者把"读最近 N 期 -> 算 p15 -> upsert 缓存"原子化供主循环结算后调用。

use crate::store::Store;
use anyhow::Result;

/// 第 15 百分位(线性插值法,与 numpy.percentile 默认一致)。空样本返回 None。
/// 升序排序后 index = 0.15 * (n-1),取相邻整数位线性插值。
pub fn percentile_15(samples: &[f64]) -> Option<f64> {
    if samples.is_empty() {
        return None;
    }
    let mut v: Vec<f64> = samples.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let n = v.len();
    let idx = 0.15 * (n as f64 - 1.0);
    let lo = idx.floor() as usize;
    let hi = idx.ceil() as usize;
    if lo == hi {
        Some(v[lo])
    } else {
        let frac = idx - lo as f64;
        Some(v[lo] + (v[hi] - v[lo]) * frac)
    }
}

/// 读最近 N 期 winner_lowest_ask、算 percentile_15、upsert 阈值缓存。
/// 返回新阈值(样本 0 返回 None,调用方据此跳过第三档)。now 为写入时间戳。
pub fn update_threshold(store: &Store, underlying: &str, window: i64, now: i64) -> Result<Option<f64>> {
    let samples = store.recent_winner_lowests(underlying, window)?;
    let sample_size = samples.len() as i64;
    let p = percentile_15(&samples);
    if let Some(p15) = p {
        store.upsert_comeback_threshold(underlying, p15, sample_size, now)?;
    }
    Ok(p)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_15_empty_is_none() {
        assert!(percentile_15(&[]).is_none());
    }

    #[test]
    fn percentile_15_single_sample() {
        assert_eq!(percentile_15(&[0.30]), Some(0.30));
    }

    #[test]
    fn percentile_15_known_values() {
        // 10 个样本 0.10..0.19,numpy.percentile(arr,15) = 0.1135
        let s: Vec<f64> = (0..10).map(|i| 0.10 + i as f64 * 0.01).collect();
        let p = percentile_15(&s).unwrap();
        assert!((p - 0.1135).abs() < 1e-9, "got {p}");
    }

    #[test]
    fn percentile_15_sorted_ascending() {
        // 已升序不影响结果
        let s = vec![0.05, 0.10, 0.20, 0.30, 0.40];
        let p1 = percentile_15(&s).unwrap();
        let mut s2 = s.clone();
        s2.reverse();
        let p2 = percentile_15(&s2).unwrap();
        assert!((p1 - p2).abs() < 1e-9);
    }

    #[test]
    fn percentile_15_lowest_in_small_sample() {
        // 2 个样本:idx=0.15*1=0.15 -> 0.10 + (0.20-0.10)*0.15 = 0.115
        let p = percentile_15(&[0.10, 0.20]).unwrap();
        assert!((p - 0.115).abs() < 1e-9);
    }

    #[test]
    fn update_threshold_none_when_empty() {
        let store = Store::open(":memory:").unwrap();
        let p = update_threshold(&store, "eth", 50, 1000).unwrap();
        assert!(p.is_none());
        // 样本 0 不 upsert(threshold 表仍空)
        assert!(store.load_comeback_threshold("eth").unwrap().is_none());
    }

    #[test]
    fn update_threshold_writes_and_returns() {
        let store = Store::open(":memory:").unwrap();
        for i in 0..50 {
            let end_ts = 1000 + i * 300;
            store.insert_comeback_dist(end_ts, "eth", "up", 0.10 + i as f64 * 0.001, 1.0, end_ts).unwrap();
        }
        let p = update_threshold(&store, "eth", 50, 99999).unwrap();
        assert!(p.is_some());
        let (stored, n) = store.load_comeback_threshold("eth").unwrap().unwrap();
        assert!((stored - p.unwrap()).abs() < 1e-9);
        assert_eq!(n, 50);
    }

    #[test]
    fn update_threshold_uses_partial_sample() {
        // 仅 5 期样本:仍算(冷启动),sample_size=5
        let store = Store::open(":memory:").unwrap();
        for i in 0..5 {
            store.insert_comeback_dist(1000 + i * 300, "eth", "up", 0.20 + i as f64 * 0.01, 1.0, 1000).unwrap();
        }
        let p = update_threshold(&store, "eth", 50, 2000).unwrap();
        assert!(p.is_some());
        let (_, n) = store.load_comeback_threshold("eth").unwrap().unwrap();
        assert_eq!(n, 5);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd rust && cargo test --lib comeback::tests`
Expected: FAIL — 模块未在 `main.rs` 声明(`error[E0433]` 或 `unresolved module`)。

- [ ] **Step 3: Register the module**

在 `rust/src/main.rs` 顶部 `mod` 声明区(`mod twap;` 之后)加:

```rust
mod comeback;
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd rust && cargo test --lib comeback::tests`
Expected: PASS(7 tests)

- [ ] **Step 5: Commit**

```bash
cd /c/Users/sibei/polymarket-sweep
git add rust/src/comeback.rs rust/src/main.rs
git commit -m "feat(comeback): percentile_15 + dynamic threshold update"
```

---

## Task 3: 三档判定 + 触发幂等

**Files:**
- Modify: `rust/src/comeback.rs`(新增 `ComebackDecision`、`tier_size`、`decide_buy`)
- Test: `rust/src/comeback.rs` 的 `mod tests`

**Interfaces:**
- Consumes: 无(纯函数)
- Produces:
  - `#[derive(Debug, PartialEq)] pub enum ComebackDecision { Buy { size: f64, tier: u8 }, Skip { reason: String } }`
  - `pub fn tier_size(best_ask: f64, threshold: Option<f64>, tier1_max: f64, tier2_max: f64, t1: f64, t2: f64, t3: f64) -> Option<(f64, u8)>`(返回 (size, tier),不触发返回 None)
  - `pub fn decide_buy(best_ask: f64, threshold: Option<f64>, already_triggered: bool, cfg: &ComebackCfg) -> ComebackDecision`

> tier 编号:1=$5(<0.15)、2=$3(0.15~0.25)、3=$1(0.25~阈值)。`best_ask >= 1.0` 不触发(零边际)。阈值 None(冷启动样本0)时只第一/二档可触发,第三档无上界→不触发。

- [ ] **Step 1: Write the failing test**

在 `comeback.rs` 的 `mod tests` 末尾加:

```rust
    use crate::comeback::{tier_size, decide_buy, ComebackDecision, ComebackCfg};

    fn cfg() -> ComebackCfg {
        ComebackCfg { tier1_max: 0.15, tier1_size: 5.0, tier2_max: 0.25, tier2_size: 3.0, tier3_size: 1.0, window: 50 }
    }

    #[test]
    fn tier1_below_0_15() {
        // best_ask=0.10 < 0.15 -> $5,tier1
        assert_eq!(tier_size(0.10, Some(0.345), 0.15, 0.25, 5.0, 3.0, 1.0), Some((5.0, 1)));
    }

    #[test]
    fn tier2_0_15_to_0_25() {
        assert_eq!(tier_size(0.15, Some(0.345), 0.15, 0.25, 5.0, 3.0, 1.0), Some((3.0, 2)));
        assert_eq!(tier_size(0.20, Some(0.345), 0.15, 0.25, 5.0, 3.0, 1.0), Some((3.0, 2)));
        assert_eq!(tier_size(0.249, Some(0.345), 0.15, 0.25, 5.0, 3.0, 1.0), Some((3.0, 2)));
    }

    #[test]
    fn tier3_0_25_to_threshold() {
        assert_eq!(tier_size(0.25, Some(0.345), 0.15, 0.25, 5.0, 3.0, 1.0), Some((1.0, 3)));
        assert_eq!(tier_size(0.34, Some(0.345), 0.15, 0.25, 5.0, 3.0, 1.0), Some((1.0, 3)));
    }

    #[test]
    fn tier3_at_threshold_not_triggered() {
        // best_ask == 阈值 -> 不触发(需 < 阈值)
        assert_eq!(tier_size(0.345, Some(0.345), 0.15, 0.25, 5.0, 3.0, 1.0), None);
    }

    #[test]
    fn above_threshold_not_triggered() {
        // best_ask=0.40 > 阈值 0.345 -> 不触发
        assert_eq!(tier_size(0.40, Some(0.345), 0.15, 0.25, 5.0, 3.0, 1.0), None);
    }

    #[test]
    fn at_one_not_triggered() {
        // best_ask=1.0 零边际,不触发
        assert_eq!(tier_size(1.0, Some(0.345), 0.15, 0.25, 5.0, 3.0, 1.0), None);
    }

    #[test]
    fn no_threshold_tier3_skipped() {
        // 冷启动:阈值 None,0.30 在第三档区间但无上界 -> None
        assert_eq!(tier_size(0.30, None, 0.15, 0.25, 5.0, 3.0, 1.0), None);
    }

    #[test]
    fn no_threshold_tier1_2_still_work() {
        // 冷启动:阈值 None,第一/二档仍可用(绝对分界)
        assert_eq!(tier_size(0.10, None, 0.15, 0.25, 5.0, 3.0, 1.0), Some((5.0, 1)));
        assert_eq!(tier_size(0.20, None, 0.15, 0.25, 5.0, 3.0, 1.0), Some((3.0, 2)));
    }

    #[test]
    fn decide_buy_skips_when_already_triggered() {
        let d = decide_buy(0.10, Some(0.345), true, &cfg());
        assert!(matches!(d, ComebackDecision::Skip { reason } if reason.contains("已触发")));
    }

    #[test]
    fn decide_buy_returns_tier1() {
        let d = decide_buy(0.10, Some(0.345), false, &cfg());
        assert_eq!(d, ComebackDecision::Buy { size: 5.0, tier: 1 });
    }

    #[test]
    fn decide_buy_skips_when_above_threshold() {
        let d = decide_buy(0.40, Some(0.345), false, &cfg());
        assert!(matches!(d, ComebackDecision::Skip { reason } if reason.contains("未跌破")));
    }
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd rust && cargo test --lib comeback::tests`
Expected: FAIL — `ComebackDecision`、`tier_size`、`decide_buy`、`ComebackCfg` 未定义。

- [ ] **Step 3: Write minimal implementation**

在 `comeback.rs` 顶部(`use` 之后)加:

```rust
/// comeback 信号决策:买(含档位/下注)或跳过(含原因)。
#[derive(Debug, PartialEq)]
pub enum ComebackDecision {
    Buy { size: f64, tier: u8 },
    Skip { reason: String },
}

/// comeback 配置(从 config.toml [comeback] 段加载,Task 4 定义)。
#[derive(Debug, Clone)]
pub struct ComebackCfg {
    pub tier1_max: f64,    // 第一档上界(< 此值 -> $5)
    pub tier1_size: f64,
    pub tier2_max: f64,    // 第二档上界(< 此值 -> $3)
    pub tier2_size: f64,
    pub tier3_size: f64,   // 第三档(>=tier2_max ~ 阈值 -> $1)
    pub window: i64,       // 滚动窗口大小(50)
}

/// 三档判定:返回 (size, tier),不触发返回 None。
/// threshold=None(冷启动样本0)时第三档无上界 -> 不触发第三档;第一/二档仍可用。
/// best_ask >= 1.0(零边际)或 >= 阈值(未跌破) -> 不触发。
pub fn tier_size(best_ask: f64, threshold: Option<f64>,
                tier1_max: f64, tier2_max: f64,
                t1: f64, t2: f64, t3: f64) -> Option<(f64, u8)> {
    if best_ask >= 1.0 {
        return None;
    }
    if best_ask < tier1_max {
        return Some((t1, 1));
    }
    if best_ask < tier2_max {
        return Some((t2, 2));
    }
    // 第三档:需有阈值上界且 best_ask < 阈值
    match threshold {
        Some(th) if best_ask < th => Some((t3, 3)),
        _ => None,
    }
}

/// 完整信号决策:幂等检查 + 三档判定。
pub fn decide_buy(best_ask: f64, threshold: Option<f64>, already_triggered: bool,
                  cfg: &ComebackCfg) -> ComebackDecision {
    if already_triggered {
        return ComebackDecision::Skip { reason: "本期该方向已触发".into() };
    }
    match tier_size(best_ask, threshold, cfg.tier1_max, cfg.tier2_max,
                    cfg.tier1_size, cfg.tier2_size, cfg.tier3_size) {
        Some((size, tier)) => ComebackDecision::Buy { size, tier },
        None => ComebackDecision::Skip { reason: "best_ask 未跌破阈值".into() },
    }
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd rust && cargo test --lib comeback::tests`
Expected: PASS(全部 comeback 测试,含 Task 2 的 7 个 + 本 task 新增 11 个)

- [ ] **Step 5: Commit**

```bash
cd /c/Users/sibei/polymarket-sweep
git add rust/src/comeback.rs
git commit -m "feat(comeback): three-tier sizing + idempotent trigger decision"
```

---

## Task 4: 配置段 [comeback]

**Files:**
- Modify: `rust/src/config.rs`(新增 `Comeback` 结构 + `Config.comeback` 字段)
- Modify: `config/strategy.toml`(新增 `[comeback]` 段,改 broker.mode=paper)
- Test: `rust/src/config.rs` 的 `mod tests`

**Interfaces:**
- Consumes: 现有 `Config`、`Strategy` 结构
- Produces:
  - `pub struct Comeback { pub enabled: bool, pub percentile: f64, pub window: i64, pub tier1_max: f64, pub tier1_size: f64, pub tier2_max: f64, pub tier2_size: f64, pub tier3_size: f64 }`
  - `Config.comeback: Comeback`(带 `#[serde(default)]`)

> `Comeback` 需 `Default`(缺 `[comeback]` 段时取默认,与 `Twap` 同模式)。默认值与 spec §8 一致。

- [ ] **Step 1: Write the failing test**

在 `config.rs` 的 `mod tests` 末尾加:

```rust
    #[test]
    fn parse_comeback_section() {
        let cfg_path = concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml");
        let c = Config::load(cfg_path).expect("load config");
        assert!(c.comeback.enabled, "comeback should be enabled in strategy.toml");
        assert!((c.comeback.tier1_max - 0.15).abs() < 1e-9);
        assert!((c.comeback.tier1_size - 5.0).abs() < 1e-9);
        assert!((c.comeback.tier2_max - 0.25).abs() < 1e-9);
        assert!((c.comeback.tier2_size - 3.0).abs() < 1e-9);
        assert!((c.comeback.tier3_size - 1.0).abs() < 1e-9);
        assert_eq!(c.comeback.window, 50);
        assert!((c.comeback.percentile - 15.0).abs() < 1e-9);
    }

    #[test]
    fn comeback_default_when_section_absent() {
        let toml = r#"
[market]
underlyings = ["eth"]
windows = ["5m"]
[strategy]
price_min = 0.99
entry_window_s = 10
max_size_per_window = 1.0
daily_stop = 0.0
cooldown_after_loss = 1
only_5m = true
[broker]
mode = "paper"
"#;
        let c: Config = toml::from_str(toml).unwrap();
        assert!(!c.comeback.enabled);
        assert!((c.comeback.tier1_max - 0.15).abs() < 1e-9);
        assert_eq!(c.comeback.window, 50);
    }
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd rust && cargo test --lib config::parse_comeback_section config::comeback_default_when_section_absent`
Expected: FAIL — `Config` 无 `comeback` 字段(`error[E0609]`)。

- [ ] **Step 3: Write minimal implementation**

在 `config.rs` 的 `Config` 结构里(`pub twap: Twap` 之后)加字段:

```rust
    #[serde(default)]
    pub comeback: Comeback,
```

在 `Twap` 结构之后新增 `Comeback` 结构 + 默认值函数 + `Default` impl(与 `Twap` 同模式):

```rust
#[derive(Debug, Clone, Deserialize)]
pub struct Comeback {
    #[serde(default = "default_cb_enabled")]
    pub enabled: bool,
    #[serde(default = "default_cb_percentile")]
    pub percentile: f64,
    #[serde(default = "default_cb_window")]
    pub window: i64,
    #[serde(default = "default_cb_tier1_max")]
    pub tier1_max: f64,
    #[serde(default = "default_cb_tier1_size")]
    pub tier1_size: f64,
    #[serde(default = "default_cb_tier2_max")]
    pub tier2_max: f64,
    #[serde(default = "default_cb_tier2_size")]
    pub tier2_size: f64,
    #[serde(default = "default_cb_tier3_size")]
    pub tier3_size: f64,
}

fn default_cb_enabled() -> bool { false }
fn default_cb_percentile() -> f64 { 15.0 }
fn default_cb_window() -> i64 { 50 }
fn default_cb_tier1_max() -> f64 { 0.15 }
fn default_cb_tier1_size() -> f64 { 5.0 }
fn default_cb_tier2_max() -> f64 { 0.25 }
fn default_cb_tier2_size() -> f64 { 3.0 }
fn default_cb_tier3_size() -> f64 { 1.0 }

impl Default for Comeback {
    fn default() -> Self {
        Self {
            enabled: default_cb_enabled(),
            percentile: default_cb_percentile(),
            window: default_cb_window(),
            tier1_max: default_cb_tier1_max(),
            tier1_size: default_cb_tier1_size(),
            tier2_max: default_cb_tier2_max(),
            tier2_size: default_cb_tier2_size(),
            tier3_size: default_cb_tier3_size(),
        }
    }
}
```

在 `config/strategy.toml` 末尾加(`[broker] mode` 改 paper,`[twap]` 段保留不动):

```toml
[comeback]
enabled = true
percentile = 15.0
window = 50
tier1_max = 0.15
tier1_size = 5.0
tier2_max = 0.25
tier2_size = 3.0
tier3_size = 1.0
```

并把 `[broker]` 段的 `mode = "sidecar"` 改为 `mode = "paper"`(模拟盘)。

- [ ] **Step 4: Run test to verify it passes**

Run: `cd rust && cargo test --lib config::tests`
Expected: PASS(含新 2 个 + 原 `parse_default_toml`)

- [ ] **Step 5: Commit**

```bash
cd /c/Users/sibei/polymarket-sweep
git add rust/src/config.rs config/strategy.toml
git commit -m "feat(config): [comeback] section + paper mode"
```

---

## Task 5: recorder 数据积累模块

**Files:**
- Create: `rust/src/recorder.rs`(跟踪每期每方向最低 best_ask、结算写分布表)
- Test: `rust/src/recorder.rs` 的 `mod tests`

**Interfaces:**
- Consumes: `Store::insert_comeback_dist`(Task 1)、`comeback::update_threshold`(Task 2)
- Produces:
  - `pub struct LowestTracker { lowest: Option<f64> }`(只降不升的最低值跟踪器)
  - `pub struct Recorder`(每 underlying+window_end+side 一组 tracker + 结算写入)
  - `Recorder::new() -> Self`
  - `Recorder::update_lowest(&mut self, underlying: &str, window_end_ts: i64, side: &str, best_ask: f64)`(只降不升)
  - `Recorder::lowests(&self, underlying: &str, window_end_ts: i64) -> Option<(Option<f64>, Option<f64>)>`(返回 (up_lowest, down_lowest))
  - `Recorder::settle(&mut self, store: &Store, underlying: &str, window_end_ts: i64, winner_side: &str, yes_final: f64, now: i64) -> Result<()>`(写 comeback_dist + 更新阈值)
  - `Recorder::evict(&mut self, window_end_ts: i64)`(滚动退役旧窗口 tracker)

> 关键:数据积累无上限,`comeback_dist` 表永久累积。内存 tracker 在窗口滚动后 evict(只记最近一期就够,结算写入已完成)。winner_side 由上游(MarketResolved 事件)提供。

- [ ] **Step 1: Write the failing test**

创建 `rust/src/recorder.rs`:

```rust
// comeback 数据积累模块:跟踪每期每方向的盘中最低 best_ask,结算后写 comeback_dist。
//
// 与 trader(实盘模拟)并行跑:同一 WSS book 事件先经 recorder 记最低价,
// 再经 trader 判触发。recorder 不下单、不限上限,纯记录供分布与调优。

use crate::comeback::update_threshold;
use crate::store::Store;
use anyhow::Result;
use std::collections::HashMap;

/// 只降不升的最低值跟踪器。best_ask=None(空盘口)不更新。
#[derive(Debug, Clone, Default)]
pub struct LowestTracker {
    pub lowest: Option<f64>,
}

impl LowestTracker {
    pub fn new() -> Self { Self::default() }
    pub fn update(&mut self, best_ask: Option<f64>) {
        match (self.lowest, best_ask) {
            (None, Some(a)) => self.lowest = Some(a),
            (Some(cur), Some(a)) if a < cur => self.lowest = Some(a),
            _ => {}
        }
    }
}

/// 内存 key:(underlying, window_end_ts, side) -> tracker。滚动后 evict。
/// HashMap 的 key 用 String 拼接(underlying|window_end|side)便于测试与序列化。
pub struct Recorder {
    trackers: HashMap<String, LowestTracker>,
}

fn key(underlying: &str, window_end_ts: i64, side: &str) -> String {
    format!("{underlying}|{window_end_ts}|{side}")
}

impl Recorder {
    pub fn new() -> Self { Self { trackers: HashMap::new() } }

    pub fn update_lowest(&mut self, underlying: &str, window_end_ts: i64, side: &str, best_ask: Option<f64>) {
        let k = key(underlying, window_end_ts, side);
        self.trackers.entry(k).or_insert_with(LowestTracker::new).update(best_ask);
    }

    /// 取某期某 underlying 的 (up_lowest, down_lowest)。无记录返回 (None, None)。
    pub fn lowests(&self, underlying: &str, window_end_ts: i64) -> (Option<f64>, Option<f64>) {
        let up = self.trackers.get(&key(underlying, window_end_ts, "up")).and_then(|t| t.lowest);
        let dn = self.trackers.get(&key(underlying, window_end_ts, "down")).and_then(|t| t.lowest);
        (up, dn)
    }

    /// 结算:写 comeback_dist(winner 的盘中最低 best_ask)+ 更新动态阈值。
    /// winner_lowest 取 winner_side 对应 tracker 的最低值;tracker 无记录时写 0.0
    /// (该期该方向从未收到盘口,记录 0 供调优分析,不致污染阈值——0 在分布最低端)。
    /// 注:window 参数在 Task 6 Step 3a 加入(从硬编码 50 改为透传 cfg.comeback.window)。
    /// 本 task 先用硬编码 50,Task 6 会改签名加 window 参数并同步更新本 task 的测试调用。
    pub fn settle(&mut self, store: &Store, underlying: &str, window_end_ts: i64,
                  winner_side: &str, yes_final: f64, now: i64, window: i64) -> Result<()> {
        let (up_l, dn_l) = self.lowests(underlying, window_end_ts);
        let winner_lowest = match winner_side {
            "up" => up_l.unwrap_or(0.0),
            _ => dn_l.unwrap_or(0.0),
        };
        store.insert_comeback_dist(window_end_ts, underlying, winner_side, winner_lowest, yes_final, now)?;
        update_threshold(store, underlying, window, now)?;
        Ok(())
    }

    /// 退役旧窗口 tracker(结算写入已完成,内存可释放)。
    pub fn evict(&mut self, window_end_ts: i64) {
        self.trackers.retain(|_, _| true); // 占位;真正 evict 按时间戳见下
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracker_only_descends() {
        let mut t = LowestTracker::new();
        assert_eq!(t.lowest, None);
        t.update(Some(0.40)); assert_eq!(t.lowest, Some(0.40));
        t.update(Some(0.30)); assert_eq!(t.lowest, Some(0.30));
        t.update(Some(0.35)); assert_eq!(t.lowest, Some(0.30)); // 不升
        t.update(None); assert_eq!(t.lowest, Some(0.30)); // 空盘口不更新
        t.update(Some(0.20)); assert_eq!(t.lowest, Some(0.20));
    }

    #[test]
    fn recorder_tracks_two_sides_independently() {
        let mut r = Recorder::new();
        r.update_lowest("eth", 1000, "up", Some(0.40));
        r.update_lowest("eth", 1000, "up", Some(0.30));
        r.update_lowest("eth", 1000, "down", Some(0.45));
        let (up, dn) = r.lowests("eth", 1000);
        assert_eq!(up, Some(0.30));
        assert_eq!(dn, Some(0.45));
    }

    #[test]
    fn recorder_no_record_returns_none() {
        let r = Recorder::new();
        assert_eq!(r.lowests("btc", 999), (None, None));
    }

    #[test]
    fn settle_writes_dist_and_threshold() {
        let store = Store::open(":memory:").unwrap();
        let mut r = Recorder::new();
        r.update_lowest("eth", 1000, "up", Some(0.30));
        r.update_lowest("eth", 1000, "up", Some(0.20)); // up 最低 0.20
        r.update_lowest("eth", 1000, "down", Some(0.40));
        r.settle(&store, "eth", 1000, "up", 1.0, 1500, 50).unwrap();
        // comeback_dist 一行,winner=up,lowest=0.20
        let (ws, u, ws_side, lowest, yf): (i64, String, String, f64, f64) = store.conn
            .query_row("SELECT window_end_ts, underlying, winner_side, winner_lowest_ask, yes_final FROM comeback_dist", [],
                       |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))).unwrap();
        assert_eq!(ws, 1000);
        assert_eq!(u, "eth");
        assert_eq!(ws_side, "up");
        assert!((lowest - 0.20).abs() < 1e-9);
        assert!((yf - 1.0).abs() < 1e-9);
        // 阈值已更新(1 期样本)
        let (_, n) = store.load_comeback_threshold("eth").unwrap().unwrap();
        assert_eq!(n, 1);
    }

    #[test]
    fn settle_with_no_tracker_records_zero() {
        // 结算时该方向从未收到盘口 -> 写 0.0(调优分析,不抛错)
        let store = Store::open(":memory:").unwrap();
        let mut r = Recorder::new();
        r.settle(&store, "eth", 1000, "up", 1.0, 1500, 50).unwrap();
        let lowest: f64 = store.conn.query_row(
            "SELECT winner_lowest_ask FROM comeback_dist WHERE underlying='eth'", [], |r| r.get(0),
        ).unwrap();
        assert!((lowest - 0.0).abs() < 1e-9);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd rust && cargo test --lib recorder::tests`
Expected: FAIL — 模块未在 `main.rs` 声明。

- [ ] **Step 3: Register the module + clean up placeholder**

在 `main.rs` 顶部 `mod comeback;` 之后加:

```rust
mod recorder;
```

修复 `recorder.rs` 的 `settle` 方法里的占位代码:删掉第一个 `let winner_lowest = self.lowests(...).0.unwrap_or(0.0);` 行(测试里的"修正"块保留,占位删除)。最终 `settle` 体:

```rust
    pub fn settle(&mut self, store: &Store, underlying: &str, window_end_ts: i64,
                  winner_side: &str, yes_final: f64, now: i64) -> Result<()> {
        let winner_lowest = {
            let (up_l, dn_l) = self.lowests(underlying, window_end_ts);
            match winner_side {
                "up" => up_l.unwrap_or(0.0),
                _ => dn_l.unwrap_or(0.0),
            }
        };
        store.insert_comeback_dist(window_end_ts, underlying, winner_side, winner_lowest, yes_final, now)?;
        update_threshold(store, underlying, 50, now)?;
        Ok(())
    }
```

并修复 `evict`(删占位,实现真正的退役——保留 window_end_ts >= 给定值的):

```rust
    /// 退役旧窗口 tracker(结算写入已完成,内存可释放)。
    /// 保留 window_end_ts >= keep_from 的 tracker(结算滞后窗口仍在用)。
    pub fn evict(&mut self, keep_from: i64) {
        self.trackers.retain(|k, _| {
            k.split('|').nth(1).and_then(|s| s.parse::<i64>().ok()).map_or(true, |ts| ts >= keep_from)
        });
    }
```

> 注:`update_threshold` 里的 `50` 是硬编码窗口大小。后续 Task 6 装配时改从 config 读。本 task 为保持 recorder 自包含先用常量,Task 6 会改为接收 `ComebackCfg` 参数。但为避免改签名,这里保持 `50`——记录器写分布与阈值更新的窗口必须一致,Task 6 装配时把 `comeback::update_threshold` 的 `window` 参数从 recorder 透传(见 Task 6 接口)。

- [ ] **Step 4: Run test to verify it passes**

Run: `cd rust && cargo test --lib recorder::tests`
Expected: PASS(4 tests)

- [ ] **Step 5: Commit**

```bash
cd /c/Users/sibei/polymarket-sweep
git add rust/src/recorder.rs rust/src/main.rs
git commit -m "feat(recorder): per-window lowest-ask tracking + settle writes dist"
```

---

## Task 6: 主循环装配——扫尾停用、双模块接线

**Files:**
- Modify: `rust/src/main.rs`(主循环 `main()` 装配 comeback 双模块,扫尾策略门控禁用)
- Modify: `rust/src/recorder.rs`(`settle` 接收 window 参数,不再硬编码 50)
- Modify: `rust/src/comeback.rs`(`decide_buy` 已接收 cfg;新增 `comeback_cfg_from()` 转换)
- Test: `rust/src/main.rs` 的 `mod tests`(新增装配测试)

**Interfaces:**
- Consumes: Task 1-5 全部产出
- Produces: 主循环 `main()` 里 comeback 双模块接线(无新公开 API,改动在 main 内部)

> 这是最大的装配 task。现有 `main.rs` 1964 行,扫尾策略逻辑深度耦合在主循环。本 task 的策略:**不删扫尾代码**(YAGNI 重组大循环风险高),改为**门控禁用**——`[comeback] enabled=true` 时跳过扫尾信号链路(`compute_signal`/`entry_gate`/TWAP 门),只跑 comeback 路径。扫尾相关 `use` 语句标 `#[allow(unused)]` 避免 dead-code warning。

- [ ] **Step 1: Write the failing test**

在 `main.rs` 的 `mod tests` 末尾加一个装配 smoke 测试(验证 comeback 装配纯函数 + 配置加载):

```rust
    #[test]
    fn comeback_config_loads_and_decides() {
        // 装配 smoke:config [comeback] 加载 + decide_buy 在实盘阈值下产生 Buy
        let cfg_path = concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml");
        let cfg = Config::load(cfg_path).expect("load config");
        assert!(cfg.comeback.enabled);
        let cb_cfg = comeback::ComebackCfg {
            tier1_max: cfg.comeback.tier1_max, tier1_size: cfg.comeback.tier1_size,
            tier2_max: cfg.comeback.tier2_max, tier2_size: cfg.comeback.tier2_size,
            tier3_size: cfg.comeback.tier3_size, window: cfg.comeback.window,
        };
        // best_ask=0.10 < 0.15 -> tier1 $5
        let d = comeback::decide_buy(0.10, Some(0.345), false, &cb_cfg);
        assert_eq!(d, comeback::ComebackDecision::Buy { size: 5.0, tier: 1 });
        // best_ask=0.40 > 阈值 -> Skip
        let d2 = comeback::decide_buy(0.40, Some(0.345), false, &cb_cfg);
        assert!(matches!(d2, comeback::ComebackDecision::Skip{..}));
    }
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd rust && cargo test --lib comeback_config_loads_and_decides`
Expected: FAIL — `comeback::ComebackCfg` 字段访问可能报私有(若 Task 3 字段未 `pub`),或 `Config::load` 无 `comeback` 字段(Task 4 未生效)。若已通过则跳到 Step 4。

- [ ] **Step 3: Wire double-module into main loop**

这是核心装配。改动分三处:

**(a) recorder.rs 的 settle 接收 window 参数**(去掉硬编码 50):

签名改为 `pub fn settle(&mut self, store: &Store, underlying: &str, window_end_ts: i64, winner_side: &str, yes_final: f64, now: i64, window: i64) -> Result<()>`,把 `update_threshold(store, underlying, 50, now)` 改为 `update_threshold(store, underlying, window, now)`。同步更新 Task 5 的 4 个测试调用(加 `, 50` 参数)。

**(b) main.rs 顶部新增 comeback 状态**(在 `main()` 内,`let mut bought_conditions` 附近):

```rust
    // --- comeback 双模块装配(扫尾策略停用时启用)---
    let cb_enabled = cfg.comeback.enabled;
    let cb_cfg = if cb_enabled {
        Some(comeback::ComebackCfg {
            tier1_max: cfg.comeback.tier1_max, tier1_size: cfg.comeback.tier1_size,
            tier2_max: cfg.comeback.tier2_max, tier2_size: cfg.comeback.tier2_size,
            tier3_size: cfg.comeback.tier3_size, window: cfg.comeback.window,
        })
    } else { None };
    let mut recorder = recorder::Recorder::new();
    // 幂等触发记录:HashSet<(window_end_ts, underlying, side)> 重启从 sim_fills 恢复
    let mut cb_triggered: HashSet<(i64, String, String)> = HashSet::new();
    // 启动时从 sim_fills 恢复本期已触发的组合(避免重启重复下单)
    for fill in store.recent_comeback_fills_today()? {
        cb_triggered.insert((fill.0, fill.1, fill.2));
    }
```

**(c) 主循环 MarketEvent 分发**(在 `MarketEvent::Book { asset_id, book }` 分支内):

现有扫尾逻辑用 `if !cb_enabled { ...扫尾信号链路... }` 包裹(或 `if cb_enabled { comeback路径 } else { 扫尾路径 }`)。comeback 路径:

```rust
        if let Some(ref cb) = cb_cfg {
            if let Some(ba) = book.best_ask {
                if let Some((cond, w, side)) = asset_to_ctx.get(asset_id) {
                    // (1) 数据积累:recorder 跟踪最低 best_ask
                    recorder.update_lowest(&w.underlying, w.end_ts, side, Some(ba));
                    // (2) 实盘模拟:阈值读取 + 三档判定 + 幂等
                    let threshold = store.load_comeback_threshold(&w.underlying)?.map(|(p, _)| p);
                    let already = cb_triggered.contains(&(w.end_ts, w.underlying.clone(), side.to_string()));
                    let d = comeback::decide_buy(ba, threshold, already, cb);
                    if let comeback::ComebackDecision::Buy { size, tier } = d {
                        // 风控(独立 RiskState,daily_stop=0 不停摆)
                        match risk.check(&cfg.strategy, now_ts, size) {
                            GateResult::Allow => {
                                let fill = broker.place_buy(asset_id, cond, size, ba, ba, book.best_ask_size).await?;
                                cb_triggered.insert((w.end_ts, w.underlying.clone(), side.to_string()));
                                // 落库 sim_fills + sim_positions(标记 comeback 来源:side 记 tier)
                                store.transaction(|c| {
                                    Store::insert_fill_conn(c, &Fill {
                                        ts: now_ts, condition_id: cond.clone(), asset: asset_id.clone(),
                                        side: format!("CB_T{}", tier), size, price: ba, outcome: side.into(),
                                        window_end_ts: w.end_ts, underlying: w.underlying.clone(), minutes: w.minutes,
                                    })?;
                                    Store::upsert_position_conn(c, cond, asset_id, side, size, ba, "OPEN", now_ts, 0)?;
                                    Ok(())
                                })?;
                                tracing::info!(
                                    "comeback BUY {side} {size}@{ba:.3} tier{tier} {u} end={e} thresh={th:?}",
                                    u = w.underlying, e = w.end_ts, th = threshold);
                            }
                            GateResult::Reject { reason } => {
                                tracing::debug!("comeback risk reject: {reason}");
                            }
                        }
                    }
                }
            }
        }
```

在 `MarketEvent::MarketResolved { winning_asset_id, .. }` 分支内,comeback 路径结算:

```rust
        if let Some(ref _cb) = cb_cfg {
            // 找到该 winning_asset 对应的 (underlying, window_end_ts, side)
            if let Some((cond, w, side)) = asset_to_ctx.get(&winning_asset_id) {
                let winner_side = side.clone(); // winning_asset_id 对应的 side 即 winner
                let yes_final = if winner_side == "up" { 1.0 } else { 0.0 };
                recorder.settle(&store, &w.underlying, w.end_ts, &winner_side, yes_final, now_ts, _cb.window)?;
                tracing::info!("comeback settle {u} end={e} winner={w_side}",
                    u = w.underlying, e = w.end_ts, w_side = winner_side);
            }
        }
```

> 注:`asset_to_ctx` 已存在(扫尾策略用),值为 `(String /*cond_id*/, WindowState, String /*side*/)`,复用。`risk` 是 `RiskState`(Task 里 daily_stop=0 来自 `cfg.strategy.daily_stop`,需在 toml 里把 `[strategy] daily_stop` 改 0.0,见 Step 3d)。`now_ts` 是主循环当前墙钟。

**(d) config/strategy.toml**:把 `[strategy]` 段的 `daily_stop = 6.0` 改为 `daily_stop = 0.0`(模拟期不停摆)。`[twap]` 段保留不动(不加载)。

**(e) store.rs 新增 `recent_comeback_fills_today`**(重启恢复幂等集):

```rust
    /// 读取今日 sim_fills 中 side 以 "CB_T" 开头的(comeback 触发记录),
    /// 返回 (window_end_ts, underlying, side) 用于恢复幂等集。
    /// 按 ts 降序取最近 100 条(单日不会超 100 次触发)。
    pub fn recent_comeback_fills_today(&self) -> Result<Vec<(i64, String, String)>> {
        let mut stmt = self.conn.prepare(
            "SELECT window_end_ts, underlying, side FROM sim_fills
             WHERE side LIKE 'CB_T%' ORDER BY ts DESC LIMIT 100",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        let mut out = Vec::new();
        for row in rows { out.push(row?); }
        Ok(out)
    }
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd rust && cargo test --lib comeback_config_loads_and_decides`
Expected: PASS

- [ ] **Step 5: Run full test suite + build**

Run: `cd rust && cargo build 2>&1 | tail -20 && cargo test --lib 2>&1 | tail -20`
Expected: build 成功(可能有 `#[allow(unused)]` 警告,扫尾 use 语句标 allow);全部测试 PASS。

- [ ] **Step 6: Commit**

```bash
cd /c/Users/sibei/polymarket-sweep
git add rust/src/main.rs rust/src/recorder.rs rust/src/store.rs config/strategy.toml
git commit -m "feat(main): wire comeback recorder+trader into main loop, disable sweep"
```

---

## Task 7: 集成验证 + 看板最小增量

**Files:**
- Modify: `python/dashboard/app.py`(新增 `/api/comeback/*` 端点)
- Modify: `python/dashboard/templates` 或 static(阈值/触发/盈亏只读面板)
- Test: 手动验证(启动 bot 跑 1-2 期 ETH)

**Interfaces:**
- Consumes: `comeback_dist`、`comeback_threshold`、`sim_fills`(side LIKE 'CB_T%')

- [ ] **Step 1: Add dashboard comeback endpoints**

在 `python/dashboard/app.py` 加 3 个只读端点(复用现有 DB 连接模式):

```python
@app.get("/api/comeback/threshold")
async def cb_threshold():
    rows = db.query("SELECT underlying, percentile_15, sample_size, updated_ts FROM comeback_threshold ORDER BY underlying")
    return {"thresholds": [dict(r) for r in rows]}

@app.get("/api/comeback/dist")
async def cb_dist(limit: int = 100):
    rows = db.query("SELECT window_end_ts, underlying, winner_side, winner_lowest_ask, yes_final FROM comeback_dist ORDER BY window_end_ts DESC LIMIT ?", [limit])
    return {"dist": [dict(r) for r in rows]}

@app.get("/api/comeback/fills")
async def cb_fills():
    rows = db.query("SELECT ts, underlying, side, size, price, window_end_ts FROM sim_fills WHERE side LIKE 'CB_T%' ORDER BY ts DESC LIMIT 100")
    return {"fills": [dict(r) for r in rows]}
```

> 精确签名以现有 `python/dashboard/app.py` 的 db 访问模式为准(可能是 `db.query` 或 `conn.execute`)。实现时先读 `app.py` 看现有 `/api/live/*` 端点怎么写 DB 调用,复用同模式。

- [ ] **Step 2: Add minimal dashboard panel**

在现有 dashboard HTML 加一个 "COMEBACK" 区块(阈值表 + 最近触发列表),复用现有轮询/ECharts 模式。具体实现照搬 `/api/live/missed` 面板的 fetch+render 结构。

- [ ] **Step 3: Manual integration run**

```bash
# 删除 STOP(若在)
rm -f STOP
# 启动 bot(paper 模式,无需 sidecar/twap)
cd rust && cargo build && cd ..
./rust/target/debug/sweep-core
# 另开窗口启动看板
PYTHONPATH=python python -m uvicorn dashboard.app:app --app-dir python --port 8000
```

观察日志:
- `comeback BUY ...` 或 `comeback settle ...` 出现
- `http://127.0.0.1:8000/api/comeback/threshold` 返回阈值
- 跑 1-2 期 ETH 5m 窗口,确认 `comeback_dist` 表有结算行写入

- [ ] **Step 4: Commit**

```bash
cd /c/Users/sibei/polymarket-sweep
git add python/dashboard/
git commit -m "feat(dashboard): comeback threshold/dist/fills endpoints + panel"
```

---

## Self-Review 总结

**Spec 覆盖:** §1 架构(Task 6)、§2 数据模型(Task 1)、§3 信号逻辑(Task 2+3)、§4 冷启动(Task 2/3 的 None 分支 + 测试)、§5 风控结算(Task 6 的 risk.check + recorder.settle)、§6 PaperBroker(Task 6 复用)、§7 组件清单(全)、§8 配置(Task 4)、§9 测试(每 task TDD)、§10 非目标(无 sidecar/twap/collector)。

**关键依赖链:** Task1(DB) → Task2(percentile) → Task3(信号) → Task4(config) → Task5(recorder) → Task6(装配) → Task7(看板)。Task 2/3/4 可并行(都只依赖 Task 1)。

**已知简化(实现时注意):**
1. `recorder.settle` 的 `window` 参数从硬编码 50 改为 Task 6 装配时透传 `cfg.comeback.window`(Task 5 测试调用需同步加参数,已在 Task 6 Step 3a 说明)。
2. `comeback_dist` 永久累积——`recent_winner_lowests` 的 SQL `LIMIT ?2` 参数是 i64,rusqlite 传 `window`(i64)即可。
3. `daily_stop=0.0` 在 `[strategy]` 段(复用现有 `rules.rs`,不新加 comeback 专用 RiskState——独立实例的需求在 §5 提了,但 paper 模式 + daily_stop=0 下,复用现有 `risk: RiskState` 单实例即可,无需第二实例,因为扫尾已停用。若后续两策略并存再拆)。

---

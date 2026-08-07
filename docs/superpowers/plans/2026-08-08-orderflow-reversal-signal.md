# 订单流反转信号 + 6 路策略矩阵 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 给 comeback 加订单流反转门(L2 深度失衡 + 中间价时序动量),重构为 6 路并行 paper 矩阵度量"订单流门 / 下单方式 / 品种"三变量,并落地止血基线。

**Architecture:** 6 路独立 PaperBroker(各 $10000);订单流门仅在 C 路(CMCB/CMCE/CMCBS/CMCES)作反转确认 fail-closed;6 路分发抽纯函数 `decide_matrix`(可单测),`main.rs` 只做 IO 编排;止血(只买 up / min_entry 0.15 / 下架 XRP·SOL / 删 B)6 路共享。

**Tech Stack:** Rust(tokio + serde + rusqlite + tokio-tungstenite),Python FastAPI + ECharts。

**Spec:** `docs/superpowers/specs/2026-08-08-orderflow-reversal-signal-design.md`

## Global Constraints

- `broker.mode = "paper"`;`daily_stop = 0.0`(不设止损)。
- 6 marker:`CMA` `CMAS` `CMCB` `CMCE` `CMCBS` `CMCES`;`sim_pnl.strategy` tag = marker 去 `CM` 前缀(`A` `AS` `CB` `CE` `CBS` `CES`)。
- 股数档:T1=50 / T2=15 / T3=5,成交 <5 股撤单。
- `min_entry_price = 0.15`;订单流首版 `theta_depth=1.5` / `n_levels=5` / `mid_window=10` / `mid_eps=0.0`。
- `underlyings = ["btc","eth"]`;只买 up(down 仍 `update_lowest` 不买)。
- 改 Rust 须先 STOP 停 bot 再 `cd rust && cargo build`(exe 锁);改 toml 重启即生效。
- 测试:`cd rust && cargo test -- <module>`;`PYTHONPATH=python pytest`。conventional commits,无 attribution。

## File Structure

| 文件 | 责任 | 任务 |
|---|---|---|
| `rust/src/orderflow.rs`(新) | `MidRingBuffer` + `reversal_confirmed` 纯函数 | T1 |
| `rust/src/matrix.rs`(新) | `decide_matrix` 6 路决策纯函数 + 类型 | T5 |
| `rust/src/comeback.rs` | `min_entry_price` 过滤 + `shares_for_tier` | T2 |
| `rust/src/ws/market.rs` | `OrderBook` 加累计深度;book 解析前 N 档 | T3 |
| `rust/src/config.rs` | `[orderflow]` 段 + comeback 新字段 + validate | T4 |
| `rust/src/main.rs` | 删 B;6 PaperBroker;调 decide_matrix;MidRingBuffer per asset;止血;股数≥5 | T6 |
| `rust/src/store.rs` | marker 前缀幂等恢复 + sim_pnl 6 tag 映射 | T7 |
| `python/dashboard/app.py` + `comeback.html` | 6 路对比 | T8 |
| `config/strategy.toml` | 下架 XRP/SOL + 新参数 | T9 |

> **关键简化:** `Broker::place_buy(size=份数)` 已存在,股数档直接复用(传 `shares_for_tier(tier)`),**无需新增 broker 方法**。USDC 档用 `place_buy_stake`,股数档用 `place_buy`。≥5 股撤单在 main.rs(对称现有 <$1 撤单)。

---

## Task 1: orderflow.rs — MidRingBuffer + reversal_confirmed

**Files:** Create `rust/src/orderflow.rs`;Modify `rust/src/main.rs`(加 `mod orderflow;`)

**Interfaces:**
- Produces: `MidRingBuffer::new(cap)/push(mid)/len()/momentum()`;`OrderFlowCfg`;`ReversalDecision`;`reversal_confirmed(cum_bid, cum_ask, mids, cfg)`

- [ ] **Step 1: 注册模块** — 在 `main.rs` 的 `mod comeback;` 旁加 `mod orderflow;`

- [ ] **Step 2: 写失败测试**(文件末尾 `#[cfg(test)] mod tests`)

```rust
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn mid_buffer_momentum_positive_when_rising() {
        let mut m = MidRingBuffer::new(4);
        for v in [0.10, 0.12, 0.14, 0.16] { m.push(v); }
        assert!(m.momentum().unwrap() > 0.0); // 后半均值 0.15 > 前半 0.11
    }
    #[test]
    fn mid_buffer_momentum_none_when_not_full() {
        let mut m = MidRingBuffer::new(4);
        m.push(0.1); m.push(0.2);
        assert!(m.momentum().is_none()); // 样本不足 cap
    }
    #[test]
    fn reversal_needs_both_depth_and_momentum() {
        let cfg = OrderFlowCfg { theta_depth: 1.5, n_levels: 5, mid_window: 4, mid_eps: 0.0 };
        let mut mids = MidRingBuffer::new(4);
        for v in [0.10, 0.12, 0.14, 0.16] { mids.push(v); }
        // 深度足 + 动量正 -> Confirmed
        assert!(matches!(reversal_confirmed(300.0, 100.0, &mids, &cfg), ReversalDecision::Confirmed));
        // 深度不足 -> NoDepth
        assert!(matches!(reversal_confirmed(100.0, 100.0, &mids, &cfg), ReversalDecision::NoDepth(_)));
        // 动量不足(下跌) -> NoMomentum
        let mut down = MidRingBuffer::new(4);
        for v in [0.16, 0.14, 0.12, 0.10] { down.push(v); }
        assert!(matches!(reversal_confirmed(300.0, 100.0, &down, &cfg), ReversalDecision::NoMomentum(_)));
    }
}
```

- [ ] **Step 3: 验证失败** — `cd rust && cargo test -- orderflow` → 编译失败(类型未定义)

- [ ] **Step 4: 实现**(文件顶部)

```rust
//! 订单流反转信号:L2 盘口深度失衡 + 中间价时序动量。纯函数,可单测。
use std::collections::VecDeque;

#[derive(Debug, Clone)]
pub struct OrderFlowCfg {
    pub theta_depth: f64,  // 深度失衡阈值(累计 bid/ask > 此值)
    pub n_levels: usize,   // 累计档数
    pub mid_window: usize, // 中间价时序窗口
    pub mid_eps: f64,      // 动量正向容差
}

#[derive(Debug, PartialEq)]
pub enum ReversalDecision {
    Confirmed,
    NoDepth(f64),     // 实际深度比
    NoMomentum(f64),  // 实际动量(后半-前半)
}

/// 每 asset 的中间价时序 ring buffer。momentum = 后半段均值 - 前半段均值。
/// 样本数 < cap 返回 None(不足以判断趋势)。
pub struct MidRingBuffer { buf: VecDeque<f64>, cap: usize }

impl MidRingBuffer {
    pub fn new(cap: usize) -> Self { Self { buf: VecDeque::with_capacity(cap), cap } }
    pub fn push(&mut self, mid: f64) {
        if self.buf.len() == self.cap { self.buf.pop_front(); }
        self.buf.push_back(mid);
    }
    pub fn len(&self) -> usize { self.buf.len() }
    /// 后半均值 - 前半均值;样本 < cap 返回 None。
    pub fn momentum(&self) -> Option<f64> {
        if self.buf.len() < self.cap || self.cap < 2 { return None; }
        let v: Vec<f64> = self.buf.iter().copied().collect();
        let half = v.len() / 2;
        let front: f64 = v[..half].iter().sum::<f64>() / half.max(1) as f64;
        let back: f64 = v[half..].iter().sum::<f64>() / (v.len() - half).max(1) as f64;
        Some(back - front)
    }
}

/// 两条件 AND,fail-closed。cum_bid/cum_ask 为前 N 档累计深度。
pub fn reversal_confirmed(cum_bid: f64, cum_ask: f64, mids: &MidRingBuffer,
                          cfg: &OrderFlowCfg) -> ReversalDecision {
    if cum_ask <= 0.0 { return ReversalDecision::NoDepth(0.0); }
    let ratio = cum_bid / cum_ask;
    if ratio <= cfg.theta_depth { return ReversalDecision::NoDepth(ratio); }
    match mids.momentum() {
        Some(m) if m > cfg.mid_eps => ReversalDecision::Confirmed,
        Some(m) => ReversalDecision::NoMomentum(m),
        None => ReversalDecision::NoMomentum(0.0), // 样本不足视为未确认
    }
}
```

- [ ] **Step 5: 验证通过** — `cd rust && cargo test -- orderflow` → 3 passed
- [ ] **Step 6: Commit** — `git add rust/src/orderflow.rs rust/src/main.rs && git commit -m "feat(orderflow): reversal signal (depth imbalance + mid momentum)"`



---

## Task 2: comeback.rs — min_entry_price 过滤 + shares_for_tier

**Files:** Modify `rust/src/comeback.rs`

**Interfaces:**
- Produces: `ComebackCfg` 加 `min_entry_price: f64`;`decide_buy` 先过 `min_entry_price`;新函数 `shares_for_tier(tier: u8) -> u32`

- [ ] **Step 1: 写失败测试**(加到 comeback.rs 的 `mod tests`)

```rust
    #[test]
    fn decide_buy_skips_below_min_entry() {
        let mut c = cfg();
        c.min_entry_price = 0.15;
        let d = decide_buy(0.10, Some(0.345), false, &c);
        assert!(matches!(d, ComebackDecision::Skip { reason } if reason.contains("深跌")));
    }
    #[test]
    fn shares_for_tier_mapping() {
        assert_eq!(shares_for_tier(1), 50);
        assert_eq!(shares_for_tier(2), 15);
        assert_eq!(shares_for_tier(3), 5);
    }
```

- [ ] **Step 2: 验证失败** — `cd rust && cargo test -- comeback` → 编译失败
- [ ] **Step 3: 实现**
  - `ComebackCfg` 加字段(在 `window` 后):`pub min_entry_price: f64,`
  - `decide_buy` 在 `already_triggered` 检查后、`tier_size` 前插入深跌死区 Skip
  - 加函数 `shares_for_tier(tier: u8) -> u32`:`match tier { 1 => 50, 2 => 15, _ => 5 }`
  - 更新 `cfg()` helper:加 `min_entry_price: 0.15,`
- [ ] **Step 4: 验证通过** — `cd rust && cargo test -- comeback` → 全 passed
- [ ] **Step 5: Commit** — `git add rust/src/comeback.rs && git commit -m "feat(comeback): min_entry_price floor + shares_for_tier"`

---

## Task 3: ws/market.rs — OrderBook 累计深度

**Files:** Modify `rust/src/ws/market.rs`

- [ ] **Step 1: 写失败测试**(market.rs `mod tests`,复用 capture_sink/recv_loop):注入含 2 档 bids/2 档 asks 的 book 事件,断言 `book.cum_bid_depth==300.0`、`book.cum_ask_depth==200.0`
- [ ] **Step 2: 验证失败** — `cd rust && cargo test -- market` → 编译失败
- [ ] **Step 3: 实现**
  - 顶部加 `const DEPTH_LEVELS: usize = 5;`;`OrderBook` 加 `pub cum_bid_depth: f64, pub cum_ask_depth: f64,`(Default 补 0.0)
  - 重写 book 解析块:先 `filter_map` 收集 bids/asks 的 `(price,size)` 向量 → `best_bid`=max、asks 升序取首档为 best_ask、bids 降序取前 N 档累计为 cum_bid_depth、asks 升序取前 N 档累计为 cum_ask_depth
- [ ] **Step 4: 验证通过** — `cd rust && cargo test -- market` → 全 passed
- [ ] **Step 5: Commit** — `git add rust/src/ws/market.rs && git commit -m "feat(ws): cumulative L2 depth in OrderBook"`

---

## Task 4: config.rs — [orderflow] 段 + comeback 新字段 + validate

**Files:** Modify `rust/src/config.rs`;`config/strategy.toml`

- [ ] **Step 1: 写失败测试**(config.rs `mod tests`):`parse_orderflow_section`(断言 orderflow.enabled/theta_depth=1.5/mid_window=10;comeback.min_entry_price=0.15/t2_shares=15)+ `validate_rejects_shares_below_5`(t3_shares=3 → validate err)
- [ ] **Step 2: 验证失败** — `cd rust && cargo test -- config` → 失败
- [ ] **Step 3: 实现**
  - `Comeback` 加 `min_entry_price`/`t1_shares`/`t2_shares`/`t3_shares` + 默认(0.15/50/15/5);`Default for Comeback` 同步
  - 新 `OrderFlow` struct(enabled/theta_depth/n_levels/mid_window/mid_eps)+ 默认值 + `impl Default`;`Config` 加 `#[serde(default)] pub orderflow: OrderFlow`
  - `validate()` 加:`t*_shares >= 5` 与 `min_entry_price ∈ [0,1)` 检查
- [ ] **Step 4: 更新 strategy.toml**(加 `[orderback]` 段与 comeback 新字段;完整 toml 见 Task 9)
- [ ] **Step 5: 验证通过** — `cd rust && cargo test -- config` → passed
- [ ] **Step 6: Commit** — `git add rust/src/config.rs config/strategy.toml && git commit -m "feat(config): [orderflow] section + comeback min_entry/shares + validate"`


---

## Task 5: matrix.rs — decide_matrix 6 路决策纯函数(关键)

**Files:** Create `rust/src/matrix.rs`;Modify `rust/src/main.rs`(加 `mod matrix;`)

**Interfaces:**
- Consumes: T1 `reversal_confirmed`/`OrderFlowCfg`/`MidRingBuffer`;T2 `decide_buy`/`ComebackCfg`/`shares_for_tier`
- Produces: `BuyKind`/`MatrixAction`/`MatrixOutcome`/`TriggerState`/`decide_matrix()`

- [ ] **Step 1: 注册模块** — `main.rs` 加 `mod matrix;`
- [ ] **Step 2: 写失败测试**(matrix.rs 末尾)

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::comeback::ComebackCfg;
    use crate::orderflow::{MidRingBuffer, OrderFlowCfg};

    fn cb() -> ComebackCfg {
        ComebackCfg { tier1_max: 0.15, tier1_size: 5.0, tier2_max: 0.25, tier2_size: 3.0,
                      tier3_size: 1.0, window: 50, min_entry_price: 0.15 }
    }
    fn of() -> OrderFlowCfg { OrderFlowCfg { theta_depth: 1.5, n_levels: 5, mid_window: 4, mid_eps: 0.0 } }
    fn rising_mids() -> MidRingBuffer { let mut m = MidRingBuffer::new(4); for v in [0.10,0.12,0.14,0.16] { m.push(v); } m }

    #[test]
    fn all_skip_when_below_threshold() {
        // ask=0.40 > 阈值 0.345 -> 6 路全 Skip
        let out = decide_matrix(0.40, 300.0, 100.0, &rising_mids(), Some(0.345), "btc",
                                &TriggerState::default(), &cb(), &of(), true);
        assert_eq!(out.len(), 6);
        assert!(out.iter().all(|o| matches!(o, MatrixOutcome::Skip { .. })));
    }
    #[test]
    fn btc_no_gate_confirmation_buys_a_lanes_only() {
        // ask=0.20 跌破阈值 0.345 + btc + 订单流确认:
        // CMA/CMAS(无门,全品种) + CMCB/CMCBS(门确认,btc) -> Trade;CMCE/CMCES(品种eth) -> Skip
        let out = decide_matrix(0.20, 300.0, 100.0, &rising_mids(), Some(0.345), "btc",
                                &TriggerState::default(), &cb(), &of(), true);
        let trades: Vec<&str> = out.iter().filter_map(|o| match o {
            MatrixOutcome::Trade(a) => Some(a.marker), _ => None }).collect();
        assert_eq!(trades, vec!["CMA", "CMAS", "CMCB", "CMCBS"]);
    }
    #[test]
    fn c_lanes_skip_when_gate_unconfirmed() {
        // 订单流未确认(深度不足):C 路 Skip,A/AS 仍 Trade
        let out = decide_matrix(0.20, 100.0, 100.0, &rising_mids(), Some(0.345), "btc",
                                &TriggerState::default(), &cb(), &of(), true);
        let trades: Vec<&str> = out.iter().filter_map(|o| match o {
            MatrixOutcome::Trade(a) => Some(a.marker), _ => None }).collect();
        assert_eq!(trades, vec!["CMA", "CMAS"]);
    }
    #[test]
    fn shares_lane_uses_share_kind() {
        let out = decide_matrix(0.20, 300.0, 100.0, &rising_mids(), Some(0.345), "btc",
                                &TriggerState::default(), &cb(), &of(), true);
        let cmcb = out.iter().find_map(|o| match o {
            MatrixOutcome::Trade(a) if a.marker == "CMCBS" => Some(a.kind), _ => None }).unwrap();
        assert_eq!(cmcb, BuyKind::Shares(15)); // tier2 -> 15 股
    }
    #[test]
    fn triggered_lane_skips() {
        let mut t = TriggerState::default(); t.cb = true; // CMCB 已触发
        let out = decide_matrix(0.20, 300.0, 100.0, &rising_mids(), Some(0.345), "btc",
                                &t, &cb(), &of(), true);
        let cmcb = out.iter().find(|o| matches!(o, MatrixOutcome::Trade(a) if a.marker=="CMCB")).copied();
        assert!(cmcb.is_none()); // 已触发 -> Skip
    }
}
```

- [ ] **Step 3: 验证失败** — `cd rust && cargo test -- matrix` → 编译失败
- [ ] **Step 4: 实现**(matrix.rs 顶部)

```rust
//! 6 路并行策略矩阵决策(纯函数,可单测)。main.rs 只做 IO 编排,决策逻辑在此。
use crate::comeback::{self, ComebackCfg, ComebackDecision};
use crate::orderflow::{self, MidRingBuffer, OrderFlowCfg, ReversalDecision};

pub const ALL_MARKERS: [&str; 6] = ["CMA", "CMAS", "CMCB", "CMCE", "CMCBS", "CMCES"];

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BuyKind { Usdc(f64), Shares(u32) }

#[derive(Debug, Clone, Copy)]
pub struct MatrixAction { pub marker: &'static str, pub kind: BuyKind, pub tier: u8 }

#[derive(Debug, Clone)]
pub enum MatrixOutcome {
    Trade(MatrixAction),
    Skip { marker: &'static str, reason: String },
}

/// 各路"一产品一周期一单"幂等状态(每 (window_end, underlying) 一组)。
#[derive(Debug, Clone, Copy, Default)]
pub struct TriggerState { pub a: bool, pub as_: bool, pub cb: bool, pub ce: bool, pub cbs: bool, pub ces: bool }

/// 6 路决策。仅在 outcome=="up" 调用(down 在 main.rs 过滤,只 update_lowest)。
/// 返回固定顺序 6 个 outcome(ALL_MARKERS)。共享 comeback decide_buy(含 min_entry + 阈值 + tier),
/// 订单流门由 C 路(CMCB/CMCE/CMCBS/CMCES)各自检查,A/AS 无门。
pub fn decide_matrix(
    ask: f64,
    cum_bid: f64, cum_ask: f64,
    mids: &MidRingBuffer,
    threshold: Option<f64>,
    underlying: &str,
    trig: &TriggerState,
    cb: &ComebackCfg,
    of: &OrderFlowCfg,
    of_enabled: bool,
) -> Vec<MatrixOutcome> {
    let (stake, tier) = match comeback::decide_buy(ask, threshold, false, cb) {
        ComebackDecision::Skip { reason } => {
            return ALL_MARKERS.iter()
                .map(|&m| MatrixOutcome::Skip { marker: m, reason: reason.clone() })
                .collect();
        }
        ComebackDecision::Buy { stake_usdc, tier } => (stake_usdc, tier),
    };
    let of_ok = if of_enabled {
        matches!(reversal_confirmed(cum_bid, cum_ask, mids, of), ReversalDecision::Confirmed)
    } else { false };
    // (marker, needs_gate, only_underlying, shares, triggered)
    let lanes: [(&'static str, bool, Option<&'static str>, bool, bool); 6] = [
        ("CMA",   false, None,        false, trig.a),
        ("CMAS",  false, None,        true,  trig.as_),
        ("CMCB",  true,  Some("btc"), false, trig.cb),
        ("CMCE",  true,  Some("eth"), false, trig.ce),
        ("CMCBS", true,  Some("btc"), true,  trig.cbs),
        ("CMCES", true,  Some("eth"), true,  trig.ces),
    ];
    lanes.iter().map(|&(marker, gate, only, shares, done)| {
        if done { return MatrixOutcome::Skip { marker, reason: "本期已触发".into() }; }
        if let Some(u) = only { if u != underlying {
            return MatrixOutcome::Skip { marker, reason: "品种不匹配".into() }; } }
        if gate && !of_ok {
            return MatrixOutcome::Skip { marker, reason: "订单流未确认".into() }; }
        let kind = if shares { BuyKind::Shares(comeback::shares_for_tier(tier)) }
                   else { BuyKind::Usdc(stake) };
        MatrixOutcome::Trade(MatrixAction { marker, kind, tier })
    }).collect()
}

fn reversal_confirmed(cum_bid: f64, cum_ask: f64, mids: &MidRingBuffer, of: &OrderFlowCfg)
    -> ReversalDecision { orderflow::reversal_confirmed(cum_bid, cum_ask, mids, of) }
```

- [ ] **Step 5: 验证通过** — `cd rust && cargo test -- matrix` → 5 passed
- [ ] **Step 6: Commit** — `git add rust/src/matrix.rs rust/src/main.rs && git commit -m "feat(matrix): pure decide_matrix for 6-lane dispatch"`


---

## Task 6: main.rs — 6 PaperBroker 装配 + decide_matrix 接线(集成)

**Files:** Modify `rust/src/main.rs`(comeback 分支 1053-1258 区段 + PaperBroker 声明 + settle 循环);`rust/src/matrix.rs`(补 2 辅助纯函数)

**说明:** 集成任务,核心决策已在 T5 单测。靠 `cargo build` + `cargo test`(回归)+ 重启日志验证。删 B、止血、6 路并行、独立 cash pool 全在此落地。

- [ ] **Step 1: 数据结构替换**
  - 单 `pb` → 6 个独立 `PaperBroker`(各 $10000),用 `HashMap<&'static str, PaperBroker>`(key=marker:CMA/CMAS/CMCB/CMCE/CMCBS/CMCES)
  - `cb_trig_a`/`cb_trig_b`(HashSet)→ `HashMap<(i64, String), matrix::TriggerState>`(key=(window_end, underlying))
  - 新增 `mid_bufs: HashMap<String, orderflow::MidRingBuffer>`(key=asset_id;cap=cfg.orderflow.mid_window)
  - 移除 `twap_client`(B 已删)

- [ ] **Step 2: 删除策略 B 分支** — 移除 TWAP 反转门块(旧 `reversal_confirmed` 调用 + CMB marker + risk_b)。保留 recorder/threshold 共享部分。

- [ ] **Step 3: 重写 comeback 分支骨架**
  - `recorder.update_lowest`(up/down 都跟踪,winner 视角需要)
  - 维护 mid buffer:`mid_bufs.entry(asset_id).or_insert_with(|| MidRingBuffer::new(mid_window)).push((best_bid+ask)/2)`
  - 止血:`if side != "up" { continue; }`(只买 up)
  - 调 `matrix::decide_matrix(ask, book.cum_bid_depth, book.cum_ask_depth, mid_bufs.get(&asset_id).unwrap(), threshold, &w.underlying, trig, cb, &of_cfg, of_enabled)`
  - 遍历 outcomes:`Trade(act)` → `brokers.get_mut(act.marker)` 下单(`Usdc(stake)`→`place_buy(asset, stake/ask, ask, best_ask_size)`;`Shares(n)`→`place_buy(asset, n as f64, ask, best_ask_size)`)→ 下注额下限撤单(USDC `size*price<1` / 股数 `size<5` 回滚 cash)→ 事务写 fill+position+`mark_triggered(trig, marker)`+`bought.push((size,price,ts,marker))`;`Skip` → 记 signal
  - 末尾 `continue`(不 fallthrough 扫尾)

- [ ] **Step 4: matrix.rs 补 2 辅助纯函数**(加单测)
  - `pub fn outcome_marker(o: &MatrixOutcome) -> &'static str`(Trade→action.marker,Skip→marker)
  - `pub fn mark_triggered(t: &mut TriggerState, marker: &str)`(按 marker 设 a/as_/cb/ce/cbs/ces 对应 bool)

- [ ] **Step 5: settle 路由** — MarketResolved 分支:每个 `(size,price,ts,tag)` 经 `store::marker_tag` 映射后,结算到 `brogers[marker]` 的 cash;`sim_pnl.strategy` 写映射 tag。

- [ ] **Step 6: 编译** — `cd rust && cargo build`(修 B 删除后未用 import / twap_client 引用)
- [ ] **Step 7: 回归** — `cd rust && cargo test` → 全 passed
- [ ] **Step 8: Commit** — `git add rust/src/main.rs rust/src/matrix.rs && git commit -m "feat(main): 6-lane matrix dispatch + delete B + stop-bleed + per-asset mid buffer"`

---

## Task 7: store.rs — 幂等恢复 + sim_pnl tag 映射

**Files:** Modify `rust/src/store.rs`

- [ ] **Step 1: 写失败测试** — `recent_comeback_fills_today` 返回含 6 marker 的恢复集,重启后 TriggerState 各位正确;`marker_tag` 6 映射正确
- [ ] **Step 2: 实现**
  - `recent_comeback_fills_today`:`SELECT DISTINCT window_end_ts, underlying, side FROM sim_fills WHERE side LIKE 'CM%'`(无 LIMIT,去截断),返回 `Vec<(i64, String, String)>`;main.rs 启动按 marker 填 TriggerState
  - `pub fn marker_tag(marker: &str) -> &str`(CMA→A, CMAS→AS, CMCB→CB, CMCE→CE, CMCBS→CBS, CMCES→CES)+ 单测
- [ ] **Step 3: 验证** — `cd rust && cargo test -- store` → passed
- [ ] **Step 4: Commit** — `git add rust/src/store.rs && git commit -m "feat(store): 6-marker idempotent restore + marker->tag mapping"`

---

## Task 8: dashboard — 6 路对比

**Files:** Modify `python/dashboard/app.py`;`python/dashboard/static/comeback.html`

- [ ] **Step 1: app.py** — `/api/comeback/stats`、`/trades` 按 `strategy` GROUP BY 出 6 路;`/gates` 统计各路 Skip 原因(订单流未确认/品种不匹配/已触发)
- [ ] **Step 2: comeback.html** — A/B 表 → 6 路对比表(累计盈亏/胜率/已结算/最佳/最差 per tag)+ 6 条权益曲线(CMA/CMAS 灰 baseline;C 路 BTC 蓝/ETH 绿;股数档虚线)+ 订单流门控统计
- [ ] **Step 3: 验证** — `PYTHONPATH=python pytest python/dashboard/` → passed
- [ ] **Step 4: Commit** — `git add python/dashboard/ && git commit -m "feat(dashboard): 6-lane comparison + orderflow gate stats"`

---

## Task 9: strategy.toml + 全量编译重启验证

**Files:** Modify `config/strategy.toml`

- [ ] **Step 1: 写完整 toml**

```toml
[market]
# 下架 XRP/SOL:558 笔数据 XRP -$74 / SOL -$40(胜率 16%/18% 最差)。只留 BTC/ETH。
underlyings = ["btc", "eth"]
windows = ["5m"]

[strategy]
price_min = 0.97
entry_window_s = 3
max_size_per_window = 1
daily_stop = 0.0   # 模拟期不设止损(用户明确)
cooldown_after_loss = 0
only_5m = true

[broker]
mode = "paper"

[twap]
enabled = false    # B 策略已删;保留段防 Config::load 缺段报错

[comeback]
enabled = true
percentile = 15.0
window = 50
min_entry_price = 0.15   # 砍 T1 + 深跌死区(<0.15 几乎 0 胜)
tier1_max = 0.15
tier1_size = 5.0
tier2_max = 0.25
tier2_size = 3.0
tier3_size = 1.0
t1_shares = 50   # 股数档(镜像 USDC $5/$3/$1;T1 因 min_entry 不触发)
t2_shares = 15
t3_shares = 5

[orderflow]
enabled = true
theta_depth = 1.5   # cum_bid/cum_ask > 1.5 视为买盘支撑
n_levels = 5
mid_window = 10
mid_eps = 0.0
```

- [ ] **Step 2: 停 bot** — 项目根放 `STOP`,等 ~30s 优雅停机(或 `taskkill //F //IM sweep-core.exe`)
- [ ] **Step 3: 全量编译** — `cd rust && cargo build && cargo test` → 0 fail
- [ ] **Step 4: 重启 bot** — memory 的 Start-Process 姿势(清 proxy env 大小写重复 + 设 HTTPS_PROXY + RedirectStandardOutput engine.log)
- [ ] **Step 5: 启动验证 grep** — engine.log 应见 `loaded config mode=paper` → `discovered 4 assets`(BTC/ETH × up/down)→ `market WSS connected` → 6 路决策日志(`comeback CMA/CMCB... BUY` 或 `..._SKIP 订单流未确认`)。WSS 仍 stale 断连 = 代理侧,提醒用户换 Clash 节点(非代码问题)。
- [ ] **Step 6: Commit** — `git add config/strategy.toml && git commit -m "chore(config): 6-lane matrix + orderflow params + delist XRP/SOL"`

---

## Self-Review(spec 覆盖核对)

- §4 止血 → T2(min_entry)+T6(只 up/删 B)+T9(toml 下架) ✓
- §5 6 路矩阵 + 独立 pool + 归因/幂等 → T5(decide_matrix)+T6(6 broker)+T7(幂等/tag) ✓
- §6 订单流信号 → T1(reversal)+T3(OrderBook 深度) ✓
- §7 按股数下单(≥5)→ T2(shares_for_tier)+T6(place_buy 复用 + <5 撤单) ✓
- §8 代码改动 8 文件 → T1-T9 全覆盖 ✓
- §9 验证 → T9 重启 + T8 看板 ✓
- §3 非目标(不设止损/不回测/不实盘)→ T9 daily_stop=0 + Global Constraints ✓
- 占位符:无 TBD;类型一致:`BuyKind`/`MatrixAction`/`TriggerState`/`decide_matrix` T5 定义、T6 消费签名一致 ✓

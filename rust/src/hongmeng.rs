//! 红盟量化(hongmeng)3 策略引擎 —— Polymarket 5m 涨跌市场。
//!
//! 忠实复刻 `Downloads/红盟量化 · 下单策略规则文档.md` 的三策略:
//!   1. 动态阈值逆势(RLD):概率跌破 P15 阈值就买(时段偏好过滤)
//!   2. 趋势追踪逆势(RLT):连胜≥2 确认趋势,顺趋势逆势买
//!   3. 动量均线回归(RLM):10 期均线 + 近5/前5 动量 + 偏离≥15% + P15(三重过滤)
//!
//! 与 comeback 差异:阈值口径 = 红盟 P15(`floor(pct/100×n)` 取整,非插值)
//! 基于"每分钟粒度"的 winnerMinProb(≈34-38%),而非实时 best_ask 最低价(12-16%)。
//! 时段偏好:0-9/9-12ET → YES、12-16/16-20ET → NO、20-24ET → 动态。
//!
//! 本模块只含纯函数 + 状态(可单测);book 事件接线在 main.rs。

use crate::store::Store;
use anyhow::Result;
use std::collections::HashMap;

/// 单方向盘口在决策时刻的不可变快照。asks 必须按价格升序保存，供目标规模 VWAP 计算。
#[derive(Debug, Clone)]
pub struct BookSnapshot {
    pub best_bid: f64,
    pub asks: Vec<(f64, f64)>,
    pub observed_ts: i64,
    pub updates: u32,
}

impl BookSnapshot {
    pub fn midpoint(&self) -> Option<f64> {
        let ask = self.asks.first()?.0;
        if self.best_bid.is_finite() && self.best_bid > 0.0 && ask.is_finite() && ask > 0.0 {
            Some((self.best_bid + ask) / 2.0)
        } else {
            None
        }
    }
}

/// Hongmeng 的订单可执行性配置。所有字段只描述市场与风险约束；方向规则独立处理。
#[derive(Debug, Clone, Copy)]
pub struct ExecutionCfg {
    pub min_shares: f64,
    pub price_floor: f64,
    pub price_cap: f64,
    pub target_notional_usdc: f64,
    pub max_order_notional_usdc: f64,
    pub book_max_age_s: i64,
    pub book_parity_tolerance: f64,
    pub book_stability_updates: u32,
}

/// 按实际目标方向 VWAP 分类。所有价格桶都应被保存到影子数据，不能仅保存可交易的核心桶。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriceBucket {
    Unavailable,
    ExtremeTail,
    LowRiskControl,
    Core,
    AboveCore,
}

impl PriceBucket {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unavailable => "unavailable",
            Self::ExtremeTail => "lt_0_10",
            Self::LowRiskControl => "0_10_to_floor",
            Self::Core => "core",
            Self::AboveCore => "above_core",
        }
    }
}

/// 新版仓位计划：所有名义金额均按实际目标规模 VWAP 计算，而不是由单侧中间价推导。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PositionPlan {
    pub shares: f64,
    pub vwap: f64,
    pub notional_usdc: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ExecutionDecision {
    Eligible { plan: PositionPlan, price_bucket: PriceBucket, parity_residual: f64 },
    Skip { price_bucket: PriceBucket, reason: &'static str },
}

fn vwap_for_shares(asks: &[(f64, f64)], shares: f64) -> Option<f64> {
    if !shares.is_finite() || shares <= 0.0 { return None; }
    let mut remaining = shares;
    let mut cost = 0.0;
    for &(price, size) in asks {
        if !price.is_finite() || !size.is_finite() || price <= 0.0 || size <= 0.0 { continue; }
        let filled = remaining.min(size);
        cost += filled * price;
        remaining -= filled;
        if remaining <= 1e-9 { return Some(cost / shares); }
    }
    None
}

fn bucket_for(price: Option<f64>, floor: f64, cap: f64) -> PriceBucket {
    let Some(price) = price.filter(|p| p.is_finite() && *p > 0.0) else { return PriceBucket::Unavailable; };
    if price < 0.10 { PriceBucket::ExtremeTail }
    else if price < floor { PriceBucket::LowRiskControl }
    else if price < cap { PriceBucket::Core }
    else { PriceBucket::AboveCore }
}

/// 评估双边盘口新鲜度、一致性、最小手数可执行性和新版目标名义金额 sizing。
/// `threshold` 仍是旧规则的影子特征/上沿，不可替代价格下沿或订单风险约束。
pub fn assess_execution(direction: &str, up: Option<&BookSnapshot>, down: Option<&BookSnapshot>,
                        threshold: f64, now: i64, cfg: ExecutionCfg) -> ExecutionDecision {
    let Some(up) = up else {
        return ExecutionDecision::Skip { price_bucket: PriceBucket::Unavailable, reason: "missing_up_book" };
    };
    let Some(down) = down else {
        return ExecutionDecision::Skip { price_bucket: PriceBucket::Unavailable, reason: "missing_down_book" };
    };
    for snapshot in [up, down] {
        if snapshot.observed_ts > now || now - snapshot.observed_ts > cfg.book_max_age_s {
            return ExecutionDecision::Skip { price_bucket: PriceBucket::Unavailable, reason: "stale_two_sided_book" };
        }
        if snapshot.updates < cfg.book_stability_updates {
            return ExecutionDecision::Skip { price_bucket: PriceBucket::Unavailable, reason: "book_not_stable" };
        }
    }
    let (Some(up_mid), Some(down_mid)) = (up.midpoint(), down.midpoint()) else {
        return ExecutionDecision::Skip { price_bucket: PriceBucket::Unavailable, reason: "invalid_two_sided_book" };
    };
    let parity_residual = (up_mid + down_mid - 1.0).abs();
    if parity_residual > cfg.book_parity_tolerance {
        return ExecutionDecision::Skip { price_bucket: PriceBucket::Unavailable, reason: "book_parity_residual" };
    }
    let target = match direction {
        "Yes" => up,
        "No" => down,
        _ => return ExecutionDecision::Skip { price_bucket: PriceBucket::Unavailable, reason: "invalid_candidate_direction" },
    };
    let Some(min_vwap) = vwap_for_shares(&target.asks, cfg.min_shares) else {
        return ExecutionDecision::Skip { price_bucket: PriceBucket::Unavailable, reason: "insufficient_vwap_depth" };
    };
    let effective_cap = threshold.min(cfg.price_cap);
    let initial_bucket = bucket_for(Some(min_vwap), cfg.price_floor, effective_cap);
    if min_vwap < cfg.price_floor || min_vwap >= effective_cap {
        return ExecutionDecision::Skip { price_bucket: initial_bucket, reason: "outside_price_bucket" };
    }
    let desired_shares = (cfg.target_notional_usdc / min_vwap).floor();
    let max_shares = (cfg.max_order_notional_usdc / min_vwap).floor();
    let shares = desired_shares.max(cfg.min_shares).min(max_shares);
    if shares + 1e-9 < cfg.min_shares {
        return ExecutionDecision::Skip { price_bucket: initial_bucket, reason: "minimum_shares_exceed_order_cap" };
    }
    let Some(vwap) = vwap_for_shares(&target.asks, shares) else {
        return ExecutionDecision::Skip { price_bucket: initial_bucket, reason: "insufficient_vwap_depth" };
    };
    let notional_usdc = shares * vwap;
    let final_bucket = bucket_for(Some(vwap), cfg.price_floor, effective_cap);
    if vwap < cfg.price_floor || vwap >= effective_cap {
        return ExecutionDecision::Skip { price_bucket: final_bucket, reason: "outside_price_bucket" };
    }
    if notional_usdc > cfg.max_order_notional_usdc + 1e-9 {
        return ExecutionDecision::Skip { price_bucket: final_bucket, reason: "order_notional_cap" };
    }
    ExecutionDecision::Eligible { plan: PositionPlan { shares, vwap, notional_usdc }, price_bucket: final_bucket, parity_residual }
}

/// 红盟口径 P15:升序排序后取 `floor(pct/100 × n)` 索引(取整,非 comeback 的线性插值)。
/// 空样本返回 None。越界防护(浮点舍入时索引可能 == n)。
pub fn calc_p15_floor(samples: &[f64], pct: f64) -> Option<f64> {
    if samples.is_empty() {
        return None;
    }
    let mut v: Vec<f64> = samples.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let mut idx = ((pct / 100.0) * v.len() as f64).floor() as usize;
    if idx >= v.len() {
        idx = v.len() - 1;
    }
    Some(v[idx])
}

/// 按股数下注(2026-08-11):stake = shares × entry_price(USDC 额,发市价单)。
/// 替代红盟 calcBetAmount 的 $5/$3/$1 档 —— 股数固定,成本随入场价线性,
/// 小账户敞口可控(5 股 × 入场 0.2 = $1/仓)。股数由 config [hongmeng].shares 定。
pub fn calc_bet_stake(shares: f64, entry_price: f64) -> f64 {
    shares * entry_price
}

/// ET 时段方向偏好(红盟表:0-9/9-12 → YES、12-16/16-20 → NO、20-24 → 动态)。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimePref {
    Yes,
    No,
    Dynamic,
}

pub fn time_pref(et_hour: i64) -> TimePref {
    if et_hour < 12 {
        TimePref::Yes
    } else if et_hour < 20 {
        TimePref::No
    } else {
        TimePref::Dynamic
    }
}

/// 3 策略决策结果。direction: "Yes" / "No"。
#[derive(Debug, Clone, PartialEq)]
pub enum HmDecision {
    Buy { direction: &'static str, bet: f64 },
    Skip { reason: &'static str },
}

/// 时段偏好是否放行某方向:Yes 偏好只放 YES,No 偏好只放 NO,Dynamic 都放。
fn pref_allows(pref: &TimePref, direction: &str) -> bool {
    match (pref, direction) {
        (TimePref::Yes, "Yes") | (TimePref::No, "No") | (TimePref::Dynamic, _) => true,
        _ => false,
    }
}

/// 策略一:动态阈值逆势。当前概率跌破阈值就买,时段偏好过滤,每期幂等。
/// 按股数下注:bet = shares × 买入侧入场价。
pub fn decide_dynamic(current_yes: f64, threshold: f64, pref: &TimePref, already: bool,
                      shares: f64) -> HmDecision {
    if already {
        return HmDecision::Skip { reason: "本期该策略已触发" };
    }
    let no = 1.0 - current_yes;
    if current_yes < threshold && pref_allows(pref, "Yes") {
        HmDecision::Buy { direction: "Yes", bet: calc_bet_stake(shares, current_yes) }
    } else if no < threshold && pref_allows(pref, "No") {
        HmDecision::Buy { direction: "No", bet: calc_bet_stake(shares, no) }
    } else {
        HmDecision::Skip { reason: "未跌破阈值或时段偏好不符" }
    }
}

/// 策略二:趋势追踪逆势。连胜≥2 确认 trend_dir("Yes"/"No"),顺趋势逆势买(该侧概率<阈值)。
/// 时段偏好与趋势方向一致才放行(或 Dynamic)。按股数下注。
pub fn decide_trend(trend_dir: &str, current_yes: f64, threshold: f64,
                    pref: &TimePref, already: bool, shares: f64) -> HmDecision {
    if already {
        return HmDecision::Skip { reason: "本期该策略已触发" };
    }
    let target = if trend_dir == "Yes" { current_yes } else { 1.0 - current_yes };
    let dir: &'static str = if trend_dir == "Yes" { "Yes" } else { "No" };
    if pref_allows(pref, dir) && target < threshold {
        HmDecision::Buy { direction: dir, bet: calc_bet_stake(shares, target) }
    } else {
        HmDecision::Skip { reason: "趋势方向概率未跌破阈值或时段偏好不符" }
    }
}

/// 策略三:动量均线回归。momentum_yes=true(近5均值>前5均值)→ 正动量做 YES;
/// false → 负动量做 NO。偏离均线 ≥15% + P15 阈值 + 时段偏好(三重过滤)。
///
/// 偏离度(文档):正动量 deviation=(MA-currentYes)/MA;负动量 deviation=(noMA-no)/noMA,
/// noMA=1-MA,no=1-currentYes。
pub fn decide_momentum(momentum_yes: bool, ma: f64, current_yes: f64, threshold: f64,
                       pref: &TimePref, already: bool, shares: f64) -> HmDecision {
    if already {
        return HmDecision::Skip { reason: "本期该策略已触发" };
    }
    const DEV: f64 = 0.15;
    if momentum_yes {
        let direction = "Yes";
        let dev = if ma > 0.0 { (ma - current_yes) / ma } else { 0.0 };
        if pref_allows(pref, direction) && current_yes < threshold && dev >= DEV {
            HmDecision::Buy { direction, bet: calc_bet_stake(shares, current_yes) }
        } else {
            HmDecision::Skip { reason: "正动量但偏离不足/未跌破阈值/时段不符" }
        }
    } else {
        let direction = "No";
        let no = 1.0 - current_yes;
        let no_ma = 1.0 - ma;
        let dev = if no_ma > 0.0 { (no_ma - no) / no_ma } else { 0.0 };
        if pref_allows(pref, direction) && no < threshold && dev >= DEV {
            HmDecision::Buy { direction, bet: calc_bet_stake(shares, no) }
        } else {
            HmDecision::Skip { reason: "负动量但偏离不足/未跌破阈值/时段不符" }
        }
    }
}

/// 每 (underlying, window_end) 的 YES 概率轨迹:期开始 + 每分钟粒度 min/max。
/// winnerMinProb = yes_min(winner=Yes) 或 1-yes_max(winner=No)。
///
/// **每分钟采样(忠实红盟)**:红盟 Heartbeat 每分钟读一次 yesProb 更新 yesMin/yesMax;
/// 这里按 book 事件所在分钟去重(每分钟只采一次样),避免把分钟内瞬态深跌计入 min
/// (那会把阈值压到 12-16% 而非红盟的 34-38%)。
#[derive(Debug, Clone, Copy)]
pub struct PeriodState {
    pub yes_open: Option<f64>,
    pub yes_min: f64,
    pub yes_max: f64,
    pub last_sample_min: i64,
}

pub struct PeriodTracker {
    periods: HashMap<(String, i64), PeriodState>,
}

impl PeriodTracker {
    pub fn new() -> Self {
        Self { periods: HashMap::new() }
    }

    /// 更新某窗口的 YES 概率(每次 book 事件调用)。每分钟第一次事件才采样进 min/max,
    /// 其余同分钟事件忽略。首次见到该窗口(即第一分钟的第一个事件)记 yes_open。
    pub fn update(&mut self, underlying: &str, window_end: i64, yes_prob: f64, now: i64) {
        let key = (underlying.to_string(), window_end);
        let minute = now / 60;
        match self.periods.get_mut(&key) {
            Some(p) => {
                if p.last_sample_min != minute {
                    if yes_prob < p.yes_min {
                        p.yes_min = yes_prob;
                    }
                    if yes_prob > p.yes_max {
                        p.yes_max = yes_prob;
                    }
                    p.last_sample_min = minute;
                }
            }
            None => {
                self.periods.insert(key, PeriodState {
                    yes_open: Some(yes_prob),
                    yes_min: yes_prob,
                    yes_max: yes_prob,
                    last_sample_min: minute,
                });
            }
        }
    }

    /// 取走某窗口轨迹(结算用)。窗口无数据返回 None。
    pub fn take(&mut self, underlying: &str, window_end: i64) -> Option<PeriodState> {
        self.periods.remove(&(underlying.to_string(), window_end))
    }

    /// 清理过期窗口(保持内存有界)。keep_from = 保留的 window_end 下界。
    pub fn evict_before(&mut self, keep_from: i64) {
        self.periods.retain(|(_, we), _| *we >= keep_from);
    }

    /// 当前追踪的窗口数(测试用)。
    pub fn len(&self) -> usize {
        self.periods.len()
    }

    pub fn is_empty(&self) -> bool {
        self.periods.is_empty()
    }
}

/// 更新红盟阈值:读最近 N 期 winnerMinProb → calc_p15_floor → upsert 缓存。
/// 返回新阈值(样本 0 返回 None,调用方据此跳过触发)。
pub fn update_threshold(store: &Store, underlying: &str, window: i64, now: i64) -> Result<Option<f64>> {
    let samples = store.recent_winner_min_probs(underlying, window)?;
    let sample_size = samples.len() as i64;
    let p = calc_p15_floor(&samples, 15.0);
    if let Some(p15) = p {
        store.upsert_hongmeng_threshold(underlying, p15, sample_size, now)?;
    }
    Ok(p)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn p15_floor_matches_hongmeng_idx() {
        // 红盟 idx=floor(0.15×n)。n=50 → idx=7(第 7 个值,0 基)。构造升序 0..50。
        let samples: Vec<f64> = (0..50).map(|i| i as f64).collect();
        let p = calc_p15_floor(&samples, 15.0).unwrap();
        assert_eq!(p, 7.0, "floor(0.15×50)=7");
        // n=20 → idx=3
        let s2: Vec<f64> = (0..20).map(|i| i as f64).collect();
        assert_eq!(calc_p15_floor(&s2, 15.0).unwrap(), 3.0);
        // 空样本 None
        assert!(calc_p15_floor(&[], 15.0).is_none());
    }

    #[test]
    fn bet_stake_scales_with_shares_and_price() {
        // 按股数下注:stake = shares × entry_price(2026-08-11 起替代 $5/$3/$1 档)。
        assert!((calc_bet_stake(5.0, 0.20) - 1.0).abs() < 1e-9);
        assert!((calc_bet_stake(5.0, 0.05) - 0.25).abs() < 1e-9);
        assert!((calc_bet_stake(5.0, 0.50) - 2.5).abs() < 1e-9);
        assert!((calc_bet_stake(10.0, 0.20) - 2.0).abs() < 1e-9);
    }

    #[test]
    fn time_pref_windows() {
        assert_eq!(time_pref(0), TimePref::Yes);
        assert_eq!(time_pref(9), TimePref::Yes);
        assert_eq!(time_pref(11), TimePref::Yes);
        assert_eq!(time_pref(12), TimePref::No);
        assert_eq!(time_pref(16), TimePref::No);
        assert_eq!(time_pref(19), TimePref::No);
        assert_eq!(time_pref(20), TimePref::Dynamic);
        assert_eq!(time_pref(23), TimePref::Dynamic);
    }

    #[test]
    fn dynamic_yes_no_and_pref() {
        let thr = 0.35;
        let shares = 5.0;
        // Yes 偏好:current_yes 深跌 → 买 YES(stake = 5×0.10 = $0.50)
        let d = decide_dynamic(0.10, thr, &TimePref::Yes, false, shares);
        assert_buy(d, "Yes", 0.5);
        // Yes 偏好:no 深跌(即 yes 高)时不能买 NO → Skip
        let d2 = decide_dynamic(0.90, thr, &TimePref::Yes, false, shares);
        assert!(matches!(d2, HmDecision::Skip { .. }));
        // No 偏好:yes 高 → no 跌破阈值 → 买 NO(no≈0.10 → $0.50)
        let d3 = decide_dynamic(0.90, thr, &TimePref::No, false, shares);
        assert_buy(d3, "No", 0.5);
        // Dynamic:双向
        let d4 = decide_dynamic(0.10, thr, &TimePref::Dynamic, false, shares);
        assert_eq!(d4.direction(), "Yes");
        // 幂等
        let d5 = decide_dynamic(0.10, thr, &TimePref::Yes, true, shares);
        assert!(matches!(d5, HmDecision::Skip { .. }));
    }

    impl HmDecision {
        fn direction(&self) -> &'static str {
            match self {
                HmDecision::Buy { direction, .. } => direction,
                HmDecision::Skip { .. } => "skip",
            }
        }
    }

    /// 近似断言 Buy(浮点 bet 不精确相等,如 1-0.90 → 0.0999… ×5 → 0.4999…)。
    fn assert_buy(d: HmDecision, dir: &str, bet: f64) {
        match d {
            HmDecision::Buy { direction, bet: b } => {
                assert_eq!(direction, dir);
                assert!((b - bet).abs() < 1e-9, "bet {b} != {bet}");
            }
            HmDecision::Skip { reason } => panic!("expected Buy {dir}, got Skip: {reason}"),
        }
    }

    #[test]
    fn trend_follows_streak_dir_with_pref() {
        let thr = 0.35;
        let shares = 5.0;
        // 趋势=Yes,pref=Yes,current_yes 跌破 → 买 YES(stake = 5×0.20 = $1.00)
        let d = decide_trend("Yes", 0.20, thr, &TimePref::Yes, false, shares);
        assert_buy(d, "Yes", 1.0);
        // 趋势=No 但 pref=Yes → 时段矛盾 → Skip
        let d2 = decide_trend("No", 0.90, thr, &TimePref::Yes, false, shares);
        assert!(matches!(d2, HmDecision::Skip { .. }));
        // 趋势=No,pref=No,no 跌破 → 买 NO(target≈0.15 → $0.75)
        let d3 = decide_trend("No", 0.85, thr, &TimePref::No, false, shares);
        assert_buy(d3, "No", 0.75);
    }

    #[test]
    fn momentum_needs_deviation_and_threshold() {
        let thr = 0.40;
        let ma = 0.50;
        let shares = 5.0;
        // 正动量,current_yes=0.30:dev=0.4 ≥0.15 且 <阈值 → Buy Yes(stake = 5×0.30 = $1.50)
        let d = decide_momentum(true, ma, 0.30, thr, &TimePref::Yes, false, shares);
        assert_buy(d, "Yes", 1.5);
        // 偏离不足:current_yes=0.45 → dev=0.1 <0.15 → Skip
        let d2 = decide_momentum(true, ma, 0.45, thr, &TimePref::Yes, false, shares);
        assert!(matches!(d2, HmDecision::Skip { .. }));
        // 未跌破阈值:current_yes=0.42(dev ok 但 >= thr 0.40)→ Skip
        let d3 = decide_momentum(true, ma, 0.42, thr, &TimePref::Yes, false, shares);
        assert!(matches!(d3, HmDecision::Skip { .. }));
        // 负动量做 No:ma=0.3,no_ma=0.7,current_yes=0.8 → no≈0.2,dev=0.71
        // stake = 5×0.2 = $1.00
        let d4 = decide_momentum(false, 0.3, 0.8, thr, &TimePref::No, false, shares);
        assert_buy(d4, "No", 1.0);
    }

    #[test]
    fn period_tracker_tracks_min_max_open() {
        let mut t = PeriodTracker::new();
        // 每分钟只采一次:分钟 0 采 0.40(minute=0);同分钟 0.30 被忽略;分钟 1 采 0.55。
        t.update("btc", 100, 0.40, 5);     // now/60 = 0
        t.update("btc", 100, 0.30, 30);    // 同分钟(0)→ 不采样
        t.update("btc", 100, 0.55, 65);    // now/60 = 1 → 采样
        let p = t.take("btc", 100).unwrap();
        assert_eq!(p.yes_open, Some(0.40));
        assert_eq!(p.yes_min, 0.40, "同分钟瞬态 0.30 不应计入(红盟每分钟采样)");
        assert_eq!(p.yes_max, 0.55);
        assert!(t.is_empty());
        // 未跟踪窗口返回 None
        assert!(t.take("btc", 101).is_none());
    }

    #[test]
    fn period_tracker_samples_each_new_minute() {
        let mut t = PeriodTracker::new();
        // 分钟内瞬态深跌不拉低 min,跨分钟才计入。
        t.update("eth", 200, 0.50, 0);
        t.update("eth", 200, 0.05, 30);    // 同分钟瞬态 → 忽略(连续采样会是 0.05)
        t.update("eth", 200, 0.45, 60);    // 分钟 1 → 采样 0.45
        t.update("eth", 200, 0.30, 120);   // 分钟 2 → 采样 0.30 → min=0.30
        let p = t.take("eth", 200).unwrap();
        assert_eq!(p.yes_min, 0.30, "0.05 是同分钟瞬态(应排除);0.30 是分钟 2 的合法样本");
        assert_eq!(p.yes_max, 0.50);
    }
}

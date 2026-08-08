// comeback 策略:动态阈值(第 15 百分位)计算 + 更新。
//
// 纯函数 percentile_15 与 DB 读写 update_threshold 分离:前者便于单测对照 numpy,
// 后者把"读最近 N 期 -> 算 p15 -> upsert 缓存"原子化供主循环结算后调用。

use crate::store::Store;
use anyhow::Result;

/// comeback 信号决策:买(含下注 USDC 额 + 档位)或跳过(含原因)。
#[derive(Debug, PartialEq)]
pub enum ComebackDecision {
    Buy { stake_usdc: f64, tier: u8 },
    Skip { reason: String },
}

/// comeback 配置(从 config.toml [comeback] 段加载)。
#[derive(Debug, Clone)]
pub struct ComebackCfg {
    pub tier1_max: f64,    // 第一档上界(< 此值 -> tier1)
    pub tier1_size: f64,   // 第一档下注 USDC 额
    pub tier2_max: f64,    // 第二档上界(< 此值 -> tier2)
    pub tier2_size: f64,
    pub tier3_size: f64,   // 第三档(>=tier2_max ~ 阈值)
    pub window: i64,       // 滚动窗口大小(50)
    pub min_entry_price: f64, // 深跌死区下界(best_ask < 此值跳过,砍 T1 + 深跌区)
    pub revert: f64,       // 拐点回升幅度(跌破阈值后,ask 回升超过 running_min+revert 才买)
}

/// 三档判定:返回 (stake_usdc, tier),不触发返回 None。
/// threshold=None(冷启动样本0)时第三档无上界 -> 不触发第三档;第一/二档仍可用。
/// best_ask >= 1.0(零边际)或 >= 阈值(未跌破) -> 不触发。
/// NOTE: 返回的 size 是 **USDC 名义额**(下注金额),不是份数。
/// 调用方须用 shares_for_usdc 换算成份数再传给 PaperBroker::place_buy(size=份数)。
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

/// USDC 名义额 -> 份数(股数)。price<=0 时返回 None(无法定价)。
/// PaperBroker 的 place_buy size 参数是份数,cost = 份数*price ≈ stake_usdc。
pub fn shares_for_usdc(stake_usdc: f64, price: f64) -> Option<f64> {
    if price <= 0.0 || !price.is_finite() {
        return None;
    }
    Some(stake_usdc / price)
}

/// 股数档固定股数(镜像 USDC $5/$3/$1 成本结构;T1 因 min_entry_price 实际不触发)。
pub fn shares_for_tier(tier: u8) -> u32 {
    match tier {
        1 => 15,
        2 => 10,
        _ => 5,
    }
}

/// 完整信号决策:幂等检查 + 阈值门 + 三档判定。返回 stake_usdc(USDC 名义额)。
pub fn decide_buy(best_ask: f64, threshold: Option<f64>, already_triggered: bool,
                  cfg: &ComebackCfg) -> ComebackDecision {
    if already_triggered {
        return ComebackDecision::Skip { reason: "本期该方向已触发".into() };
    }
    if best_ask < cfg.min_entry_price {
        return ComebackDecision::Skip { reason: "深跌死区(< min_entry_price)".into() };
    }
    // 阈值门:动态阈值(p15)存在时,它是唯一入场上限 —— best_ask >= threshold → Skip。
    // tier 的绝对边界(tier1_max/tier2_max)只在冷启动(threshold=None)时生效。
    // 修复:之前 tier2_max=0.25 > threshold=0.14,导致 0.15-0.25 的价格绕过阈值直接买入。
    if let Some(th) = threshold {
        if best_ask >= th {
            return ComebackDecision::Skip { reason: "best_ask 未跌破动态阈值(p15)".into() };
        }
    }
    match tier_size(best_ask, threshold, cfg.tier1_max, cfg.tier2_max,
                    cfg.tier1_size, cfg.tier2_size, cfg.tier3_size) {
        Some((stake_usdc, tier)) => ComebackDecision::Buy { stake_usdc, tier },
        None => ComebackDecision::Skip { reason: "best_ask 未跌破阈值".into() },
    }
}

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
            store.insert_comeback_dist(end_ts, "eth", "up", 0.10 + i as f64 * 0.001, None, 1.0, end_ts).unwrap();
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
            store.insert_comeback_dist(1000 + i * 300, "eth", "up", 0.20 + i as f64 * 0.01, None, 1.0, 1000).unwrap();
        }
        let p = update_threshold(&store, "eth", 50, 2000).unwrap();
        assert!(p.is_some());
        let (_, n) = store.load_comeback_threshold("eth").unwrap().unwrap();
        assert_eq!(n, 5);
    }

    use crate::comeback::{tier_size, decide_buy, ComebackDecision, ComebackCfg};

    fn cfg() -> ComebackCfg {
        ComebackCfg { tier1_max: 0.15, tier1_size: 5.0, tier2_max: 0.25, tier2_size: 3.0, tier3_size: 1.0, window: 50, min_entry_price: 0.0, revert: 0.005 }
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
        assert_eq!(d, ComebackDecision::Buy { stake_usdc: 5.0, tier: 1 });
    }

    #[test]
    fn decide_buy_skips_when_above_threshold() {
        let d = decide_buy(0.40, Some(0.345), false, &cfg());
        assert!(matches!(d, ComebackDecision::Skip { reason } if reason.contains("未跌破")));
    }

    #[test]
    fn decide_buy_skips_below_min_entry() {
        let mut c = cfg();
        c.min_entry_price = 0.15;
        let d = decide_buy(0.10, Some(0.345), false, &c);
        assert!(matches!(d, ComebackDecision::Skip { reason } if reason.contains("深跌")));
    }

    #[test]
    fn shares_for_tier_mapping() {
        assert_eq!(shares_for_tier(1), 15);
        assert_eq!(shares_for_tier(2), 10);
        assert_eq!(shares_for_tier(3), 5);
    }
}

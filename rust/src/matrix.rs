//! 6 路并行策略矩阵决策(纯函数,可单测)。main.rs 只做 IO 编排,决策逻辑在此。
//!
//! 6 路(共享 comeback decide_buy + 止血):CMA/CMAS(纯 comeback,baseline,全品种),
//! CMCB/CMCE/CMCBS/CMCES(comeback + 订单流反转门,品种专属)。下单:CMA/CMCB/CMCE=USDC,
//! CMAS/CMCBS/CMCES=股数。仅在 outcome=="up" 调用(down 在 main.rs 过滤)。
use crate::comeback::{self, ComebackCfg, ComebackDecision};
use crate::orderflow::{MidRingBuffer, OrderFlowCfg, ReversalDecision};

pub const ALL_MARKERS: [&str; 6] = ["CMCB", "CMCE", "CMCBS", "CMCES", "CMSO", "CMXR"];

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BuyKind {
    Usdc(f64),
    Shares(u32),
}

#[derive(Debug, Clone, Copy)]
pub struct MatrixAction {
    pub marker: &'static str,
    pub kind: BuyKind,
    pub tier: u8,
}

#[derive(Debug, Clone)]
pub enum MatrixOutcome {
    Trade(MatrixAction),
    Skip { marker: &'static str, reason: String },
}

/// 各路"一产品一周期一单"幂等状态(每 (window_end, underlying) 一组)。
#[derive(Debug, Clone, Copy, Default)]
pub struct TriggerState {
    pub a: bool,
    pub as_: bool,
    pub cb: bool,
    pub ce: bool,
    pub cbs: bool,
    pub ces: bool,
}

pub fn outcome_marker(o: &MatrixOutcome) -> &'static str {
    match o {
        MatrixOutcome::Trade(a) => a.marker,
        MatrixOutcome::Skip { marker, .. } => *marker,
    }
}

pub fn mark_triggered(t: &mut TriggerState, marker: &str) {
    match marker {
        "CMA" => t.a = true,
        "CMAS" => t.as_ = true,
        "CMCB" => t.cb = true,
        "CMCE" => t.ce = true,
        "CMCBS" => t.cbs = true,
        "CMCES" => t.ces = true,
        // CMSO/CMXR 复用 as_/a 字段(对齐 decide_matrix lanes 映射)。历史 bug:缺这两个
        // 分支 → 成交后幂等位不更新 → 同一窗口每个 book 事件重复下单(SOL/XRP 一窗口买 N 次)。
        "CMSO" => t.as_ = true,
        "CMXR" => t.a = true,
        _ => {}
    }
}

/// 6 路决策。返回固定顺序 6 个 outcome(ALL_MARKERS)。共享 comeback decide_buy(含
/// min_entry + 阈值 + tier);订单流门由 C 路各自检查,A/AS 无门。
pub fn decide_matrix(
    ask: f64,
    cum_bid: f64,
    cum_ask: f64,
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
            return ALL_MARKERS
                .iter()
                .map(|&m| MatrixOutcome::Skip { marker: m, reason: reason.clone() })
                .collect();
        }
        ComebackDecision::Buy { stake_usdc, tier } => (stake_usdc, tier),
    };
    let of_ok = if of_enabled {
        matches!(
            crate::orderflow::reversal_confirmed(cum_bid, cum_ask, mids, of),
            ReversalDecision::Confirmed
        )
    } else {
        false
    };
    // (marker, needs_gate, only_underlying, shares, triggered)
    let lanes: [(&'static str, bool, Option<&'static str>, bool, bool); 6] = [
        ("CMCB",  true, Some("btc"), false, trig.cb),
        ("CMCE",  true, Some("eth"), false, trig.ce),
        ("CMCBS", true, Some("btc"), true,  trig.cbs),
        ("CMCES", true, Some("eth"), true,  trig.ces),
        ("CMSO",  true, Some("sol"), true,  trig.as_),
        ("CMXR",  true, Some("xrp"), true,  trig.a),
    ];
    lanes
        .iter()
        .map(|&(marker, gate, only, shares, done)| {
            if done {
                return MatrixOutcome::Skip { marker, reason: "本期已触发".into() };
            }
            if let Some(u) = only {
                if u != underlying {
                    return MatrixOutcome::Skip { marker, reason: "品种不匹配".into() };
                }
            }
            if gate && !of_ok {
                return MatrixOutcome::Skip { marker, reason: "订单流未确认".into() };
            }
            let kind = if shares {
                BuyKind::Shares(comeback::shares_for_tier(tier))
            } else {
                BuyKind::Usdc(stake)
            };
            MatrixOutcome::Trade(MatrixAction { marker, kind, tier })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::comeback::ComebackCfg;
    use crate::orderflow::{MidRingBuffer, OrderFlowCfg};

    fn cb() -> ComebackCfg {
        ComebackCfg {
            tier1_max: 0.15, tier1_size: 5.0, tier2_max: 0.25, tier2_size: 3.0,
            tier3_size: 1.0, window: 50, min_entry_price: 0.0, revert: 0.005,
        }
    }
    fn of() -> OrderFlowCfg {
        OrderFlowCfg { theta_depth: 1.5, n_levels: 5, mid_window: 4, mid_eps: 0.0 }
    }
    fn rising_mids() -> MidRingBuffer {
        let mut m = MidRingBuffer::new(4);
        for v in [0.10, 0.12, 0.14, 0.16] {
            m.push(v);
        }
        m
    }

    #[test]
    fn all_skip_when_below_threshold() {
        // ask=0.40 > 阈值 0.345 -> 6 路全 Skip
        let out = decide_matrix(0.40, 300.0, 100.0, &rising_mids(), Some(0.345), "btc",
            &TriggerState::default(), &cb(), &of(), true);
        assert_eq!(out.len(), 6);
        assert!(out.iter().all(|o| matches!(o, MatrixOutcome::Skip { .. })));
    }

    #[test]
    fn btc_with_gate_confirmation_buys_cb_lanes() {
        // ask=0.20 跌破 + btc + 订单流确认:
        // CMCB/CMCBS(门确认,btc) -> Trade;CMCE/CMCES(eth) + CMSO(sol) + CMXR(xrp) -> Skip(品种不匹配)
        let out = decide_matrix(0.20, 300.0, 100.0, &rising_mids(), Some(0.345), "btc",
            &TriggerState::default(), &cb(), &of(), true);
        let trades: Vec<&str> = out.iter().filter_map(|o| match o {
            MatrixOutcome::Trade(a) => Some(a.marker), _ => None }).collect();
        assert_eq!(trades, vec!["CMCB", "CMCBS"]);
    }

    #[test]
    fn c_lanes_skip_when_gate_unconfirmed() {
        // 订单流未确认(深度不足):全部 6 路 Skip(新矩阵无 baseline 无门路)
        let out = decide_matrix(0.20, 100.0, 100.0, &rising_mids(), Some(0.345), "btc",
            &TriggerState::default(), &cb(), &of(), true);
        let trades: Vec<&str> = out.iter().filter_map(|o| match o {
            MatrixOutcome::Trade(a) => Some(a.marker), _ => None }).collect();
        assert!(trades.is_empty());
    }

    #[test]
    fn shares_lane_uses_share_kind() {
        let out = decide_matrix(0.20, 300.0, 100.0, &rising_mids(), Some(0.345), "btc",
            &TriggerState::default(), &cb(), &of(), true);
        let kind = out.iter().find_map(|o| match o {
            MatrixOutcome::Trade(a) if a.marker == "CMCBS" => Some(a.kind), _ => None }).unwrap();
        assert_eq!(kind, BuyKind::Shares(10)); // tier2 -> 15 股
    }

    #[test]
    fn triggered_lane_skips() {
        let mut t = TriggerState::default();
        t.cb = true; // CMCB 已触发
        let out = decide_matrix(0.20, 300.0, 100.0, &rising_mids(), Some(0.345), "btc",
            &t, &cb(), &of(), true);
        let cb_trade = out.iter().any(|o| matches!(o, MatrixOutcome::Trade(a) if a.marker == "CMCB"));
        assert!(!cb_trade); // 已触发 -> Skip
    }

    #[test]
    fn marker_helpers_round_trip() {
        let mut t = TriggerState::default();
        mark_triggered(&mut t, "CMCE");
        assert!(t.ce && !t.cb);
        let o = MatrixOutcome::Skip { marker: "CMA", reason: "x".into() };
        assert_eq!(outcome_marker(&o), "CMA");
    }

    #[test]
    fn mark_triggered_prevents_repeat_buy_all_lanes() {
        // 回归:每个 marker 成交后必须标记幂等位,否则同一窗口每个 book 事件重复下单
        // (历史 bug:mark_triggered 缺 CMSO/CMXR 分支 → SOL/XRP 一窗口被买 N 次)。
        for &(m, u) in &[
            ("CMCB", "btc"), ("CMCE", "eth"), ("CMCBS", "btc"),
            ("CMCES", "eth"), ("CMSO", "sol"), ("CMXR", "xrp"),
        ] {
            let mut t = TriggerState::default();
            mark_triggered(&mut t, m);
            let out = decide_matrix(0.20, 300.0, 100.0, &rising_mids(), Some(0.345), u,
                &t, &cb(), &of(), true);
            let repeats = out.iter().any(|o| matches!(o, MatrixOutcome::Trade(a) if a.marker == m));
            assert!(!repeats, "{m} 成交后仍重复下单 — mark_triggered 遗漏该 marker");
        }
    }
}

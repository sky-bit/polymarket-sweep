//! Comeback shadow evaluation.
//!
//! This module deliberately does not return an order instruction.  It captures
//! the legacy P15/rebound/order-flow predicates as auditable features so that
//! all observed paths (winners and losers) can later be used to estimate a
//! conditionally calibrated probability model.

#[derive(Debug, Clone, PartialEq)]
pub struct ShadowAssessment {
    /// Legacy winner-only P15 condition.  It is a feature only, never an order
    /// authorization.
    pub price_extreme: bool,
    /// Current price has recovered by the configured legacy absolute threshold
    /// from the running intrawindow low.
    pub rebound_confirmed: bool,
    /// Relative distance from the current intrawindow low, in basis points.
    pub rebound_bps: f64,
    /// Existing order-flow gate state, captured rather than trusted as alpha.
    pub orderflow_confirmed: bool,
    /// Candidate defined by the old P15 + rebound rule, for later benchmark
    /// analysis.  This must remain shadow-only.
    pub legacy_candidate: bool,
    pub reason: &'static str,
}

/// Prevent unbounded write amplification while still retaining a full path at
/// a deterministic cadence and recording material price changes immediately.
/// A one-percent price move is deliberately recorded even inside the cadence.
pub fn should_sample(previous: Option<(i64, f64)>, now_ts: i64, ask: f64, interval_s: i64) -> bool {
    if !ask.is_finite() || ask <= 0.0 || interval_s <= 0 {
        return false;
    }
    match previous {
        None => true,
        Some((previous_ts, previous_ask)) if previous_ask <= 0.0 || !previous_ask.is_finite() => {
            true
        }
        Some((previous_ts, previous_ask)) => {
            now_ts.saturating_sub(previous_ts) >= interval_s
                || ((ask / previous_ask) - 1.0).abs() >= 0.01
        }
    }
}

pub fn assess(
    ask: f64,
    threshold: Option<f64>,
    running_low: f64,
    revert: f64,
    orderflow_confirmed: bool,
) -> ShadowAssessment {
    let price_extreme = threshold
        .filter(|value| value.is_finite() && *value > 0.0)
        .is_some_and(|value| ask.is_finite() && ask > 0.0 && ask < value);
    let rebound_bps = if running_low.is_finite() && running_low > 0.0 && ask.is_finite() {
        ((ask / running_low) - 1.0) * 10_000.0
    } else {
        0.0
    };
    let rebound_confirmed = price_extreme
        && running_low.is_finite()
        && running_low > 0.0
        && ask >= running_low + revert;
    let legacy_candidate = price_extreme && rebound_confirmed && orderflow_confirmed;
    let reason = if threshold.is_none() {
        "missing_winner_p15_feature"
    } else if !price_extreme {
        "not_below_winner_p15_feature"
    } else if !rebound_confirmed {
        "legacy_rebound_not_confirmed"
    } else if !orderflow_confirmed {
        "legacy_orderflow_not_confirmed"
    } else {
        "legacy_candidate_shadow_only"
    };
    ShadowAssessment {
        price_extreme,
        rebound_confirmed,
        rebound_bps,
        orderflow_confirmed,
        legacy_candidate,
        reason,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sampling_keeps_first_cadenced_and_material_moves() {
        assert!(should_sample(None, 100, 0.20, 5));
        assert!(!should_sample(Some((100, 0.20)), 103, 0.201, 5));
        assert!(should_sample(Some((100, 0.20)), 105, 0.201, 5));
        assert!(should_sample(Some((100, 0.20)), 101, 0.203, 5));
    }

    #[test]
    fn legacy_candidate_is_only_a_shadow_feature() {
        let a = assess(0.12, Some(0.20), 0.10, 0.005, true);
        assert!(a.price_extreme);
        assert!(a.rebound_confirmed);
        assert!(a.orderflow_confirmed);
        assert!(a.legacy_candidate);
        assert_eq!(a.reason, "legacy_candidate_shadow_only");
    }

    #[test]
    fn no_threshold_is_not_a_candidate() {
        let a = assess(0.12, None, 0.10, 0.005, true);
        assert!(!a.legacy_candidate);
        assert_eq!(a.reason, "missing_winner_p15_feature");
    }
}

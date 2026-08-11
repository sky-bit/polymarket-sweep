//! 统一方向判断服务。
//!
//! 所有策略共享同一套“当前方向是否可被使用”的最低标准：
//! 1. 参考锚点必须在窗口开始后可接受的时延内采集；
//! 2. 最新观测必须新鲜，且发生在决策时间之前；
//! 3. 距结算过近、价格接近锚点或数据不完整时返回不确定，绝不硬判 Up；
//! 4. 策略自己的候选方向必须与公共方向一致，才可进入后续的概率、盘口与执行门控。
//!
//! 该模块只负责方向和数据质量，不把低价、盘口 favorite、P15、时段偏好、
//! EMA 或外部钱包交易误作独立方向证据。它们应由各策略作为候选特征处理。

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Up,
    Down,
}

impl Direction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Up => "up",
            Self::Down => "down",
        }
    }

    pub fn from_str(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "up" | "yes" => Some(Self::Up),
            "down" | "no" => Some(Self::Down),
            _ => None,
        }
    }
}

/// 不同期限的最小数据质量策略。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DirectionPolicy {
    /// 窗口开始后允许采集锚点的最大时延。
    pub max_anchor_lag_s: i64,
    /// 锚点距到期必须至少保留的提前量。
    pub min_anchor_lead_s: i64,
    /// 行情观测最多允许的陈旧秒数。
    pub max_observation_age_s: i64,
    /// 临近结算不再发起新的方向仓位的最少剩余秒数。
    pub min_remaining_s: i64,
    /// 价格相对锚点的最小显著移动，单位为 bps；死区内方向不确定。
    pub deadband_bps: f64,
}

impl DirectionPolicy {
    /// 按合约窗口分钟数选择策略。未知/非正期限采用最保守的长周期策略。
    pub fn for_window_minutes(minutes: i64) -> Self {
        match minutes {
            1..=5 => Self {
                max_anchor_lag_s: 30,
                min_anchor_lead_s: 60,
                max_observation_age_s: 10,
                min_remaining_s: 10,
                deadband_bps: 1.0,
            },
            6..=60 => Self {
                max_anchor_lag_s: 60,
                min_anchor_lead_s: 120,
                max_observation_age_s: 30,
                min_remaining_s: 60,
                deadband_bps: 2.0,
            },
            _ => Self {
                max_anchor_lag_s: 300,
                min_anchor_lead_s: 600,
                max_observation_age_s: 120,
                min_remaining_s: 600,
                deadband_bps: 3.0,
            },
        }
    }
}

/// 由主循环在决策时构造；所有时间均应使用事件时间或单调可审计的接收时间。
#[derive(Debug, Clone, Copy)]
pub struct DirectionInput {
    pub window_minutes: i64,
    pub now_ts: i64,
    pub start_ts: i64,
    pub end_ts: i64,
    pub anchor_price: Option<f64>,
    pub anchor_ts: Option<i64>,
    pub observed_price: Option<f64>,
    pub observed_ts: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum DirectionAssessment {
    Confirmed {
        direction: Direction,
        move_bps: f64,
        observation_age_s: i64,
        remaining_s: i64,
    },
    Indeterminate {
        reason: String,
    },
}

impl DirectionAssessment {
    pub fn direction(&self) -> Option<Direction> {
        match self {
            Self::Confirmed { direction, .. } => Some(*direction),
            Self::Indeterminate { .. } => None,
        }
    }

    pub fn allows(&self, candidate: Direction) -> bool {
        self.direction() == Some(candidate)
    }

    pub fn reason(&self) -> &str {
        match self {
            Self::Confirmed { .. } => "confirmed",
            Self::Indeterminate { reason } => reason,
        }
    }
}

/// 基于同一期限策略评估锚点相对最新观测的方向。
///
/// 这不是概率模型：它只提供一个可审计的方向基线与 fail-closed 数据质量门。
/// 上层还必须检查盘口深度、目标规模 VWAP、费用与策略特有特征。
pub fn assess(input: DirectionInput) -> DirectionAssessment {
    let policy = DirectionPolicy::for_window_minutes(input.window_minutes);
    if input.start_ts >= input.end_ts {
        return DirectionAssessment::Indeterminate {
            reason: "invalid_window".into(),
        };
    }
    if input.now_ts < input.start_ts {
        return DirectionAssessment::Indeterminate {
            reason: "window_not_started".into(),
        };
    }
    let remaining_s = input.end_ts - input.now_ts;
    if remaining_s < policy.min_remaining_s {
        return DirectionAssessment::Indeterminate {
            reason: "too_close_to_expiry".into(),
        };
    }
    let (anchor, anchor_ts) = match (input.anchor_price, input.anchor_ts) {
        (Some(price), Some(ts)) if price.is_finite() && price > 0.0 => (price, ts),
        _ => {
            return DirectionAssessment::Indeterminate {
                reason: "missing_or_invalid_anchor".into(),
            }
        }
    };
    if anchor_ts < input.start_ts || anchor_ts > input.start_ts + policy.max_anchor_lag_s {
        return DirectionAssessment::Indeterminate {
            reason: "anchor_outside_capture_window".into(),
        };
    }
    if anchor_ts > input.end_ts - policy.min_anchor_lead_s {
        return DirectionAssessment::Indeterminate {
            reason: "anchor_not_early_enough".into(),
        };
    }
    let (observed, observed_ts) = match (input.observed_price, input.observed_ts) {
        (Some(price), Some(ts)) if price.is_finite() && price > 0.0 => (price, ts),
        _ => {
            return DirectionAssessment::Indeterminate {
                reason: "missing_or_invalid_observation".into(),
            }
        }
    };
    if observed_ts > input.now_ts {
        return DirectionAssessment::Indeterminate {
            reason: "observation_from_future".into(),
        };
    }
    let observation_age_s = input.now_ts - observed_ts;
    if observation_age_s > policy.max_observation_age_s {
        return DirectionAssessment::Indeterminate {
            reason: "stale_observation".into(),
        };
    }
    let move_bps = (observed / anchor - 1.0) * 10_000.0;
    if move_bps.abs() < policy.deadband_bps {
        return DirectionAssessment::Indeterminate {
            reason: "inside_direction_deadband".into(),
        };
    }
    let direction = if move_bps > 0.0 {
        Direction::Up
    } else {
        Direction::Down
    };
    DirectionAssessment::Confirmed {
        direction,
        move_bps,
        observation_age_s,
        remaining_s,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(minutes: i64) -> DirectionInput {
        DirectionInput {
            window_minutes: minutes,
            now_ts: 1_100,
            start_ts: 1_000,
            end_ts: 1_300,
            anchor_price: Some(100.0),
            anchor_ts: Some(1_010),
            observed_price: Some(100.10),
            observed_ts: Some(1_095),
        }
    }

    #[test]
    fn five_minute_policy_confirms_fresh_up_move() {
        let result = assess(input(5));
        assert!(matches!(
            result,
            DirectionAssessment::Confirmed {
                direction: Direction::Up,
                ..
            }
        ));
        assert!(result.allows(Direction::Up));
        assert!(!result.allows(Direction::Down));
    }

    #[test]
    fn flat_price_is_indeterminate_not_up() {
        let mut i = input(5);
        i.observed_price = Some(100.0);
        assert!(
            matches!(assess(i), DirectionAssessment::Indeterminate { reason } if reason == "inside_direction_deadband")
        );
    }

    #[test]
    fn stale_short_window_observation_is_rejected() {
        let mut i = input(5);
        i.observed_ts = Some(1_089); // 11 秒前，超过 5m 的 10 秒上限。
        assert!(
            matches!(assess(i), DirectionAssessment::Indeterminate { reason } if reason == "stale_observation")
        );
    }

    #[test]
    fn short_window_rejects_late_anchor() {
        let mut i = input(5);
        i.anchor_ts = Some(1_031);
        assert!(
            matches!(assess(i), DirectionAssessment::Indeterminate { reason } if reason == "anchor_outside_capture_window")
        );
    }

    #[test]
    fn long_window_uses_relaxed_but_bounded_policy() {
        let mut i = input(240);
        i.end_ts = 20_000;
        i.now_ts = 10_000;
        i.anchor_ts = Some(1_200);
        i.observed_ts = Some(9_900);
        i.observed_price = Some(99.0);
        assert!(matches!(
            assess(i),
            DirectionAssessment::Confirmed {
                direction: Direction::Down,
                ..
            }
        ));
    }

    #[test]
    fn expiry_buffer_is_fail_closed() {
        let mut i = input(5);
        i.now_ts = 1_295;
        i.observed_ts = Some(1_294);
        assert!(
            matches!(assess(i), DirectionAssessment::Indeterminate { reason } if reason == "too_close_to_expiry")
        );
    }

    #[test]
    fn horizon_policies_remain_distinct_and_bounded() {
        let short = DirectionPolicy::for_window_minutes(5);
        let hourly = DirectionPolicy::for_window_minutes(60);
        let long = DirectionPolicy::for_window_minutes(240);
        assert_eq!(short.max_observation_age_s, 10);
        assert_eq!(hourly.max_observation_age_s, 30);
        assert_eq!(long.max_observation_age_s, 120);
        assert!(short.deadband_bps < hourly.deadband_bps);
        assert!(hourly.deadband_bps < long.deadband_bps);
    }

    #[test]
    fn direction_aliases_are_explicit() {
        assert_eq!(Direction::from_str("up"), Some(Direction::Up));
        assert_eq!(Direction::from_str("YES"), Some(Direction::Up));
        assert_eq!(Direction::from_str("down"), Some(Direction::Down));
        assert_eq!(Direction::from_str("No"), Some(Direction::Down));
        assert_eq!(Direction::from_str("sideways"), None);
    }

    #[test]
    fn future_observation_is_rejected() {
        let mut i = input(5);
        i.observed_ts = Some(i.now_ts + 1);
        assert!(
            matches!(assess(i), DirectionAssessment::Indeterminate { reason } if reason == "observation_from_future")
        );
    }

    #[test]
    fn missing_anchor_fails_closed_for_every_candidate() {
        let mut i = input(5);
        i.anchor_price = None;
        let result = assess(i);
        assert!(
            matches!(result, DirectionAssessment::Indeterminate { ref reason } if reason == "missing_or_invalid_anchor")
        );
        assert!(!result.allows(Direction::Up));
        assert!(!result.allows(Direction::Down));
    }
}

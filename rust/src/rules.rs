// Task 14: 风控门 (risk gate rules).
//
// 每日回撤硬停 + 单窗口 size 上限 + 亏损后冷却。day 由 now/86400 推导,
// check() 与 record_result() 均在越过日界时重置 daily_pnl。

use crate::config::Strategy;

pub enum GateResult {
    Allow,
    Reject { reason: String },
}

pub struct RiskState {
    pub day: i64,
    pub daily_pnl: f64,
    pub cooldown_until: i64,
}

impl RiskState {
    pub fn new() -> Self { Self { day: 0, daily_pnl: 0.0, cooldown_until: 0 } }

    pub fn check(&mut self, cfg: &Strategy, now: i64, size: f64) -> GateResult {
        if size > cfg.max_size_per_window {
            return GateResult::Reject { reason: "size cap".into() };
        }
        self.gate(cfg, now)
    }

    /// 引擎买入门(comeback/hongmeng 共享):日停 + 亏损冷却,不含 size cap
    /// (引擎自带档位上限,$5/$3/$1 无需 max_size_per_window)。扫尾 check 复用它。
    pub fn gate(&mut self, cfg: &Strategy, now: i64) -> GateResult {
        let day = now / 86400;
        if day != self.day { self.day = day; self.daily_pnl = 0.0; }
        if cfg.daily_stop > 0.0 && self.daily_pnl < -cfg.daily_stop {
            return GateResult::Reject { reason: "daily stop".into() };
        }
        if now < self.cooldown_until {
            return GateResult::Reject { reason: "cooldown".into() };
        }
        GateResult::Allow
    }

    pub fn record_result(&mut self, now: i64, pnl: f64, cfg: &Strategy) {
        let day = now / 86400;
        if day != self.day { self.day = day; self.daily_pnl = 0.0; }
        self.daily_pnl += pnl;
        if pnl < 0.0 {
            self.cooldown_until = now + cfg.cooldown_after_loss as i64 * 300;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn cfg() -> crate::config::Strategy {
        crate::config::Strategy { price_min: 0.99, entry_window_s: 10,
            max_size_per_window: 100.0, daily_stop: 200.0, cooldown_after_loss: 1, only_5m: true }
    }
    #[test]
    fn daily_stop_halts() {
        let mut rs = RiskState::new();
        let mut c = cfg(); c.daily_stop = 10.0;
        rs.record_result(0, -20.0, &c);
        assert!(matches!(rs.check(&c, 0, 10.0), GateResult::Reject{..}));
    }
    #[test]
    fn cooldown_after_loss() {
        let mut rs = RiskState::new();
        let c = cfg();
        rs.record_result(1000, -50.0, &c); // loss at t=1000
        // 冷却 1 窗口(300s),t=1300 内拒绝
        assert!(matches!(rs.check(&c, 1100, 10.0), GateResult::Reject{..}));
        assert!(matches!(rs.check(&c, 1600, 10.0), GateResult::Allow));
    }
    #[test]
    fn gate_daily_stop_halts_engines() {
        let mut rs = RiskState::new();
        let mut c = cfg(); c.daily_stop = 10.0;
        rs.record_result(0, -20.0, &c);
        // 日停触发 → 引擎买入门拒绝(与 check 无关 size)
        assert!(matches!(rs.gate(&c, 0), GateResult::Reject{..}));
        // 亏损冷却期内仍拒绝
        assert!(matches!(rs.gate(&c, 100), GateResult::Reject{..}));
    }
    #[test]
    fn gate_day_reset_clears_stop() {
        let mut rs = RiskState::new();
        let mut c = cfg(); c.daily_stop = 10.0;
        rs.record_result(0, -20.0, &c);
        // 次日跨日:daily_pnl 重置 → 重新允许
        assert!(matches!(rs.gate(&c, 86400), GateResult::Allow));
    }
    #[test]
    fn gate_ignores_size_cap() {
        let mut rs = RiskState::new();
        let c = cfg();
        // gate 不管 size cap(引擎自带档位);超大 size 仍 Allow,由 check 单独管
        assert!(matches!(rs.gate(&c, 100), GateResult::Allow));
    }
}

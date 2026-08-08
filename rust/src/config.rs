use anyhow::Result;
use serde::Deserialize;
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub market: Market,
    pub strategy: Strategy,
    pub broker: Broker,
    #[serde(default)]
    pub twap: Twap,
    #[serde(default)]
    pub comeback: Comeback,
    #[serde(default)]
    pub orderflow: OrderFlow,
    #[serde(default)]
    pub strategy_d: StrategyD,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Twap {
    #[serde(default = "default_twap_enabled")]
    pub enabled: bool,
    #[serde(default = "default_twap_url")]
    pub url: String,
    #[serde(default = "default_twap_eps")]
    pub trend_eps: f64,
    #[serde(default = "default_twap_use_ref")]
    pub use_ref_cross: bool,
}

fn default_twap_enabled() -> bool { false }
fn default_twap_url() -> String { "http://127.0.0.1:8901".into() }
/// 相对阈值:twap30 与 twap60 的偏差超过 twap60 的 0.05% 视为翻盘趋势。
fn default_twap_eps() -> f64 { 0.0005 }
fn default_twap_use_ref() -> bool { true }

/// `#[serde(default)]` 于 `Config.twap` 需要 `Twap: Default`(缺 `[twap]` 段时整段取默认)。
impl Default for Twap {
    fn default() -> Self {
        Self {
            enabled: default_twap_enabled(),
            url: default_twap_url(),
            trend_eps: default_twap_eps(),
            use_ref_cross: default_twap_use_ref(),
        }
    }
}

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
    #[serde(default = "default_cb_min_entry")]
    pub min_entry_price: f64,
    #[serde(default = "default_cb_t1_shares")]
    pub t1_shares: u32,
    #[serde(default = "default_cb_t2_shares")]
    pub t2_shares: u32,
    #[serde(default = "default_cb_t3_shares")]
    pub t3_shares: u32,
    #[serde(default = "default_cb_revert")]
    pub revert: f64,           // 拐点回升幅度:best_ask 触底后回升超过 running_min+revert 才买(抓最低入场价)
}

fn default_cb_enabled() -> bool { false }
fn default_cb_percentile() -> f64 { 15.0 }
fn default_cb_window() -> i64 { 50 }
fn default_cb_tier1_max() -> f64 { 0.15 }
fn default_cb_tier1_size() -> f64 { 5.0 }
fn default_cb_tier2_max() -> f64 { 0.25 }
fn default_cb_tier2_size() -> f64 { 3.0 }
fn default_cb_tier3_size() -> f64 { 1.0 }
fn default_cb_min_entry() -> f64 { 0.15 }
fn default_cb_t1_shares() -> u32 { 50 }
fn default_cb_t2_shares() -> u32 { 15 }
fn default_cb_t3_shares() -> u32 { 5 }
fn default_cb_revert() -> f64 { 0.005 }

/// 订单流反转信号配置(comeback C 路反转确认门)。
#[derive(Debug, Clone, Deserialize)]
pub struct OrderFlow {
    #[serde(default = "default_of_enabled")] pub enabled: bool,
    #[serde(default = "default_of_theta")] pub theta_depth: f64,
    #[serde(default = "default_of_nlevels")] pub n_levels: usize,
    #[serde(default = "default_of_midwin")] pub mid_window: usize,
    #[serde(default = "default_of_mideps")] pub mid_eps: f64,
}
fn default_of_enabled() -> bool { true }
fn default_of_theta() -> f64 { 1.5 }
fn default_of_nlevels() -> usize { 5 }
fn default_of_midwin() -> usize { 10 }
fn default_of_mideps() -> f64 { 0.0 }
impl Default for OrderFlow {
    fn default() -> Self {
        Self {
            enabled: default_of_enabled(), theta_depth: default_of_theta(),
            n_levels: default_of_nlevels(), mid_window: default_of_midwin(),
            mid_eps: default_of_mideps(),
        }
    }
}

/// 策略 D(反方向深跌抄底):comeback 任一路 WON(买 up 赢)→ 该品种激活 N 期窗口,
/// 期内 down token best_ask <= max_ask 时买 down `shares` 股。赌盈利后市场反转 +
/// 反方向被过度抛售至深跌区的高赔率反弹。
#[derive(Debug, Clone, Deserialize)]
pub struct StrategyD {
    #[serde(default = "default_sd_enabled")]
    pub enabled: bool,
    #[serde(default = "default_sd_max_ask")]
    pub max_ask: f64,    // down best_ask <= 此值才买(深跌区上限)
    #[serde(default = "default_sd_shares")]
    pub shares: u32,     // 固定股数
    #[serde(default = "default_sd_periods")]
    pub periods: u8,     // 盈利后激活的期数窗口
}
fn default_sd_enabled() -> bool { true }
fn default_sd_max_ask() -> f64 { 0.1 }
fn default_sd_shares() -> u32 { 5 }
fn default_sd_periods() -> u8 { 5 }
impl Default for StrategyD {
    fn default() -> Self {
        Self {
            enabled: default_sd_enabled(), max_ask: default_sd_max_ask(),
            shares: default_sd_shares(), periods: default_sd_periods(),
        }
    }
}

/// `#[serde(default)]` 于 `Config.comeback` 需要 `Comeback: Default`(缺 `[comeback]` 段时整段取默认)。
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
            min_entry_price: default_cb_min_entry(),
            t1_shares: default_cb_t1_shares(),
            t2_shares: default_cb_t2_shares(),
            t3_shares: default_cb_t3_shares(),
            revert: default_cb_revert(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct Market {
    pub underlyings: Vec<String>,
    pub windows: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Strategy {
    pub price_min: f64,
    pub entry_window_s: i64,
    pub max_size_per_window: f64,
    pub daily_stop: f64,
    pub cooldown_after_loss: u32,
    pub only_5m: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Broker {
    pub mode: String,
    #[serde(default = "default_sidecar_url")]
    pub sidecar_url: String,
    #[serde(default = "default_live_tif")]
    pub live_tif: String,
}

fn default_sidecar_url() -> String { "http://127.0.0.1:8899".into() }
fn default_live_tif() -> String { "FOK".into() }

impl Config {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let txt = std::fs::read_to_string(path)?;
        let c: Self = toml::from_str(&txt)?;
        c.validate()?;
        Ok(c)
    }

    /// 加载后校验:防止误配致实盘超额下单(见 F6)。
    /// - tier_size ∈ [0.5, 25.0]:三档下注 USDC 额,超出即配置错误。
    /// - tier_max ∈ (0, 1.0):分档价格上界,须在 (0,1) 开区间。
    /// - tier1_max < tier2_max:档位须递增。
    /// - sidecar 模式 daily_stop > 0:实盘必须有日停(模拟 paper 可为 0)。
    pub fn validate(&self) -> Result<()> {
        let tier_bounds = [(self.comeback.tier1_size, "tier1_size"),
                           (self.comeback.tier2_size, "tier2_size"),
                           (self.comeback.tier3_size, "tier3_size")];
        for (v, name) in tier_bounds {
            if !(0.5..=25.0).contains(&v) {
                return Err(anyhow::anyhow!("{name}={v} 越界 [0.5, 25.0],配置错误"));
            }
        }
        // 股数档须 ≥5(实盘最小手数);min_entry_price 须 ∈ [0,1)。
        for (v, name) in [(self.comeback.t1_shares, "t1_shares"),
                          (self.comeback.t2_shares, "t2_shares"),
                          (self.comeback.t3_shares, "t3_shares")] {
            if v < 5 {
                return Err(anyhow::anyhow!("{name}={v} < 5(实盘最小手数)"));
            }
        }
        if !(0.0..1.0).contains(&self.comeback.min_entry_price) {
            return Err(anyhow::anyhow!("min_entry_price={} 须 ∈ [0,1)", self.comeback.min_entry_price));
        }
        for (v, name) in [(self.comeback.tier1_max, "tier1_max"), (self.comeback.tier2_max, "tier2_max")] {
            if !(0.0..1.0).contains(&v) {
                return Err(anyhow::anyhow!("{name}={v} 越界 (0, 1.0),配置错误"));
            }
        }
        if self.comeback.tier1_max >= self.comeback.tier2_max {
            return Err(anyhow::anyhow!("tier1_max({}) 须 < tier2_max({})",
                self.comeback.tier1_max, self.comeback.tier2_max));
        }
        // [orderflow]:theta_depth>0(防 fail-open,<=0 深度门失效);mid_window>=2(momentum 需前后半)。
        if self.orderflow.enabled {
            if self.orderflow.theta_depth <= 0.0 {
                return Err(anyhow::anyhow!("orderflow.theta_depth={} 须 > 0(<=0 深度门 fail-open)",
                    self.orderflow.theta_depth));
            }
            if self.orderflow.mid_window < 2 {
                return Err(anyhow::anyhow!("orderflow.mid_window={} 须 >= 2", self.orderflow.mid_window));
            }
        }
        // [strategy_d]:max_ask∈(0,1)(0=永不成交,>=1=深度套牢);shares>=5;periods>=1。
        if self.strategy_d.enabled {
            if !(0.0..1.0).contains(&self.strategy_d.max_ask) {
                return Err(anyhow::anyhow!("strategy_d.max_ask={} 须 ∈ (0,1)", self.strategy_d.max_ask));
            }
            if self.strategy_d.shares < 5 {
                return Err(anyhow::anyhow!("strategy_d.shares={} 须 >= 5", self.strategy_d.shares));
            }
            if self.strategy_d.periods < 1 {
                return Err(anyhow::anyhow!("strategy_d.periods={} 须 >= 1", self.strategy_d.periods));
            }
        }
        if self.broker.mode == "sidecar" && self.strategy.daily_stop <= 0.0 {
            return Err(anyhow::anyhow!("sidecar 模式 daily_stop={} 须 > 0(实盘必须日停)",
                self.strategy.daily_stop));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_default_toml() {
        // NB (deviation from brief): the brief's test used "../../config/strategy.toml",
        // which is WRONG — `cargo test` runs with CWD = rust/, so the config is one level
        // up. Anchor an absolute path at the crate dir (CARGO_MANIFEST_DIR) to be
        // CWD-independent.
        let cfg_path = concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml");
        let c = Config::load(cfg_path).expect("load config");
        // 实盘部署模式 = sidecar,且 TWAP 门已启用;纸面回退 mode=paper 时此断言需同步。
        assert!(c.broker.mode == "paper" || c.broker.mode == "sidecar");
        assert!(c.strategy.price_min > 0.9);
        assert!(c.strategy.entry_window_s > 0);
        assert!(c.strategy.max_size_per_window > 0.0);
    }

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

    #[test]
    fn parse_orderflow_section() {
        let c = Config::load(concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml")).unwrap();
        assert!(c.orderflow.enabled);
        assert!((c.orderflow.theta_depth - 1.5).abs() < 1e-9);
        assert_eq!(c.orderflow.mid_window, 10);
        assert!((c.comeback.min_entry_price - 0.02).abs() < 1e-9);
        assert!((c.comeback.revert - 0.005).abs() < 1e-9);
        assert_eq!(c.comeback.t2_shares, 10);
    }

    #[test]
    fn validate_rejects_shares_below_5() {
        let mut c = Config::load(concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml")).unwrap();
        c.comeback.t3_shares = 3;
        assert!(c.validate().is_err());
    }
}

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
}

fn default_cb_enabled() -> bool { false }
fn default_cb_percentile() -> f64 { 15.0 }
fn default_cb_window() -> i64 { 50 }
fn default_cb_tier1_max() -> f64 { 0.15 }
fn default_cb_tier1_size() -> f64 { 5.0 }
fn default_cb_tier2_max() -> f64 { 0.25 }
fn default_cb_tier2_size() -> f64 { 3.0 }
fn default_cb_tier3_size() -> f64 { 1.0 }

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
        Ok(toml::from_str(&txt)?)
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
}

use anyhow::Result;
use serde::Deserialize;
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub market: Market,
    pub strategy: Strategy,
    pub broker: Broker,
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
        assert_eq!(c.broker.mode, "paper");
        assert!(c.strategy.price_min > 0.9);
        assert!(c.strategy.entry_window_s > 0);
    }
}

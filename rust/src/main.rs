mod config;
mod store;
mod ws;
mod signal;
mod rules;
mod broker;

use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let cfg = config::Config::load("config/strategy.toml")?;
    tracing::info!("loaded config: {:?}", cfg.broker.mode);
    Ok(())
}

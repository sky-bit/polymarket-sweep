pub mod live;
pub mod paper;

use anyhow::Result;

pub struct Fill {
    pub asset: String,
    pub size: f64,
    pub price: f64,
    pub ts: i64,
}

pub trait Broker {
    fn place_buy(&mut self, asset: &str, size: f64, price: f64) -> Result<Fill>;
    fn cash(&self) -> f64;
}

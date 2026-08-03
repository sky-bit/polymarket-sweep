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
    /// 以限价买入。`available_size` 为盘口最优卖价档的可成交量(book depth):
    /// 实际成交 ≤ min(size, available_size);`available_size <= 0`(空盘口/无流动性)不成交。
    fn place_buy(&mut self, asset: &str, size: f64, price: f64, available_size: f64) -> Result<Fill>;
    fn cash(&self) -> f64;
}

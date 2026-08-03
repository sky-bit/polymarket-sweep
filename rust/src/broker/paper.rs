use super::{Broker, Fill};
use anyhow::{anyhow, Result};
use std::time::{SystemTime, UNIX_EPOCH};

pub struct PaperBroker { pub cash: f64 }

impl Broker for PaperBroker {
    fn place_buy(&mut self, asset: &str, size: f64, price: f64, available_size: f64) -> Result<Fill> {
        // 盘口深度封顶:实际成交 ≤ min(size, available_size)。空盘口/无流动性
        // (available_size <= 0)不成交 —— 绝不合成一个假成交。
        if available_size <= 0.0 {
            return Err(anyhow!("no liquidity at ask (available_size={available_size})"));
        }
        let fill_size = size.min(available_size);
        let cost = fill_size * price;
        if cost > self.cash + 1e-9 {
            return Err(anyhow!("insufficient cash: need {cost:.2} have {:.2}", self.cash));
        }
        self.cash -= cost;
        let ts = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        Ok(Fill { asset: asset.into(), size: fill_size, price, ts })
    }
    fn cash(&self) -> f64 { self.cash }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::Broker;
    #[test]
    fn buy_costs_cash() {
        let mut b = PaperBroker { cash: 500.0 };
        b.place_buy("asset", 100.0, 0.99, 1000.0).unwrap();
        assert!((b.cash - 401.0).abs() < 1e-6);
    }
    #[test]
    fn insufficient_cash() {
        let mut b = PaperBroker { cash: 10.0 };
        assert!(b.place_buy("asset", 100.0, 0.99, 1000.0).is_err());
    }
    #[test]
    fn fill_capped_by_available_size() {
        // 盘口深度不足:请求 100 但最优卖价档只有 40 → 实际成交 40,现金按 40 扣。
        let mut b = PaperBroker { cash: 500.0 };
        let f = b.place_buy("asset", 100.0, 0.99, 40.0).unwrap();
        assert!((f.size - 40.0).abs() < 1e-9);
        assert!((b.cash - (500.0 - 40.0 * 0.99)).abs() < 1e-6);
    }
    #[test]
    fn no_liquidity_returns_error() {
        // 空盘口/无流动性(available_size <= 0)→ 不成交,返回错误,现金不变。
        let mut b = PaperBroker { cash: 500.0 };
        assert!(b.place_buy("asset", 100.0, 0.99, 0.0).is_err());
        assert!(b.place_buy("asset", 100.0, 0.99, -1.0).is_err());
        assert!((b.cash - 500.0).abs() < 1e-9);
    }
}

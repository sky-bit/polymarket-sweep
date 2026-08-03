use super::{Broker, Fill};
use anyhow::{anyhow, Result};
use std::time::{SystemTime, UNIX_EPOCH};

pub struct PaperBroker { pub cash: f64 }

impl Broker for PaperBroker {
    fn place_buy(&mut self, asset: &str, size: f64, price: f64) -> Result<Fill> {
        let cost = size * price;
        if cost > self.cash + 1e-9 {
            return Err(anyhow!("insufficient cash: need {cost:.2} have {:.2}", self.cash));
        }
        self.cash -= cost;
        let ts = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        Ok(Fill { asset: asset.into(), size, price, ts })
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
        b.place_buy("asset", 100.0, 0.99).unwrap();
        assert!((b.cash - 401.0).abs() < 1e-6);
    }
    #[test]
    fn insufficient_cash() {
        let mut b = PaperBroker { cash: 10.0 };
        assert!(b.place_buy("asset", 100.0, 0.99).is_err());
    }
}

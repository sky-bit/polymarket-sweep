pub mod live;
pub mod paper;

use anyhow::Result;
use crate::broker::{live::SidecarBroker, paper::PaperBroker};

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

pub enum AnyBroker {
    Paper(PaperBroker),
    Sidecar(SidecarBroker),
}

impl AnyBroker {
    pub fn from_mode(mode: &str, url: &str, tif: &str, starting_cash: f64) -> Self {
        match mode {
            "sidecar" => AnyBroker::Sidecar(SidecarBroker::new(url.into(), tif.into(), starting_cash)),
            _ => AnyBroker::Paper(PaperBroker { cash: starting_cash }),
        }
    }

    pub async fn place_buy(&mut self, asset: &str, condition_id: &str, size: f64, price: f64, available: f64) -> Result<Fill> {
        match self {
            AnyBroker::Paper(p) => p.place_buy(asset, size, price, available),
            AnyBroker::Sidecar(s) => s.place_buy(asset, condition_id, size, price).await,
        }
    }

    pub fn cash(&self) -> f64 {
        match self {
            AnyBroker::Paper(p) => p.cash,
            AnyBroker::Sidecar(s) => s.cash(),
        }
    }

    /// 真实余额(sidecar 从 /balance 取;paper 返回本地 cash)。
    pub async fn balance(&self) -> Result<f64> {
        match self {
            AnyBroker::Sidecar(s) => s.balance().await,
            AnyBroker::Paper(_) => Ok(self.cash()),
        }
    }

    pub fn set_cash(&mut self, c: f64) {
        match self {
            AnyBroker::Paper(p) => p.cash = c,
            AnyBroker::Sidecar(s) => s.set_cash(c),
        }
    }

    pub fn is_live(&self) -> bool {
        matches!(self, AnyBroker::Sidecar(_))
    }

    pub async fn trigger_redeem(&mut self, condition_id: &str, winner: &str) -> Result<()> {
        match self {
            AnyBroker::Sidecar(s) => s.trigger_redeem(condition_id, winner).await,
            AnyBroker::Paper(_) => Ok(()),  // paper 无链上赎回
        }
    }

    /// 启动对账:返回无法确认的仓位数(unresolved)。Paper 无对账(本地模拟,无不可见仓位)。
    pub async fn reconcile(&self) -> Result<u32> {
        match self {
            AnyBroker::Sidecar(s) => s.reconcile().await,
            AnyBroker::Paper(_) => Ok(0),
        }
    }
}

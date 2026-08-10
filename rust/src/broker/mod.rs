pub mod live;
pub mod paper;

use anyhow::{anyhow, Result};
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

/// GTC 限价单结果(2026-08-11):Filled=立即成交;Live=挂单未成交(引擎记录 pending 跟踪)。
pub enum GtcResult {
    Filled(Fill),
    Live { order_id: String, shares: f64, price: f64 },
}

/// 挂单状态查询结果(2026-08-11,结算前核对 GTC 挂单是否真实成交)。
#[derive(Debug, Clone)]
pub struct OrderStatus {
    pub status: String,   // FILLED / LIVE / CANCELLED / FAILED
    pub filled_size: f64,
    pub avg_price: f64,
}

/// 真实持仓信息(2026-08-11,中途止盈用):condition_id 对应的持仓 token 当前价/成本/股数。
#[derive(Debug, Clone)]
pub struct PositionInfo {
    pub condition_id: String,
    pub asset: String,     // 持仓 token(clob token_id)
    pub cur_price: f64,    // 当前市场价(止盈触发参考)
    pub avg_price: f64,    // 平均成本价
    pub size: f64,         // 持仓股数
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

    /// 按 USDC 名义额下注(comeback 三档 $5/$3/$1 专用)。
    ///
    /// 与 `place_buy`(size=份数,扫尾路径用)的区别:此处 size 语义是 USDC 额,
    /// 各 broker 内部换算 —— Paper 按 price 算份数再走深度封顶,Sidecar 直接传 USDC
    /// 给市价单(避免 comeback 把份数当 USDC 误传 sidecar 致 N 倍超买;见 C1)。
    /// 同时解决 F2:Sidecar 下单前预检 cash >= stake_usdc,fail-closed 不提交链上订单。
    /// Paper 的 Fill.size 返回份数(与 settle 的 size×(1-price) 口径一致),
    /// Sidecar 的 Fill.size 返回成交 USDC 额(记账用 avg_price)。
    pub async fn place_buy_stake(&mut self, asset: &str, condition_id: &str,
                                 stake_usdc: f64, price: f64, available: f64) -> Result<Fill> {
        match self {
            AnyBroker::Paper(p) => {
                // Paper:份数 = USDC/price,再走 place_buy 的深度封顶 + cash 检查。
                let shares = if price > 0.0 && price.is_finite() { stake_usdc / price } else { 0.0 };
                p.place_buy(asset, shares, price, available)
            }
            AnyBroker::Sidecar(s) => {
                // Sidecar:stake_usdc 直接是市价单金额,先预检本地 cash(fail-closed,
                // 避免链上成交后本地拒绝留裸仓;见 F2),再提交。
                s.place_buy_usdc(asset, condition_id, stake_usdc, price).await
            }
        }
    }

    /// 限价买入(hongmeng 用):size=股数,price=限价,FOK。Sidecar 走限价单
    /// (绕开市价单 $1 下限);Paper 按股数在 price 成交(深度不限)。
    pub async fn place_buy_limit(&mut self, asset: &str, condition_id: &str,
                                 shares: f64, price: f64) -> Result<Fill> {
        match self {
            AnyBroker::Paper(p) => p.place_buy(asset, shares, price, 1e9),
            AnyBroker::Sidecar(s) => s.place_buy_limit(asset, condition_id, shares, price).await,
        }
    }

    /// GTC 挂单限价买入(2026-08-11,hongmeng order_mode="gtc"):size=股数,price=限价。
    /// 限价单最小 5 股、不限金额(市价单才卡 $1)。立即成交 → Filled;挂单未成交 → Live
    /// (引擎应立即 cancel,不留不可见仓位)。Paper 恒 Filled(模拟全成交)。
    pub async fn place_buy_gtc(&mut self, asset: &str, condition_id: &str,
                               shares: f64, price: f64) -> Result<GtcResult> {
        match self {
            AnyBroker::Paper(p) => {
                let f = p.place_buy(asset, shares, price, 1e9)?;
                Ok(GtcResult::Filled(f))
            }
            AnyBroker::Sidecar(s) => s.place_buy_gtc(asset, condition_id, shares, price).await,
        }
    }

    /// 取消挂单(GTC 未成交时引擎调用,防不可见仓位)。Paper 无挂单 → no-op。
    pub async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        match self {
            AnyBroker::Paper(_) => Ok(()),
            AnyBroker::Sidecar(s) => s.cancel_order(order_id).await,
        }
    }

    /// 查询挂单状态(结算前核对 GTC 是否真实成交)。None = 未找到(视作未成交)。
    pub async fn get_order_status(&self, order_id: &str) -> Result<Option<OrderStatus>> {
        match self {
            AnyBroker::Paper(_) => Ok(None),
            AnyBroker::Sidecar(s) => s.get_order_status(order_id).await,
        }
    }

    /// 卖出持仓(2026-08-11,中途止盈):size=股数,price=限价(FOK 市价化)。
    /// Paper 无真实持仓,禁止卖出(止盈检查有 is_live() 门,paper 永不调用;防误用)。
    pub async fn place_sell(&mut self, asset: &str, condition_id: &str,
                            shares: f64, price: f64) -> Result<Fill> {
        match self {
            AnyBroker::Paper(_) => Err(anyhow!("paper 无持仓,禁止卖出(place_sell 仅 live 用)")),
            AnyBroker::Sidecar(s) => s.place_sell(asset, condition_id, shares, price).await,
        }
    }

    /// 拉取真实持仓(止盈触发 + 挂单成交检测用)。Paper → 空。
    pub async fn get_positions(&self) -> Result<Vec<PositionInfo>> {
        match self {
            AnyBroker::Paper(_) => Ok(Vec::new()),
            AnyBroker::Sidecar(s) => s.get_positions().await,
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

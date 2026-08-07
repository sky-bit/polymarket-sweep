//! 订单流反转信号:L2 盘口深度失衡 + 中间价时序动量。纯函数,可单测。
//!
//! comeback C 路在 best_ask 跌破阈值后,用此模块判断是否"反转确认":
//! ① 深度失衡(累计买盘深度显著大于卖盘 → 下方有支撑)
//! ② 中间价动量(最近 K 个 mid 后半均值 > 前半均值 → 价格重心止跌回升)
//! 两条件 AND,fail-closed。

use std::collections::VecDeque;

#[derive(Debug, Clone)]
pub struct OrderFlowCfg {
    pub theta_depth: f64,  // 深度失衡阈值(累计 bid/ask > 此值)
    pub n_levels: usize,   // 累计档数(说明性;实际累计在 ws 解析层)
    pub mid_window: usize, // 中间价时序窗口
    pub mid_eps: f64,      // 动量正向容差
}

#[derive(Debug, PartialEq)]
pub enum ReversalDecision {
    Confirmed,
    NoDepth(f64),    // 实际深度比
    NoMomentum(f64), // 实际动量(后半-前半)
}

/// 每 asset 的中间价时序 ring buffer。momentum = 后半段均值 - 前半段均值。
/// 样本数 < cap 返回 None(不足以判断趋势)。
pub struct MidRingBuffer {
    buf: VecDeque<f64>,
    cap: usize,
}

impl MidRingBuffer {
    pub fn new(cap: usize) -> Self {
        Self { buf: VecDeque::with_capacity(cap), cap }
    }
    pub fn push(&mut self, mid: f64) {
        if self.buf.len() == self.cap {
            self.buf.pop_front();
        }
        self.buf.push_back(mid);
    }
    pub fn len(&self) -> usize {
        self.buf.len()
    }
    /// 后半均值 - 前半均值;样本 < cap 返回 None。
    pub fn momentum(&self) -> Option<f64> {
        if self.buf.len() < self.cap || self.cap < 2 {
            return None;
        }
        let v: Vec<f64> = self.buf.iter().copied().collect();
        let half = v.len() / 2;
        let front = v[..half].iter().sum::<f64>() / half.max(1) as f64;
        let back = v[half..].iter().sum::<f64>() / (v.len() - half).max(1) as f64;
        Some(back - front)
    }
}

/// 两条件 AND,fail-closed。cum_bid/cum_ask 为前 N 档累计深度。
pub fn reversal_confirmed(
    cum_bid: f64,
    cum_ask: f64,
    mids: &MidRingBuffer,
    cfg: &OrderFlowCfg,
) -> ReversalDecision {
    if cum_ask <= 0.0 {
        return ReversalDecision::NoDepth(0.0);
    }
    let ratio = cum_bid / cum_ask;
    if ratio <= cfg.theta_depth {
        return ReversalDecision::NoDepth(ratio);
    }
    match mids.momentum() {
        Some(m) if m > cfg.mid_eps => ReversalDecision::Confirmed,
        Some(m) => ReversalDecision::NoMomentum(m),
        None => ReversalDecision::NoMomentum(0.0), // 样本不足视为未确认
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mid_buffer_momentum_positive_when_rising() {
        let mut m = MidRingBuffer::new(4);
        for v in [0.10, 0.12, 0.14, 0.16] {
            m.push(v);
        }
        assert!(m.momentum().unwrap() > 0.0); // 后半均值 0.15 > 前半 0.11
    }

    #[test]
    fn mid_buffer_momentum_none_when_not_full() {
        let mut m = MidRingBuffer::new(4);
        m.push(0.1);
        m.push(0.2);
        assert!(m.momentum().is_none()); // 样本不足 cap
    }

    #[test]
    fn reversal_needs_both_depth_and_momentum() {
        let cfg = OrderFlowCfg {
            theta_depth: 1.5,
            n_levels: 5,
            mid_window: 4,
            mid_eps: 0.0,
        };
        let mut mids = MidRingBuffer::new(4);
        for v in [0.10, 0.12, 0.14, 0.16] {
            mids.push(v);
        }
        // 深度足(300/100=3>1.5) + 动量正 -> Confirmed
        assert!(matches!(
            reversal_confirmed(300.0, 100.0, &mids, &cfg),
            ReversalDecision::Confirmed
        ));
        // 深度不足(100/100=1<=1.5) -> NoDepth
        assert!(matches!(
            reversal_confirmed(100.0, 100.0, &mids, &cfg),
            ReversalDecision::NoDepth(_)
        ));
        // 动量不足(下跌序列) -> NoMomentum
        let mut down = MidRingBuffer::new(4);
        for v in [0.16, 0.14, 0.12, 0.10] {
            down.push(v);
        }
        assert!(matches!(
            reversal_confirmed(300.0, 100.0, &down, &cfg),
            ReversalDecision::NoMomentum(_)
        ));
    }
}

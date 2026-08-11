// 币安公开 API 行情 + 技术指标纯函数。
//
// 为 4h 指标趋势策略(EMA20/50 + RSI14 + ATR + 量比)提供底层资产 K 线数据。
// 与 5m comeback / 4h 旧趋势完全独立:只负责"拉数据 + 算指标",不下单。
//
// 设计原则:
//   - `fetch_klines` 只拉原始 K 线(含当前未完成 bar);是否已收盘由调用方
//     (fourh 的 K 线轮询)按 `open_time + interval_secs <= now` 过滤——纯函数不依赖时钟。
//   - 指标纯函数对切片计算,样本不足返回 None(冷启动不交易,调用方跳过)。
//   - EMA/RSI/ATR 均为 Wilder 平滑风格,量比为"当前已收盘 bar / 前 N 均量"。

use anyhow::Result;
use serde_json::Value;

/// K 线一行(币安 klines 前 6 字段)。`open_time` 已归一化为**秒**(币安返回毫秒)。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Kline {
    pub open_time: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

/// underlying -> 币安 USDT 现货 symbol。兜底 BTCUSDT。
pub fn symbol_for(underlying: &str) -> &'static str {
    match underlying {
        "btc" => "BTCUSDT",
        "eth" => "ETHUSDT",
        "sol" => "SOLUSDT",
        "xrp" => "XRPUSDT",
        _ => "BTCUSDT",
    }
}

/// K 线粒度 -> 单根时长(秒)。用于过滤当前未完成 bar。未知粒度兜底 1h。
pub fn interval_secs(interval: &str) -> i64 {
    match interval {
        "1m" => 60,
        "5m" => 300,
        "15m" => 900,
        "30m" => 1800,
        "1h" => 3600,
        "4h" => 14400,
        "1d" => 86400,
        _ => 3600,
    }
}

/// 拉取币安 K 线。reqwest::get 自动读 HTTPS_PROXY(与 fetch_resolution_winner 同模式)。
/// 返回含当前未完成 bar 的完整列表,由调用方过滤已收盘部分。
pub async fn fetch_klines(symbol: &str, interval: &str, limit: u32) -> Result<Vec<Kline>> {
    let url = format!(
        "https://api.binance.com/api/v3/klines?symbol={symbol}&interval={interval}&limit={limit}"
    );
    let body = reqwest::get(&url)
        .await?
        .error_for_status()?
        .text()
        .await?;
    let rows: Vec<Vec<Value>> = serde_json::from_str(&body)?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        if row.len() < 6 {
            continue;
        }
        out.push(Kline {
            open_time: row[0].as_i64().unwrap_or(0) / 1000, // 币安毫秒 → 秒(与 now_ts() 对齐)
            open: row[1].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0),
            high: row[2].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0),
            low: row[3].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0),
            close: row[4].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0),
            volume: row[5].as_str().and_then(|s| s.parse().ok()).unwrap_or(0.0),
        });
    }
    Ok(out)
}

/// EMA(指数移动平均):SMA seed + 递归。样本 < period 返回 None。
pub fn ema(values: &[f64], period: usize) -> Option<f64> {
    if values.len() < period || period == 0 {
        return None;
    }
    let mut ema: f64 = values[..period].iter().sum::<f64>() / period as f64;
    let alpha = 2.0 / (period as f64 + 1.0);
    for v in &values[period..] {
        ema = alpha * v + (1.0 - alpha) * ema;
    }
    Some(ema)
}

/// RSI(Wilder 平滑)。closes 需 >= period+1。全涨→100,全跌→0。
pub fn rsi(closes: &[f64], period: usize) -> Option<f64> {
    if closes.len() < period + 1 || period == 0 {
        return None;
    }
    let mut gains = 0.0;
    let mut losses = 0.0;
    for w in closes.windows(2).take(period) {
        let d = w[1] - w[0];
        if d >= 0.0 {
            gains += d;
        } else {
            losses += -d;
        }
    }
    let mut avg_gain = gains / period as f64;
    let mut avg_loss = losses / period as f64;
    for i in period..closes.len() - 1 {
        let d = closes[i + 1] - closes[i];
        let g = if d > 0.0 { d } else { 0.0 };
        let l = if d < 0.0 { -d } else { 0.0 };
        avg_gain = (avg_gain * (period as f64 - 1.0) + g) / period as f64;
        avg_loss = (avg_loss * (period as f64 - 1.0) + l) / period as f64;
    }
    if avg_loss == 0.0 {
        return Some(100.0);
    }
    let rs = avg_gain / avg_loss;
    Some(100.0 - 100.0 / (1.0 + rs))
}

/// ATR%(平均真实波幅百分比):Wilder 平滑 TR / last_close × 100。
pub fn atr_pct(klines: &[Kline], period: usize) -> Option<f64> {
    if klines.len() < period + 1 || period == 0 {
        return None;
    }
    let mut trs: Vec<f64> = Vec::with_capacity(klines.len() - 1);
    for w in klines.windows(2) {
        let (a, b) = (w[0], w[1]);
        let hl = b.high - b.low;
        let hc = (b.high - a.close).abs();
        let lc = (b.low - a.close).abs();
        trs.push(hl.max(hc).max(lc));
    }
    let seed: f64 = trs[..period].iter().sum::<f64>() / period as f64;
    let mut atr = seed;
    for tr in &trs[period..] {
        atr = (atr * (period as f64 - 1.0) + tr) / period as f64;
    }
    let last_close = klines.last()?.close;
    if last_close <= 0.0 {
        return None;
    }
    Some(atr / last_close * 100.0)
}

/// 量比:当前已收盘 bar(最后一根)成交量 / 前 lookback 根均量。样本不足/均量 0 → None。
pub fn volume_ratio(klines: &[Kline], lookback: usize) -> Option<f64> {
    if klines.len() < lookback + 1 || lookback == 0 {
        return None;
    }
    let last = klines.last()?.volume;
    let avg: f64 = klines[klines.len() - 1 - lookback..klines.len() - 1]
        .iter()
        .map(|k| k.volume)
        .sum::<f64>()
        / lookback as f64;
    if avg <= 0.0 {
        return None;
    }
    Some(last / avg)
}

/// 每 underlying 的指标快照(一次 K 线拉取算出,决策层只读)。
#[derive(Debug, Clone, Copy, Default)]
pub struct Indicators {
    pub ema_fast: Option<f64>,
    pub ema_slow: Option<f64>,
    pub rsi: Option<f64>,
    pub atr_pct: Option<f64>,
    pub vol_ratio: Option<f64>,
    pub last_close: f64,
    pub prev_close: f64,
    /// 最新一次 K 线拉取时的活动 bar 价格；只用作方向服务的当前观测，
    /// 不参与已收盘 K 线指标的 EMA/RSI/ATR/量比计算。
    pub observed_price: f64,
    /// `observed_price` 的本地接收时间(unix 秒)，0 表示从未成功拉取。
    pub observed_at: i64,
}

impl Indicators {
    /// 全部指标就绪才可交易(冷启动 K 线不足 → false,调用方跳过)。
    pub fn ready(&self) -> bool {
        self.ema_fast.is_some()
            && self.ema_slow.is_some()
            && self.rsi.is_some()
            && self.atr_pct.is_some()
            && self.vol_ratio.is_some()
    }

    /// 从已收盘 K 线计算全部指标。
    pub fn compute(
        klines: &[Kline],
        observed_price: f64,
        observed_at: i64,
        fast: usize,
        slow: usize,
        rsi_p: usize,
        atr_p: usize,
        vlb: usize,
    ) -> Self {
        let closes: Vec<f64> = klines.iter().map(|k| k.close).collect();
        Self {
            ema_fast: ema(&closes, fast),
            ema_slow: ema(&closes, slow),
            rsi: rsi(&closes, rsi_p),
            atr_pct: atr_pct(klines, atr_p),
            vol_ratio: volume_ratio(klines, vlb),
            last_close: closes.last().copied().unwrap_or(0.0),
            prev_close: closes.get(closes.len().saturating_sub(2)).copied().unwrap_or(0.0),
            observed_price,
            observed_at,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ema_linear_series_approaches_late_values() {
        // 线性递增 1..=60:EMA20 应明显高于早期、接近当前值。
        let vals: Vec<f64> = (1..=60).map(|i| i as f64).collect();
        let e = ema(&vals, 20).unwrap();
        assert!(e > 30.0 && e < 60.0, "ema20={e}");
        // 常数列 → EMA = 常数。
        let flat: Vec<f64> = vec![5.0; 30];
        assert_eq!(ema(&flat, 10).unwrap(), 5.0);
    }

    #[test]
    fn ema_short_sample_returns_none() {
        assert_eq!(ema(&[1.0, 2.0], 20), None);
    }

    #[test]
    fn rsi_all_up_is_100_all_down_is_0() {
        let up: Vec<f64> = (0..30).map(|i| i as f64).collect();
        assert_eq!(rsi(&up, 14).unwrap(), 100.0);
        let down: Vec<f64> = (0..30).map(|i| 30.0 - i as f64).collect();
        assert_eq!(rsi(&down, 14).unwrap(), 0.0);
        // 样本不足
        assert_eq!(rsi(&[1.0, 2.0], 14), None);
    }

    #[test]
    fn atr_pct_computed_from_range() {
        // 每根 high=low+2(固定 TR=2 相对前 close),close 递增 1。
        let k: Vec<Kline> = (0..20)
            .map(|i| Kline {
                open_time: i * 3600,
                open: i as f64,
                high: i as f64 + 2.0,
                low: i as f64,
                close: i as f64 + 1.0,
                volume: 100.0,
            })
            .collect();
        let a = atr_pct(&k, 14).unwrap();
        assert!(a > 0.0 && a < 100.0, "atr%={a}");
        assert_eq!(atr_pct(&k[..5], 14), None);
    }

    #[test]
    fn volume_ratio_doubles_when_last_double_avg() {
        let k: Vec<Kline> = (0..6)
            .map(|i| Kline {
                open_time: i * 3600, open: 1.0, high: 1.0, low: 1.0, close: 1.0,
                volume: if i == 5 { 200.0 } else { 100.0 },
            })
            .collect();
        // 前 5 根(不含当前)均量 100,当前 200 → 2.0
        assert!((volume_ratio(&k, 5).unwrap() - 2.0).abs() < 1e-9);
        assert_eq!(volume_ratio(&k[..2], 5), None);
    }

    #[test]
    fn indicators_ready_and_compute() {
        let k: Vec<Kline> = (0..120)
            .map(|i| Kline {
                open_time: i * 3600, open: i as f64, high: i as f64 + 1.0,
                low: i as f64 - 1.0, close: i as f64 + 0.5, volume: 100.0,
            })
            .collect();
        let ind = Indicators::compute(&k, 42.0, 1_000, 20, 50, 14, 14, 20);
        assert!(ind.ready());
        assert!(ind.ema_fast.unwrap() > ind.ema_slow.unwrap()); // 递增 → fast > slow
        assert_eq!(ind.last_close, 119.5);
    }
}

use anyhow::{anyhow, Result};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const RTDS_WSS: &str = "wss://ws-live-data.polymarket.com";

/// 共享 Chainlink 价格表 + 最后更新时刻(wall-clock unix 秒)。
/// RTDS pump 每写入一条合法价格即经 `record` 刷新 `last_updated`;主循环据此做行情新鲜度
/// 门控:经代理的 RTDS 同样可能"连而未静"(TCP/TLS/WS 存活但不再转发更新),价格 stale 时
/// pre-end 双信号买盘必须以最近一次真实更新时刻判定跳过,而非拿数分钟前的价格确认方向。
pub struct PriceState {
    pub prices: HashMap<String, f64>,
    /// 每个标的最近一次合法价格写入时刻。方向服务必须按标的判断新鲜度，
    /// 不能让 BTC 更新掩盖 ETH/SOL/XRP 的陈旧行情。
    pub updated_at: HashMap<String, i64>,
    /// 最近一次任意合法价格写入时刻(unix 秒);仅用于全局 feed 健康监控。
    pub last_updated: i64,
}

impl PriceState {
    pub fn new() -> Self {
        Self { prices: HashMap::new(), updated_at: HashMap::new(), last_updated: 0 }
    }

    /// 记录一条合法价格并刷新 `last_updated`。供 pump 写入共享表与单测使用。
    pub fn record(&mut self, sym: String, p: f64) {
        let now = unix_now();
        self.prices.insert(sym.clone(), p);
        self.updated_at.insert(sym, now);
        self.last_updated = now;
    }

    /// 返回某一标的的价格和该标的自身的更新时间；不存在时均为 None。
    pub fn observation(&self, sym: &str) -> (Option<f64>, Option<i64>) {
        (self.prices.get(sym).copied(), self.updated_at.get(sym).copied())
    }
}

fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// 清洗 RTDS 行情值:仅接受**有限且 > 0**的数值。解析失败 / 非有限(NaN, inf)/ <= 0
/// (0.0 占位、负值等链上异常)一律返回 None —— 这类值不得进入共享价格表。
fn clean_price(v: &Value) -> Option<f64> {
    let val = v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))?;
    if val.is_finite() && val > 0.0 {
        Some(val)
    } else {
        None
    }
}

pub struct PriceFeed {
    ws: tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    prices: Arc<Mutex<PriceState>>,
    wanted: Vec<String>,
    /// 上次对非法值告警的时刻(速率限制:每分钟至多一条)。
    last_invalid_warn: Option<std::time::Instant>,
}

impl PriceFeed {
    /// 连接 RTDS WSS,复用调用方提供的共享价格表(重连场景:价格表须跨重连存活)。
    pub async fn connect_shared(prices: Arc<Mutex<PriceState>>) -> Result<Self> {
        let ws = super::connect_wss(RTDS_WSS).await?;
        Ok(Self { ws, prices, wanted: Vec::new(), last_invalid_warn: None })
    }

    /// 订阅 Chainlink 行情。
    ///
    /// NB (deviation from Task 12 brief): 实测发现按单符号过滤订阅
    /// (`filters: {"symbol": "btc/usd"}`)时服务器返回的 `type=subscribe` 快照是
    /// **无符号标签**、且不按订阅顺序到达(实测 [btc,eth] 返回 eth 在前),无法可靠映射。
    /// 稳健做法:订阅**全部**符号(`filters: ""`),每条 `type=update` 消息都带
    /// `payload.symbol`,在客户端按 `wanted` 过滤。
    pub async fn subscribe(&mut self, symbols: &[String]) -> Result<()> {
        self.wanted = symbols.to_vec();
        let msg = serde_json::json!({
            "action": "subscribe",
            "subscriptions": [{"topic": "crypto_prices_chainlink", "type": "*", "filters": ""}],
        });
        self.ws.send(tokio_tungstenite::tungstenite::Message::Text(msg.to_string())).await?;
        Ok(())
    }

    /// 阻塞消费行情,更新共享价格表;应在独立 tokio 任务中运行。
    pub async fn pump(&mut self) -> Result<()> {
        while let Some(msg) = self.ws.next().await {
            let msg = msg?;
            if msg.is_ping() {
                self.ws.send(tokio_tungstenite::tungstenite::Message::Pong(vec![])).await?;
                continue;
            }
            let Ok(text) = msg.to_text() else { continue };
            if let Ok(v) = serde_json::from_str::<Value>(text) {
                if v["topic"].as_str() != Some("crypto_prices_chainlink") { continue; }
                let payload = &v["payload"];
                let Some(sym) = payload["symbol"].as_str() else { continue };
                if !self.wanted.is_empty() && !self.wanted.iter().any(|w| w == sym) { continue; }
                // 实测 value 是 JSON number;防御地也兼容 string。
                // 非法值(解析失败 / 非有限 / <= 0)不得进入共享价格表 —— 0.0 占位会让
                // 方向信号误判;仅在价格合法时才写入。告警按分钟速率限制,避免刷屏。
                match clean_price(&payload["value"]) {
                    Some(p) => {
                        // 写入共享表并刷新 last_updated(行情新鲜度门控的依据)。
                        self.prices.lock().unwrap().record(sym.to_string(), p);
                    }
                    None => {
                        let now = std::time::Instant::now();
                        let should_log = self
                            .last_invalid_warn
                            .map_or(true, |t| now.duration_since(t) >= Duration::from_secs(60));
                        if should_log {
                            tracing::warn!("rtds: ignoring invalid price for {sym}: {}", payload["value"]);
                            self.last_invalid_warn = Some(now);
                        }
                    }
                }
            }
        }
        Ok(())
    }

}

/// RTDS 后台泵循环(在独立 tokio 任务中运行):连接 → 订阅 → 持续 pump 直到出错/关闭,
/// 然后指数退避(1s 起 ×2 封顶 30s)重连。共享价格表 `prices` 跨重连存活,永不返回。
pub async fn rtds_loop(prices: Arc<Mutex<PriceState>>, symbols: Vec<String>) {
    let mut backoff_s: u64 = 1;
    loop {
        match rtds_connect_and_pump(prices.clone(), &symbols).await {
            Ok(()) => tracing::warn!("rtds pump ended (connection closed); reconnecting"),
            Err(e) => tracing::warn!("rtds pump error: {e}; reconnecting"),
        }
        tokio::time::sleep(Duration::from_secs(backoff_s)).await;
        backoff_s = (backoff_s * 2).min(30);
    }
}

/// 单次 RTDS 连接会话:connect(15s 超时)→ 订阅 → 持续 pump 直到出错/关闭。
async fn rtds_connect_and_pump(
    prices: Arc<Mutex<PriceState>>,
    symbols: &[String],
) -> Result<()> {
    let mut pf = tokio::time::timeout(Duration::from_secs(15), PriceFeed::connect_shared(prices))
        .await
        .map_err(|_| anyhow!("rtds connect timed out"))??;
    pf.subscribe(symbols).await?;
    pf.pump().await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parse_chainlink_update() {
        // 实测 RTDS(filters="")返回形如:
        // {"topic":"crypto_prices_chainlink","type":"update","payload":{"symbol":"btc/usd","value":64000.5}}
        let json = r#"{"topic":"crypto_prices_chainlink","type":"update","payload":{"symbol":"btc/usd","value":64000.5}}"#;
        let v: serde_json::Value = serde_json::from_str(json).unwrap();
        let payload = &v["payload"];
        let sym = payload["symbol"].as_str().unwrap();
        let val = payload["value"].as_f64().unwrap();
        assert_eq!(sym, "btc/usd");
        assert!((val - 64000.5).abs() < 1e-6);
    }

    #[test]
    fn clean_price_accepts_finite_positive() {
        assert!((clean_price(&serde_json::json!(64000.5)).unwrap() - 64000.5).abs() < 1e-9);
        // 字符串数字也兼容(防御解析)
        assert!((clean_price(&serde_json::json!("123.45")).unwrap() - 123.45).abs() < 1e-9);
    }

    #[test]
    fn price_state_records_and_stamps_last_updated() {
        // PriceState::record 写入价格并刷新 last_updated;初始(从未更新)last_updated=0。
        let mut st = PriceState::new();
        assert_eq!(st.last_updated, 0);
        assert!(st.prices.is_empty());
        st.record("btc/usd".into(), 64000.5);
        assert!((st.prices["btc/usd"] - 64000.5).abs() < 1e-9);
        let (btc, btc_ts) = st.observation("btc/usd");
        assert_eq!(btc, Some(64000.5));
        assert!(btc_ts.unwrap_or(0) > 0, "per-symbol timestamp must be set");
        assert!(st.last_updated > 0, "last_updated must be stamped on first record");
        let t = st.last_updated;
        st.record("eth/usd".into(), 3000.0);
        assert!(st.last_updated >= t);
        assert_eq!(st.observation("sol/usd"), (None, None));
        assert_eq!(st.observation("btc/usd").0, Some(64000.5));
    }

    #[test]
    fn clean_price_rejects_invalid() {
        // 解析失败 / 非有限 / <= 0 → None,不得进入价格表
        assert!(clean_price(&serde_json::json!("oops")).is_none());
        assert!(clean_price(&serde_json::json!(0.0)).is_none());
        assert!(clean_price(&serde_json::json!(-5.0)).is_none());
        assert!(clean_price(&serde_json::json!(f64::NAN)).is_none());
        assert!(clean_price(&serde_json::json!(f64::INFINITY)).is_none());
        assert!(clean_price(&serde_json::json!(f64::NEG_INFINITY)).is_none());
        assert!(clean_price(&serde_json::Value::Null).is_none());
    }
}

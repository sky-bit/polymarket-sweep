use anyhow::{anyhow, Result};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const RTDS_WSS: &str = "wss://ws-live-data.polymarket.com";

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
    prices: Arc<Mutex<HashMap<String, f64>>>,
    wanted: Vec<String>,
    /// 上次对非法值告警的时刻(速率限制:每分钟至多一条)。
    last_invalid_warn: Option<std::time::Instant>,
}

impl PriceFeed {
    /// 连接 RTDS WSS,复用调用方提供的共享价格表(重连场景:价格表须跨重连存活)。
    pub async fn connect_shared(prices: Arc<Mutex<HashMap<String, f64>>>) -> Result<Self> {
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
                        self.prices.lock().unwrap().insert(sym.to_string(), p);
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
pub async fn rtds_loop(prices: Arc<Mutex<HashMap<String, f64>>>, symbols: Vec<String>) {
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
    prices: Arc<Mutex<HashMap<String, f64>>>,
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

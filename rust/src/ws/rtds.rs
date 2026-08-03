use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

const RTDS_WSS: &str = "wss://ws-live-data.polymarket.com";

pub struct PriceFeed {
    ws: tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    prices: Arc<Mutex<HashMap<String, f64>>>,
    wanted: Vec<String>,
}

impl PriceFeed {
    pub async fn connect() -> Result<Self> {
        let ws = super::connect_wss(RTDS_WSS).await?;
        Ok(Self { ws, prices: Arc::new(Mutex::new(HashMap::new())), wanted: Vec::new() })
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
                let val = payload["value"]
                    .as_f64()
                    .or_else(|| payload["value"].as_str().and_then(|s| s.parse::<f64>().ok()))
                    .unwrap_or(0.0);
                self.prices.lock().unwrap().insert(sym.to_string(), val);
            }
        }
        Ok(())
    }

    pub fn shared(&self) -> Arc<Mutex<HashMap<String, f64>>> { self.prices.clone() }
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
}

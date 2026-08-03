use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

const RTDS_WSS: &str = "wss://ws-live-data.polymarket.com";

pub struct PriceFeed {
    ws: tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    prices: Arc<Mutex<HashMap<String, f64>>>,
}

impl PriceFeed {
    pub async fn connect() -> Result<Self> {
        let (ws, _) = tokio_tungstenite::connect_async(RTDS_WSS).await?;
        Ok(Self { ws, prices: Arc::new(Mutex::new(HashMap::new())) })
    }

    pub async fn subscribe(&mut self, symbols: &[String]) -> Result<()> {
        let subs: Vec<Value> = symbols.iter().map(|s| serde_json::json!({"topic": "crypto_prices_chainlink", "type": "*", "filters": {"symbol": s}})).collect();
        let msg = serde_json::json!({"action": "subscribe", "subscriptions": subs});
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
                if v["topic"].as_str() == Some("crypto_prices_chainlink") {
                    if let Some(sym) = v["data"]["symbol"].as_str() {
                        let val = v["data"]["value"].as_str().unwrap_or("0").parse::<f64>().unwrap_or(0.0);
                        self.prices.lock().unwrap().insert(sym.to_string(), val);
                    }
                }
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
        // RTDS 返回形如 {"topic":"crypto_prices_chainlink","type":"update","data":{"symbol":"btc/usd","value":"64000.5"}}
        let json = r#"{"topic":"crypto_prices_chainlink","type":"update","data":{"symbol":"btc/usd","value":"64000.5"}}"#;
        let v: serde_json::Value = serde_json::from_str(json).unwrap();
        let sym = v["data"]["symbol"].as_str().unwrap();
        let val: f64 = v["data"]["value"].as_str().unwrap_or("0").parse().unwrap_or(0.0);
        assert_eq!(sym, "btc/usd");
        assert!((val - 64000.5).abs() < 1e-6);
    }
}

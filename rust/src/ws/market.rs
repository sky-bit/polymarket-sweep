use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;

const MARKET_WSS: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";

#[derive(Debug, Clone, Default)]
pub struct OrderBook {
    pub best_bid: f64,
    pub best_ask: f64,
}

#[derive(Debug, Clone)]
pub enum MarketEvent {
    Book { asset_id: String, book: OrderBook },
    MarketResolved { asset_id: String, winning_asset_id: String },
}

/// 构造增量订阅/退订帧(`operation` = "subscribe" | "unsubscribe")。
/// 窗口滚动时对资产集合做增量增/删订阅,与初次 `subscribe` 共用同一 `market` 通道。
fn subscription_frame(operation: &str, assets: &[String]) -> Value {
    serde_json::json!({
        "assets_ids": assets,
        "operation": operation,
        "type": "market",
    })
}

pub struct MarketFeed {
    ws: tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
}

impl MarketFeed {
    pub async fn connect() -> Result<Self> {
        let ws = super::connect_wss(MARKET_WSS).await?;
        Ok(Self { ws })
    }

    pub async fn subscribe(&mut self, assets: &[String]) -> Result<()> {
        let msg = serde_json::json!({
            "assets_ids": assets,
            "type": "market",
            "custom_feature_enabled": true,
        });
        self.ws.send(tokio_tungstenite::tungstenite::Message::Text(msg.to_string())).await?;
        Ok(())
    }

    /// 增量订阅新资产(窗口滚动时):发送 `{"assets_ids":..., "operation":"subscribe", "type":"market"}`。
    pub async fn add_subscription(&mut self, assets: &[String]) -> Result<()> {
        let msg = subscription_frame("subscribe", assets);
        self.ws.send(tokio_tungstenite::tungstenite::Message::Text(msg.to_string())).await?;
        Ok(())
    }

    /// 增量退订旧窗口资产(窗口滚动时):发送 `{"assets_ids":..., "operation":"unsubscribe", "type":"market"}`。
    pub async fn remove_subscription(&mut self, assets: &[String]) -> Result<()> {
        let msg = subscription_frame("unsubscribe", assets);
        self.ws.send(tokio_tungstenite::tungstenite::Message::Text(msg.to_string())).await?;
        Ok(())
    }

    /// 阻塞读取下一条消息;对 PING 心跳自动响应;返回解析后的事件。
    pub async fn recv(&mut self) -> Result<Option<MarketEvent>> {
        loop {
            if let Some(msg) = self.ws.next().await {
                let msg = msg?;
                if msg.is_ping() {
                    self.ws.send(tokio_tungstenite::tungstenite::Message::Pong(vec![])).await?;
                    continue;
                }
                let text = msg.to_text()?;
                if text.trim() == "PONG" { continue; }
                let v: Value = serde_json::from_str(text)?;
                // 服务器有时把 book 快照包成数组 [{...}],取首个元素再按对象解析。
                let m = v.as_array().and_then(|a| a.first()).cloned().unwrap_or(v);
                match m["event_type"].as_str() {
                    Some("book") => {
                        // NB: `unwrap_or(&vec![])` in the brief dangles (temporary
                        // dropped while borrowed, E0716). Minimal adaptation: bind an
                        // empty vec once and borrow it for both fallbacks.
                        let empty: Vec<Value> = vec![];
                        let bids = m["bids"].as_array().unwrap_or(&empty);
                        let asks = m["asks"].as_array().unwrap_or(&empty);
                        let best_bid = bids.iter().filter_map(|b| b["price"].as_str()?.parse::<f64>().ok()).fold(0.0, f64::max);
                        let best_ask = asks.iter().filter_map(|a| a["price"].as_str()?.parse::<f64>().ok()).fold(1e9, f64::min);
                        let book = OrderBook { best_bid, best_ask: if best_ask > 1e8 { 1.0 } else { best_ask } };
                        return Ok(Some(MarketEvent::Book { asset_id: m["asset_id"].as_str().unwrap_or("").into(), book }));
                    }
                    Some("market_resolved") => {
                        return Ok(Some(MarketEvent::MarketResolved {
                            asset_id: m["asset_id"].as_str().unwrap_or("").into(),
                            winning_asset_id: m["winning_asset_id"].as_str().unwrap_or("").into(),
                        }));
                    }
                    _ => continue,
                }
            } else {
                return Ok(None); // 连接关闭
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parse_book_event() {
        let json = r#"{"event_type":"book","asset_id":"tok1","timestamp":1,"bids":[{"price":"0.50","size":"100"}],"asks":[{"price":"0.99","size":"50"}]}"#;
        let ev: serde_json::Value = serde_json::from_str(json).unwrap();
        assert_eq!(ev["event_type"], "book");
        assert_eq!(ev["asks"][0]["price"], "0.99");
    }

    #[test]
    fn book_snapshot_may_be_array_wrapped() {
        // 实测服务器初始 book 快照常包成数组 [{...}],recv 须解包首个元素。
        let json = r#"[{"event_type":"book","asset_id":"tok9","timestamp":1,"bids":[{"price":"0.10","size":"9"}],"asks":[{"price":"0.99","size":"5"}]}]"#;
        let v: serde_json::Value = serde_json::from_str(json).unwrap();
        let m = v.as_array().and_then(|a| a.first()).cloned().unwrap_or(v);
        assert_eq!(m["event_type"], "book");
        assert_eq!(m["asset_id"], "tok9");
        assert_eq!(m["asks"][0]["price"], "0.99");
    }

    #[test]
    fn add_subscription_frame_has_operation_and_assets() {
        // 校验增量订阅帧:operation=subscribe + 原样携带 assets_ids(解析 JSON,不开真实 socket)。
        let assets = vec!["tok_a".into(), "tok_b".into()];
        let frame = subscription_frame("subscribe", &assets);
        assert_eq!(frame["operation"], "subscribe");
        assert_eq!(frame["type"], "market");
        assert_eq!(frame["assets_ids"], serde_json::json!(["tok_a", "tok_b"]));
    }

    #[test]
    fn remove_subscription_frame_has_operation_and_assets() {
        // 校验增量退订帧:operation=unsubscribe + 原样携带 assets_ids。
        let assets = vec!["tok_x".into()];
        let frame = subscription_frame("unsubscribe", &assets);
        assert_eq!(frame["operation"], "unsubscribe");
        assert_eq!(frame["type"], "market");
        assert_eq!(frame["assets_ids"], serde_json::json!(["tok_x"]));
    }
}

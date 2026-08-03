use anyhow::Result;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{Sink, SinkExt, Stream, StreamExt};
use serde_json::Value;
use std::time::Duration;

const MARKET_WSS: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
/// 应用层心跳间隔:CLOB market 通道要求客户端每 10s 发送一个 TEXT `PING` 帧,服务器回
/// TEXT `PONG`。仅应答 WS 控制层 PING 不够 —— 服务器按客户端消息计时,~10s 无客户端
/// 消息即断开(实测 `Connection reset without closing handshake`),故必须主动发送。
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);

type WsStream = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;
type WsMessage = tokio_tungstenite::tungstenite::Message;
type WsSink = SplitSink<WsStream, WsMessage>;
type WsReader = SplitStream<WsStream>;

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
        "custom_feature_enabled": true,
    })
}

pub struct MarketFeed {
    writer: WsSink,
    reader: WsReader,
    /// 墙钟心跳定时器。存放在结构体内使其跨 `recv()` 调用持续:即使盘口事件密集到达
    /// (每个 recv 很快返回),PING 仍按 10s 墙钟节奏发出,不会因"每消息重置"而被稀释。
    hb: tokio::time::Interval,
}

impl MarketFeed {
    pub async fn connect() -> Result<Self> {
        let ws = super::connect_wss(MARKET_WSS).await?;
        let (writer, reader) = ws.split();
        let mut hb = tokio::time::interval(HEARTBEAT_INTERVAL);
        hb.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        hb.tick().await; // 消费首次立即 tick,让首个 PING 在完整间隔后才发送。
        Ok(Self { writer, reader, hb })
    }

    pub async fn subscribe(&mut self, assets: &[String]) -> Result<()> {
        let msg = serde_json::json!({
            "assets_ids": assets,
            "type": "market",
            "custom_feature_enabled": true,
        });
        self.writer.send(WsMessage::Text(msg.to_string())).await?;
        Ok(())
    }

    /// 增量订阅新资产(窗口滚动时):发送 `{"assets_ids":..., "operation":"subscribe", "type":"market"}`。
    pub async fn add_subscription(&mut self, assets: &[String]) -> Result<()> {
        let msg = subscription_frame("subscribe", assets);
        self.writer.send(WsMessage::Text(msg.to_string())).await?;
        Ok(())
    }

    /// 增量退订旧窗口资产(窗口滚动时):发送 `{"assets_ids":..., "operation":"unsubscribe", "type":"market"}`。
    pub async fn remove_subscription(&mut self, assets: &[String]) -> Result<()> {
        let msg = subscription_frame("unsubscribe", assets);
        self.writer.send(WsMessage::Text(msg.to_string())).await?;
        Ok(())
    }

    /// 阻塞读取下一条消息;每 10s 主动发送应用层 TEXT `PING`(服务器回 TEXT `PONG`),
    /// 对 WS 控制层 PING 自动响应 Pong,跳过文本 `PONG`;返回解析后的事件。
    pub async fn recv(&mut self) -> Result<Option<MarketEvent>> {
        recv_loop(&mut self.reader, &mut self.writer, &mut self.hb).await
    }
}

/// 核心接收循环。泛型化以便单测注入内存 mock(reader=脚本/永不产消息,writer=捕获帧的
/// sink);生产路径由 `MarketFeed::recv` 传入真实 WSS 读写半段与墙钟心跳定时器。
async fn recv_loop<S, Si>(
    reader: &mut S,
    writer: &mut Si,
    hb: &mut tokio::time::Interval,
) -> Result<Option<MarketEvent>>
where
    S: Stream<Item = Result<WsMessage, tokio_tungstenite::tungstenite::Error>> + Unpin,
    Si: Sink<WsMessage, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    loop {
        tokio::select! {
            msg = reader.next() => {
                match msg {
                    Some(Ok(msg)) => {
                        if msg.is_ping() {
                            writer.send(WsMessage::Pong(vec![])).await?;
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
                    }
                    Some(Err(e)) => return Err(e.into()),
                    None => return Ok(None), // 连接关闭
                }
            }
            _ = hb.tick() => {
                writer.send(WsMessage::Text("PING".into())).await?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};

    /// 内存 mock sink:捕获所有发送的 WsMessage 到共享 Vec,供断言(不开真实 socket)。
    struct CaptureSink {
        sent: Arc<Mutex<Vec<WsMessage>>>,
    }

    impl futures_util::Sink<WsMessage> for CaptureSink {
        type Error = tokio_tungstenite::tungstenite::Error;

        fn poll_ready(self: std::pin::Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn start_send(self: std::pin::Pin<&mut Self>, item: WsMessage) -> Result<(), Self::Error> {
            self.get_mut().sent.lock().unwrap().push(item);
            Ok(())
        }
        fn poll_flush(self: std::pin::Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(self: std::pin::Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    fn capture_sink() -> (CaptureSink, Arc<Mutex<Vec<WsMessage>>>) {
        let sent = Arc::new(Mutex::new(Vec::new()));
        (CaptureSink { sent: sent.clone() }, sent)
    }

    fn hb_interval(every: std::time::Duration) -> tokio::time::Interval {
        let mut hb = tokio::time::interval(every);
        hb.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        hb
    }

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
        assert_eq!(frame["custom_feature_enabled"], true);
        assert_eq!(frame["assets_ids"], serde_json::json!(["tok_a", "tok_b"]));
    }

    #[test]
    fn remove_subscription_frame_has_operation_and_assets() {
        // 校验增量退订帧:operation=unsubscribe + 原样携带 assets_ids。
        let assets = vec!["tok_x".into()];
        let frame = subscription_frame("unsubscribe", &assets);
        assert_eq!(frame["operation"], "unsubscribe");
        assert_eq!(frame["type"], "market");
        assert_eq!(frame["custom_feature_enabled"], true);
        assert_eq!(frame["assets_ids"], serde_json::json!(["tok_x"]));
    }

    #[tokio::test]
    async fn recv_loop_emits_app_ping_on_heartbeat() {
        // 静默连接:reader 永不产消息(模拟服务器无推送),writer 捕获发出的帧;
        // 一个心跳间隔后应捕获到一条 TEXT "PING"(CLOB 文档要求的应用层心跳)。
        let (mut writer, sent) = capture_sink();
        let mut reader = futures_util::stream::pending::<
            Result<WsMessage, tokio_tungstenite::tungstenite::Error>,
        >();
        let mut hb = hb_interval(std::time::Duration::from_millis(20));
        hb.tick().await; // 与 connect() 一样消费首次立即 tick。

        let poll_result = async {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            loop {
                let frames = sent.lock().unwrap().clone();
                if let Some(f) = frames.iter().find(|m| matches!(m, WsMessage::Text(_))) {
                    assert_eq!(f, &WsMessage::Text("PING".into()));
                    return;
                }
                if std::time::Instant::now() > deadline {
                    panic!("heartbeat PING not emitted within 2s; captured={frames:?}");
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        };

        tokio::select! {
            res = recv_loop(&mut reader, &mut writer, &mut hb) => {
                // reader 永不产消息,recv_loop 不应返回;返回即测试失败(而非挂死超时)。
                panic!("recv_loop returned unexpectedly: {res:?}");
            }
            _ = poll_result => { /* PING 已捕获 */ }
        }
    }

    #[tokio::test]
    async fn recv_loop_answers_control_ping_and_skips_pong() {
        // 收到 WS 控制层 PING → 回 Pong;收到文本 "PONG"(对应用层心跳的回复)跳过;
        // reader 结束后返回 Ok(None)(连接关闭路径)。
        let (mut writer, sent) = capture_sink();
        let script = vec![
            Ok::<WsMessage, tokio_tungstenite::tungstenite::Error>(WsMessage::Ping(vec![1, 2])),
            Ok::<WsMessage, tokio_tungstenite::tungstenite::Error>(WsMessage::Text("PONG".into())),
        ];
        let mut reader = futures_util::stream::iter(script);
        let mut hb = hb_interval(std::time::Duration::from_secs(60)); // 长间隔,测试期间不触发。
        hb.tick().await;

        let result = tokio::select! {
            res = recv_loop(&mut reader, &mut writer, &mut hb) => res,
            _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {
                panic!("recv_loop did not finish within 1s (Pong/close not processed)");
            }
        };
        assert!(matches!(result, Ok(None)), "connection-close path should return Ok(None), got {result:?}");
        // 捕获帧:仅一条 Pong(控制层 PING 应答),文本 PONG 被跳过不产生帧。
        let frames = sent.lock().unwrap().clone();
        assert_eq!(frames.len(), 1, "expected exactly one Pong answer, got {frames:?}");
        assert!(matches!(&frames[0], WsMessage::Pong(_)));
    }
}

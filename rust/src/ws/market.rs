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
/// 盘口深度累计档数(前 N 档 bid/ask size 求和,供订单流深度失衡信号用)。
const DEPTH_LEVELS: usize = 5;

type WsStream = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;
type WsMessage = tokio_tungstenite::tungstenite::Message;
type WsSink = SplitSink<WsStream, WsMessage>;
type WsReader = SplitStream<WsStream>;

#[derive(Debug, Clone, Default)]
pub struct OrderBook {
    pub best_bid: f64,
    /// 最优卖价。盘口为空(无 asks)时置 `None` —— 空盘口 = 无流动性,不应成交。
    /// 绝不回退到合成 1.0:即使 entry_gate 会拒绝 > price_min 的价,`None` 语义也更准确。
    pub best_ask: Option<f64>,
    /// 最优卖价档位的可成交量(book asks 该档 size)。空盘口为 0.0;fill 按其封顶。
    pub best_ask_size: f64,
    /// 前 N 档累计 bid 深度(价格最高 N 档 size 之和,供订单流深度失衡信号)。
    pub cum_bid_depth: f64,
    /// 前 N 档累计 ask 深度(价格最低 N 档 size 之和)。
    pub cum_ask_depth: f64,
    /// 升序 ask 档位，用于需要目标规模 VWAP 的策略；保留全量快照而非只保存最优档。
    pub ask_levels: Vec<(f64, f64)>,
}

#[derive(Debug, Clone)]
pub enum MarketEvent {
    Book { asset_id: String, book: OrderBook },
    MarketResolved { assets_ids: Vec<String>, winning_asset_id: String },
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
                                // 收集 (price, size) 档位向量,再派生 best + 累计深度。
                                let mut bids_lv: Vec<(f64, f64)> = bids.iter().filter_map(|b| {
                                    Some((b["price"].as_str()?.parse::<f64>().ok()?,
                                          b["size"].as_str()?.parse::<f64>().ok()?))
                                }).collect();
                                let mut asks_lv: Vec<(f64, f64)> = asks.iter().filter_map(|a| {
                                    Some((a["price"].as_str()?.parse::<f64>().ok()?,
                                          a["size"].as_str()?.parse::<f64>().ok()?))
                                }).collect();
                                let best_bid = bids_lv.iter().map(|(p, _)| *p).fold(0.0, f64::max);
                                // 最优卖价 = 价格最小档(+ 其 size)。空盘口 → None、size=0.0。
                                asks_lv.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
                                let (best_ask_price, best_ask_size) = asks_lv.first()
                                    .map(|(p, s)| (Some(*p), *s)).unwrap_or((None, 0.0));
                                // 前 N 档累计深度:bids 降序(最高优先),asks 升序(最低优先)。
                                bids_lv.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
                                let cum_bid_depth = bids_lv.iter().take(DEPTH_LEVELS).map(|(_, s)| s).sum::<f64>();
                                let cum_ask_depth = asks_lv.iter().take(DEPTH_LEVELS).map(|(_, s)| s).sum::<f64>();
                                let book = OrderBook { best_bid, best_ask: best_ask_price, best_ask_size, cum_bid_depth, cum_ask_depth, ask_levels: asks_lv };
                                return Ok(Some(MarketEvent::Book { asset_id: m["asset_id"].as_str().unwrap_or("").into(), book }));
                            }
                            Some("market_resolved") => {
                                // 实测(2026-08-04)market_resolved 不携带单个 `asset_id`;
                                // 真实字段是 `assets_ids`(数组,本次结算的所有 token)+ `winning_asset_id`
                                // + `winning_outcome`。空 asset_id 曾导致 settle 分支永远无法匹配 bought。
                                let assets_ids = m["assets_ids"]
                                    .as_array()
                                    .map(|arr| arr.iter().filter_map(|a| a.as_str().map(String::from)).collect())
                                    .unwrap_or_default();
                                return Ok(Some(MarketEvent::MarketResolved {
                                    assets_ids,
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
    async fn recv_loop_parses_book_best_ask_size() {
        // book 事件解析:best_ask 取价格最小档,`best_ask_size` 取该档 size。
        let (mut writer, _sent) = capture_sink();
        let json = r#"{"event_type":"book","asset_id":"tok1","timestamp":1,"bids":[{"price":"0.50","size":"100"}],"asks":[{"price":"0.99","size":"40"},{"price":"1.00","size":"5"}]}"#;
        let script = vec![Ok::<WsMessage, _>(WsMessage::Text(json.into()))];
        let mut reader = futures_util::stream::iter(script);
        let mut hb = hb_interval(std::time::Duration::from_secs(60));
        hb.tick().await;
        let result = tokio::select! {
            res = recv_loop(&mut reader, &mut writer, &mut hb) => res,
            _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => panic!("timeout"),
        };
        match result {
            Ok(Some(MarketEvent::Book { asset_id, book })) => {
                assert_eq!(asset_id, "tok1");
                assert_eq!(book.best_ask, Some(0.99));
                assert!((book.best_ask_size - 40.0).abs() < 1e-9);
                assert_eq!(book.ask_levels, vec![(0.99, 40.0), (1.00, 5.0)]);
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[tokio::test]
    async fn recv_loop_book_empty_asks_no_best_ask() {
        // 空 asks → best_ask=None、best_ask_size=0.0:空盘口=无流动性,绝不回退合成 1.0。
        let (mut writer, _sent) = capture_sink();
        let json = r#"{"event_type":"book","asset_id":"tok2","timestamp":1,"bids":[{"price":"0.5","size":"10"}],"asks":[]}"#;
        let script = vec![Ok::<WsMessage, _>(WsMessage::Text(json.into()))];
        let mut reader = futures_util::stream::iter(script);
        let mut hb = hb_interval(std::time::Duration::from_secs(60));
        hb.tick().await;
        let result = tokio::select! {
            res = recv_loop(&mut reader, &mut writer, &mut hb) => res,
            _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => panic!("timeout"),
        };
        match result {
            Ok(Some(MarketEvent::Book { book, .. })) => {
                assert_eq!(book.best_ask, None);
                assert_eq!(book.best_ask_size, 0.0);
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[tokio::test]
    async fn recv_loop_parses_market_resolved_assets_ids() {
        // 实测(2026-08-04)market_resolved 用 `assets_ids` 数组(非单个 `asset_id`)。
        // 旧解析读到空 asset_id → settle 分支永远匹配不上 bought;此测试锁死新字段。
        let (mut writer, _sent) = capture_sink();
        let json = r#"{"event_type":"market_resolved","assets_ids":["tok1","tok2"],"winning_asset_id":"tok1","winning_outcome":"Up","timestamp":"123"}"#;
        let script = vec![Ok::<WsMessage, _>(WsMessage::Text(json.into()))];
        let mut reader = futures_util::stream::iter(script);
        let mut hb = hb_interval(std::time::Duration::from_secs(60));
        hb.tick().await;
        let result = tokio::select! {
            res = recv_loop(&mut reader, &mut writer, &mut hb) => res,
            _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => panic!("timeout"),
        };
        match result {
            Ok(Some(MarketEvent::MarketResolved { assets_ids, winning_asset_id })) => {
                assert_eq!(assets_ids, vec!["tok1", "tok2"]);
                assert_eq!(winning_asset_id, "tok1");
            }
            other => panic!("unexpected: {other:?}"),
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

    #[tokio::test]
    async fn recv_loop_parses_cumulative_depth() {
        // book 事件含 2 档 bids / 2 档 asks;DEPTH_LEVELS=5 -> 全档累计。
        let (mut writer, _sent) = capture_sink();
        let json = r#"{"event_type":"book","asset_id":"tok1","timestamp":1,"bids":[{"price":"0.48","size":"100"},{"price":"0.45","size":"200"}],"asks":[{"price":"0.52","size":"50"},{"price":"0.55","size":"150"}]}"#;
        let script = vec![Ok::<WsMessage, _>(WsMessage::Text(json.into()))];
        let mut reader = futures_util::stream::iter(script);
        let mut hb = hb_interval(std::time::Duration::from_secs(60));
        hb.tick().await;
        let result = tokio::select! {
            res = recv_loop(&mut reader, &mut writer, &mut hb) => res,
            _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => panic!("timeout"),
        };
        match result {
            Ok(Some(MarketEvent::Book { book, .. })) => {
                assert!((book.cum_bid_depth - 300.0).abs() < 1e-6);
                assert!((book.cum_ask_depth - 200.0).abs() < 1e-6);
            }
            other => panic!("unexpected: {other:?}"),
        }
    }
}

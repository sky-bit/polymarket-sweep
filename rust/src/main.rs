// Task 16: Rust 事件循环 (mode=paper 跑通).
//
// 真实闭环:时钟式 gamma 发现当前 5-min bucket 的 up/down 市场 →
// 订阅 CLOB market WSS(盘口)+ RTDS(Chainlink 行情,后台 pump) →
// 盘口事件到达时:记录基准价 → 入场窗判定(含结算延迟的窗口结束后一小段) →
// compute_signal → RiskState::check → PaperBroker::place_buy → 落库 →
// MarketResolved 判定输赢入账:credit 现金、写 sim_pnl + sim_positions,
// SETTLE 信号行使用与 BUY 行相同的真实 condition_id(可 join)。

mod broker;
mod config;
mod engine;
mod market_state;
mod rules;
mod signal;
mod store;
mod ws;

use anyhow::Result;
use broker::{paper::PaperBroker, Broker};
use config::Config;
use market_state::{parse_window, symbol_for, WindowState};
use rules::{GateResult, RiskState};
use signal::{compute_signal, entry_gate, SignalDecision};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use store::{Fill, Store};
use ws::market::{MarketEvent, MarketFeed};
use ws::rtds::PriceFeed;

/// 结算滞后窗口:名义窗口结束后仍可能收到盘口(结算约滞后 ~30s),此窗口内仍可买。
/// (favorite 价内判定与基准价前置常驻 signal::FAVORITE_ASK_GAP / REF_MIN_LEAD_S,
/// 由 signal::entry_gate 统一判定。)
const SETTLE_LAG_S: i64 = 60;

fn now_ts() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    // 1) 配置 + 存储:锚定 crate 目录,使二进制与启动目录无关。
    let cfg_path = concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml");
    let cfg = Config::load(cfg_path)?;
    let db_path = concat!(env!("CARGO_MANIFEST_DIR"), "/../sweep.db");
    let store = Store::open(db_path)?;
    let mut risk = RiskState::new();
    tracing::info!("loaded config mode={} price_min={} entry_window_s={}",
                   cfg.broker.mode, cfg.strategy.price_min, cfg.strategy.entry_window_s);

    // 2) 时钟式市场发现:当前 5-min bucket 的 slug 是确定的。
    let mut markets: Vec<(String, String, String, String)> = Vec::new();
    for u in &cfg.market.underlyings {
        let found = engine::discover_active_markets(u).await?;
        tracing::info!("discover {u}: {} market(s)", found.len());
        markets.extend(found);
    }
    // asset -> (condition_id, WindowState, side)
    let mut asset_to_ctx: HashMap<String, (String, WindowState, String)> = HashMap::new();
    for (slug, up, down, cond) in &markets {
        if let Some(w) = parse_window(slug) {
            let w = WindowState { max_size: cfg.strategy.max_size_per_window, ..w };
            asset_to_ctx.insert(up.clone(), (cond.clone(), w.clone(), "up".into()));
            asset_to_ctx.insert(down.clone(), (cond.clone(), w, "down".into()));
        } else {
            tracing::warn!("cannot parse window from slug: {slug}");
        }
    }
    let assets: Vec<String> = asset_to_ctx.keys().cloned().collect();
    tracing::info!("discovered {} assets across {} markets", assets.len(), markets.len());

    // 3) 订阅 CLOB market channel 盘口(connect/subscribe 加超时,避免挂死)。
    tracing::info!("connecting market WSS ...");
    let mut feed = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        MarketFeed::connect(),
    ).await.map_err(|_| anyhow::anyhow!("market WSS connect timed out"))??;
    tracing::info!("market WSS connected; subscribing {} assets ...", assets.len());
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        feed.subscribe(&assets),
    ).await.map_err(|_| anyhow::anyhow!("market WSS subscribe timed out"))??;
    tracing::info!("subscribed market WSS to {} assets", assets.len());

    // 4) 订阅 RTDS Chainlink 行情(后台 pump 写共享价格表)。
    tracing::info!("connecting RTDS ...");
    let mut price_feed = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        PriceFeed::connect(),
    ).await.map_err(|_| anyhow::anyhow!("rtds connect timed out"))??;
    let syms: Vec<String> = cfg.market.underlyings.iter().map(|u| symbol_for(u)).collect();
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        price_feed.subscribe(&syms),
    ).await.map_err(|_| anyhow::anyhow!("rtds subscribe timed out"))??;
    let prices: Arc<Mutex<HashMap<String, f64>>> = price_feed.shared();
    let price_task = tokio::spawn(async move {
        match price_feed.pump().await {
            Ok(()) => tracing::warn!("rtds pump ended (connection closed)"),
            Err(e) => tracing::warn!("rtds pump error: {e}"),
        }
    });
    tracing::info!("subscribed RTDS to [{}]", syms.join(", "));

    // 5) 主循环。
    let mut pb = PaperBroker { cash: 10_000.0 };
    let mut bought: HashMap<String, (f64, f64, i64)> = HashMap::new(); // asset -> (size, price, opened_ts)
    let mut ref_captured_at: HashMap<String, i64> = HashMap::new(); // asset -> 基准价捕获时刻
    let mut book_events: u64 = 0;
    let mut resolutions: u64 = 0;

    loop {
        let ev = match feed.recv().await? {
            Some(ev) => ev,
            None => {
                // WSS 关闭:本迭代不自动重连,记录后退出(重连留给下个迭代)。
                tracing::warn!("market WSS recv returned None (connection closed); no reconnect this iteration");
                break;
            }
        };
        let now = now_ts();

        match ev {
            MarketEvent::Book { asset_id, book } => {
                book_events += 1;
                let Some((cond, mut w, side)) = asset_to_ctx.get(&asset_id).cloned() else { continue };
                let entry_ok = (w.end_ts - now) <= cfg.strategy.entry_window_s
                    && (now - w.end_ts) <= SETTLE_LAG_S;

                // 盘口事件计数日志:放在入场判定之前,保证冒烟测试可观测到收包(即使不在入场窗)。
                if book_events <= 5 || book_events % 50 == 0 {
                    tracing::info!(
                        "[book#{book_events}] {asset_id} side={side} ask={:.3} end_ts={} now={} in_window={entry_ok}",
                        book.best_ask, w.end_ts, now,
                    );
                }
                // 每 200 个盘口事件打印一次 RTDS 行情快照,验证 Chainlink 价格确实在流入。
                if book_events % 200 == 0 {
                    let p = prices.lock().unwrap();
                    let snap: Vec<String> = p.iter().map(|(k, v)| format!("{k}={v:.1}")).collect();
                    tracing::info!("rtds prices snapshot: {}", snap.join(", "));
                }

                // 首次见该窗口 → 记录 Chainlink 基准价(在任何入场判定之前,冒烟即可观测)。
                if w.reference_price.is_none() {
                    let sym = symbol_for(&w.underlying);
                    if let Some(p) = prices.lock().unwrap().get(&sym).copied() {
                        w.reference_price = Some(p);
                        ref_captured_at.insert(asset_id.clone(), now);
                        asset_to_ctx.insert(asset_id.clone(), (cond.clone(), w.clone(), side.clone()));
                        tracing::info!("ref price {sym}={p:.2} set for {asset_id} (side={side}, end_ts={})", w.end_ts);
                    }
                }
                let (Some(ref_price), Some(cl_now)) = (
                    w.reference_price,
                    prices.lock().unwrap().get(&symbol_for(&w.underlying)).copied(),
                ) else { continue };

                // 入场窗:最后一小段结束前 + 结算滞后的结束后一小段(含"已过名义结束"的买入)。
                if !entry_ok { continue; }
                if w.bought { continue; }

                // 只买盘口 favorite(~price_min 的高价边,唯一可被此区间命中的一侧);低价边(败者,~0.01)
                // 即使 chainlink 误判也绝不买。同时要求基准价足够早捕获(见 signal::entry_gate)。
                let Some(ref_captured) = ref_captured_at.get(&asset_id).copied() else { continue };
                if !entry_gate(book.best_ask, cfg.strategy.price_min, ref_captured, w.end_ts) {
                    continue;
                }

                match compute_signal(book.best_ask, cl_now, ref_price, cfg.strategy.price_min, &side) {
                    SignalDecision::Buy { side } => {
                        match risk.check(&cfg.strategy, now, cfg.strategy.max_size_per_window) {
                            GateResult::Allow => {
                                let f = match pb.place_buy(&asset_id, cfg.strategy.max_size_per_window, book.best_ask) {
                                    Ok(f) => f,
                                    Err(e) => { tracing::warn!("place_buy failed: {e}"); continue; }
                                };
                                if let Err(e) = store.record_signal(now, &cond, &asset_id, &side, book.best_ask, cl_now, ref_price, "BUY", "dual-confirm") {
                                    tracing::warn!("record_signal failed: {e}");
                                }
                                if let Err(e) = store.insert_fill(&Fill {
                                    ts: f.ts, condition_id: cond.clone(), asset: asset_id.clone(),
                                    side: "BUY".into(), size: f.size, price: f.price,
                                    outcome: side.clone(), window_end_ts: w.end_ts,
                                }) {
                                    tracing::warn!("insert_fill failed: {e}");
                                }
                                bought.insert(asset_id.clone(), (f.size, f.price, f.ts));
                                w.bought = true;
                                w.buy_side = Some(side.clone());
                                asset_to_ctx.insert(asset_id.clone(), (cond.clone(), w.clone(), side.clone()));
                                tracing::info!(
                                    "sim BUY {asset_id} size={:.0} @ {:.3} side={side} (ref={ref_price:.1}, cl={cl_now:.1}) cash={:.2}",
                                    f.size, f.price, pb.cash(),
                                );
                            }
                            GateResult::Reject { reason } => tracing::warn!("reject {cond}: {reason}"),
                        }
                    }
                    SignalDecision::Skip { reason } => tracing::debug!("skip {cond}: {reason}"),
                }
            }
            MarketEvent::MarketResolved { asset_id, winning_asset_id } => {
                resolutions += 1;
                tracing::info!("resolved {asset_id} -> winning {winning_asset_id}");
                if let Some((size, price, opened_ts)) = bought.remove(&asset_id) {
                    // 我们持有该 asset 的 shares:赢 = 每 share 返 $1;输 = 全损。
                    let pnl = if winning_asset_id == asset_id {
                        size * (1.0 - price)
                    } else {
                        -size * price
                    };
                    risk.record_result(now, pnl, &cfg.strategy);
                    // 入账现金 + 写 sim_pnl(equity 曲线,看板读它)。
                    pb.cash += pnl;
                    let equity = pb.cash;
                    if let Err(e) = store.record_pnl(now, pnl, equity) {
                        tracing::warn!("record_pnl failed: {e}");
                    }
                    // SETTLE 行与 BUY 行共用真实 condition_id(从 ctx 查,可 join);
                    // 找不到 ctx 时现金仍入账,仅跳过 db 侧写(理论上不发生)。
                    match asset_to_ctx.get(&asset_id) {
                        Some((cond, _, side)) => {
                            let status = if pnl >= 0.0 { "WON" } else { "LOST" };
                            if let Err(e) = store.record_signal(now, cond, &asset_id, "SETTLE", price, 0.0, 0.0,
                                                                status, &format!("pnl={pnl:.2}")) {
                                tracing::warn!("record_signal(SETTLE) failed: {e}");
                            }
                            if let Err(e) = store.upsert_position(cond, &asset_id, side, size, price,
                                                                  status, opened_ts, now) {
                                tracing::warn!("upsert_position failed: {e}");
                            }
                            tracing::info!("settle {cond} status={status} pnl={pnl:.2} cash={equity:.2}");
                        }
                        None => tracing::warn!(
                            "settle {asset_id}: no ctx; cash credited={equity:.2}, position not written"
                        ),
                    }
                }
            }
        }
    }

    tracing::info!(
        "loop ended: {book_events} book events, {resolutions} resolutions; rtds task running={}",
        !price_task.is_finished(),
    );
    Ok(())
}

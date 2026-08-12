// 4h 双策略引擎 —— 完全独立于 5m comeback 系统。
//
// 两个策略,共用 4h "BTC/ETH/SOL/XRP Up or Down" 市场(slug {underlying}-updown-4h-{ts}):
//   1. 趋势(T4*):抽象自外部账户 0xb55fa... 玩法。开局试探 Up/Down 各买小额 →
//      favorite 价格突破档位(0.6/0.7/0.8/0.9)逐级加仓(价格越高买越多)→
//      每档伴随反方向 @<=0.20 小仓彩票对冲(档位金额 * hedge_ratio)。
//   2. 跟单(F4*):轮询外部账户 activity,检测 4h 市场 BUY 后按比例(scale)复制。
//
// 与 5m 的隔离:独立 tokio task、独立 MarketFeed 连接、独立幂等集(fourh_trig)、
// 独立 Store 连接(WAL 允许多连接同写 sweep.db)。marker 前缀 T4/F4 不与现有
// CM*/CMD*/DSD*/CD* 冲突。结算复用现有 sim_fills/signals/sim_pnl/sim_positions 表。

use anyhow::Result;
use serde_json::Value;
use std::collections::{HashMap, HashSet};

use crate::binance::{fetch_klines, interval_secs, symbol_for, Indicators};
use crate::broker::AnyBroker;
use crate::config::{Config, Fourh};
use crate::direction::{assess as assess_direction, Direction, DirectionInput};
use crate::engine::{bucket_start_dur, discover_bucket_dur, FOUR_HOUR_SECS};
use crate::indicator::{indicator_decide, IndicatorCfg, IndicatorDecision, IndicatorState};
use crate::market_state::parse_window;
use crate::store::{
    Fill, Store, StrategyShadowDecision, StrategyShadowObservation,
};
use crate::ws::market::{MarketEvent, MarketFeed};

/// 趋势 marker:underlying 首字母。btc->T4B, eth->T4E, sol->T4S, xrp->T4X。
fn trend_marker(underlying: &str) -> &'static str {
    match underlying {
        "btc" => "T4B", "eth" => "T4E", "sol" => "T4S", "xrp" => "T4X",
        _ => "T4B",
    }
}

/// 跟单 marker:F4 + 首字母。btc->F4B, eth->F4E, sol->F4S, xrp->F4X。
fn follow_marker(underlying: &str) -> &'static str {
    match underlying {
        "btc" => "F4B", "eth" => "F4E", "sol" => "F4S", "xrp" => "F4X",
        _ => "F4B",
    }
}

/// 写入 4h 规则候选的决策时快照。`eligible` 只描述旧规则是否触发，绝不授权下单。
#[allow(clippy::too_many_arguments)]
fn record_fourh_shadow(
    store: &Store,
    strategy: &str,
    window_end_ts: i64,
    underlying: &str,
    condition_id: &str,
    up_ask: Option<f64>,
    down_ask: Option<f64>,
    reference_price: Option<f64>,
    observed_price: Option<f64>,
    data_quality: &str,
    features_json: String,
    candidate: &str,
    candidate_side: Option<String>,
    intended_price: Option<f64>,
    intended_usdc: Option<f64>,
    eligible: bool,
    reason: String,
    now: i64,
) {
    let observation = StrategyShadowObservation {
        strategy: strategy.to_string(), window_end_ts, underlying: underlying.to_string(),
        condition_id: condition_id.to_string(), observed_ts: now, up_ask, down_ask,
        reference_price, observed_price, data_quality: data_quality.to_string(), features_json,
    };
    match store.insert_strategy_shadow_observation(&observation) {
        Ok(observation_id) => {
            let decision = StrategyShadowDecision {
                observation_id, strategy: strategy.to_string(), window_end_ts,
                underlying: underlying.to_string(), candidate: candidate.to_string(), candidate_side,
                intended_price, intended_usdc, eligible, reason, decided_ts: now,
            };
            if let Err(e) = store.insert_strategy_shadow_decision(&decision) {
                tracing::warn!("fourh shadow decision write failed {strategy}/{underlying}: {e}");
            }
        }
        Err(e) => tracing::warn!("fourh shadow observation write failed {strategy}/{underlying}: {e}"),
    }
}

/// 4h v2 的价格域与源对齐资格。旧指标/趋势触发只能作为特征；此函数才描述未来 paper 资格。
fn fourh_v2_eligibility(fh: &Fourh, intended_price: Option<f64>, observed_price: Option<f64>,
                        reference_price: Option<f64>) -> (bool, &'static str, Option<f64>, Option<f64>, &'static str) {
    let Some(price) = intended_price.filter(|p| p.is_finite() && *p > 0.0) else {
        return (false, "unavailable", None, None, "missing_candidate_price");
    };
    let bucket = if price < fh.price_floor { "below_core" }
        else if price < fh.price_cap { "core" } else { "above_core" };
    let deviation_bps = match (observed_price, reference_price) {
        (Some(observed), Some(reference)) if observed > 0.0 && reference > 0.0 =>
            Some(((observed / reference) - 1.0).abs() * 10_000.0),
        _ => None,
    };
    if bucket != "core" { return (false, bucket, None, deviation_bps, "outside_price_bucket"); }
    let Some(deviation_bps) = deviation_bps else {
        return (false, bucket, None, None, "missing_source_alignment");
    };
    if deviation_bps > fh.source_deviation_max_bps {
        return (false, bucket, None, Some(deviation_bps), "source_deviation_exceeds_limit");
    }
    let notional = fh.target_notional_usdc.min(fh.max_order_notional_usdc);
    (true, bucket, Some(notional), Some(deviation_bps), "v2_price_and_source_eligible")
}

/// marker 前缀 -> underlying(恢复幂等用)。F4B->btc, F4E->eth, F4S->sol, F4X->xrp。
fn marker_underlying(marker: &str) -> &'static str {
    match marker {
        "F4B" | "T4B" => "btc", "F4E" | "T4E" => "eth",
        "F4S" | "T4S" => "sol", "F4X" | "T4X" => "xrp",
        _ => "",
    }
}

/// 一个 4h 窗口的趋势状态机。
#[derive(Debug, Clone)]
pub struct TrendState {
    pub underlying: String,
    pub window_end_ts: i64,
    /// 已执行的档位(0 = 已试探,1..=N = 已加仓第 N 档)。favorite 方向重置。
    pub done_tiers: HashSet<String>,
    /// favorite 方向("up"/"down")。随 book 更新。
    pub fav_side: Option<String>,
    /// 已试探过(Up/Down 各一笔)。
    pub probed: bool,
}

impl TrendState {
    pub fn new(underlying: &str, window_end_ts: i64) -> Self {
        Self {
            underlying: underlying.to_string(),
            window_end_ts,
            done_tiers: HashSet::new(),
            fav_side: None,
            probed: false,
        }
    }
}

/// 趋势决策纯函数:给定当前 book(favorite 侧 best_ask、反向 best_ask)与该窗口已执行档位,
/// 返回需要执行的 (方向, 档位索引, 金额)。None = 不操作。
///
/// 规则(与外部账户 4h 玩法对齐):
///   - 未试探(fav_side 未定或 best_ask 均 < 0.55):返回 Probe(方向=当前 favorite,金额=probe)。
///   - favorite 价格突破 tiers[i] 且该档未执行:加仓该档(tier_usdc[i])。
///   - 反方向 best_ask <= 0.20 且该档未执行:彩票对冲(tier_usdc[i] * hedge_ratio)。
#[derive(Debug, Clone, PartialEq)]
pub enum TrendAction {
    None,
    Probe { side: String, usdc: f64 },
    Tier { side: String, tier_idx: usize, usdc: f64 },
}

pub fn trend_decide(
    cfg: &Fourh,
    up_ask: f64,
    down_ask: f64,
    st: &TrendState,
) -> TrendAction {
    // 试探:价格接近 0.5(市场未定型)时 Up/Down 各买一点。取当前 favorite 方向试探。
    let fav = if up_ask >= down_ask { "up" } else { "down" };
    let fav_ask = if fav == "up" { up_ask } else { down_ask };
    let opp_ask = if fav == "up" { down_ask } else { up_ask };
    if !st.probed && fav_ask < 0.55 {
        return TrendAction::Probe { side: fav.to_string(), usdc: cfg.trend_probe_usdc };
    }
    // 逐级加仓 favorite(价格越高买越多)。
    for (i, tier) in cfg.trend_tiers.iter().enumerate() {
        if fav_ask >= *tier {
            let key = format!("tier{}", i);
            if !st.done_tiers.contains(&key) {
                let usdc = cfg.trend_tier_usdc.get(i).copied().unwrap_or(2.0);
                return TrendAction::Tier { side: fav.to_string(), tier_idx: i, usdc };
            }
        }
    }
    // 反向彩票:opposite best_ask <= 0.20 时小仓扫(与已执行的最高档配对)。
    if opp_ask <= 0.20 {
        let highest = cfg.trend_tiers.len();
        for (i, _tier) in cfg.trend_tiers.iter().enumerate().rev() {
            let key = format!("tier{}", i);
            if st.done_tiers.contains(&key) {
                let usdc = cfg.trend_tier_usdc.get(i).copied().unwrap_or(2.0) * cfg.trend_hedge_ratio;
                let hkey = format!("hedge{}", i);
                if !st.done_tiers.contains(&hkey) {
                    return TrendAction::Tier { side: if fav == "up" { "down" } else { "up" }.to_string(), tier_idx: i, usdc };
                }
                let _ = highest;
                break;
            }
        }
    }
    TrendAction::None
}

/// 解析外部账户 activity 中的 4h BUY 记录(跟单数据源)。
/// 返回 (underlying, condition_id, asset, outcome, price, usdc_size, txhash)。
pub struct FollowTrade {
    pub underlying: String,
    pub condition_id: String,
    pub asset: String,
    pub outcome: String,
    pub price: f64,
    pub usdc_size: f64,
    pub txhash: String,
    /// 窗口结束时间(从 slug 解析,`-4h-{start}` -> start + 240*60)。
    pub end_ts: i64,
}

/// 从 data-api activity JSON 数组提取 4h 市场 BUY。过滤:type=TRADE, side=BUY,
/// slug 含 "updown-4h-"。返回可跟单的交易列表(与 4h 窗口对齐)。
pub fn parse_follow_trades(json: &Value) -> Vec<FollowTrade> {
    let mut out = Vec::new();
    let arr = match json.as_array() { Some(a) => a, None => return out };
    for item in arr {
        let slug = item["slug"].as_str().unwrap_or("");
        if item["type"].as_str() != Some("TRADE") || item["side"].as_str() != Some("BUY") {
            continue;
        }
        if !slug.contains("updown-4h-") {
            continue;
        }
        // underlying = slug 第一个 '-' 前("btc-updown-4h-..." -> "btc")
        let underlying = slug.split('-').next().unwrap_or("").to_string();
        let condition_id = item["conditionId"].as_str().unwrap_or("").to_string();
        let asset = item["asset"].as_str().unwrap_or("").to_string();
        let outcome = item["outcome"].as_str().unwrap_or("").to_string();
        let price = item["price"].as_f64().unwrap_or(0.0);
        let usdc_size = item["usdcSize"].as_f64().unwrap_or(0.0);
        let txhash = item["transactionHash"].as_str().unwrap_or("").to_string();
        // 窗口结束时间:slug 是 `{underlying}-updown-4h-{start}`,end = start + 240*60。
        let end_ts = parse_window(slug).map(|w| w.end_ts).unwrap_or(0);
        if condition_id.is_empty() || asset.is_empty() || usdc_size <= 0.0 {
            continue;
        }
        out.push(FollowTrade { underlying, condition_id, asset, outcome, price, usdc_size, txhash, end_ts });
    }
    out
}

/// 4h 引擎主循环。独立 tokio task,与 5m 主循环完全隔离。
#[allow(clippy::too_many_arguments)]
pub async fn four_h_loop(
    mut store: Store,
    cfg: Config,
    mut pb: AnyBroker,
) -> Result<()> {
    let fh = cfg.fourh.clone();
    if !fh.enabled {
        tracing::info!("fourh: disabled, loop exiting");
        return Ok(());
    }
    // 4h 窗口资产:asset -> (condition_id, underlying, window_end_ts, side)
    let mut ctx: HashMap<String, (String, String, i64, String)> = HashMap::new();
    // 最新两侧 best_ask:(underlying, side) -> price(趋势决策用)
    let mut best: HashMap<(String, String), f64> = HashMap::new();
    // 最新两侧盘口深度:(underlying, side) -> best_ask_size(indicator 下单用,<=0 不成交)。
    let mut best_size: HashMap<(String, String), f64> = HashMap::new();
    // 每窗口趋势状态:underlying -> TrendState
    let mut trend: HashMap<String, TrendState> = HashMap::new();
    // indicator 模式:每 underlying 最新指标快照 + 每窗口决策状态。
    let mut indicators: HashMap<String, Indicators> = HashMap::new();
    // (underlying, end_ts) -> (开窗方向锚点价格, 捕获时间)。只在每个 4h 窗口首次
    // 有可用 K 线观测时写入，避免 EMA/RSI 重算时隐式重置方向基线。
    let mut direction_refs: HashMap<(String, i64), (f64, i64)> = HashMap::new();
    let mut ind_state: HashMap<String, IndicatorState> = HashMap::new();
    // 幂等:已下单的 (window_end_ts, underlying, marker) —— 防同窗口重复买。
    let mut trig: HashSet<(i64, String, String)> = HashSet::new();
    // 跟单已见 txhash(重启后从 sim_fills 恢复,见下)。
    let mut seen_tx: HashSet<String> = HashSet::new();
    // 已持仓资产:asset -> Vec<(size, price, opened_ts, marker)>(多笔加仓,勿覆盖!)
    let mut bought: HashMap<String, Vec<(f64, f64, i64, String)>> = HashMap::new();

    // 恢复:读 4h OPEN 持仓(重启后结算不丢)。
    for p in store.load_open_positions()? {
        if p.side.starts_with("T4") || p.side.starts_with("F4") {
            // 从 sim_fills 读回真实 minutes 与窗口(避免硬编码 5m 问题)。
            let minutes = store
                .conn
                .query_row(
                    "SELECT minutes FROM sim_fills WHERE condition_id=?1 AND side=?2 LIMIT 1",
                    [&p.condition_id, &p.side],
                    |r| r.get::<_, i64>(0),
                )
                .ok()
                .unwrap_or(240);
            let end_ts = p.window_end_ts;
            ctx.insert(p.asset.clone(), (p.condition_id.clone(), p.side.clone(), end_ts, "?".into()));
            bought.entry(p.asset.clone()).or_insert_with(Vec::new)
                .push((p.size, p.avg_price, p.opened_ts, p.side.clone()));
            // 恢复幂等:已跟单窗口 (end_ts, underlying, marker) 防重启后重复下单。
            // 只对 F4(跟单)恢复——T4 用 done_tiers 幂等,不依赖 trig。
            // (seen_tx 无法持久化——sim_fills 无 txhash 列;同窗口幂等已够,外部账户
            //  同窗口多次加仓只跟第一次,重启后同一窗口的后续加仓会被 trig 拦下。)
            if p.side.starts_with("F4") {
                let und = marker_underlying(&p.side).to_string();
                if !und.is_empty() {
                    trig.insert((end_ts, und, p.side.clone()));
                }
            }
            if p.side.starts_with("T4") && fh.mode == "indicator" {
                // 重建 indicator 状态:防重启后 ind_state 空 → 已持仓窗口再次 Open(超 4U)。
                let und = marker_underlying(&p.side).to_string();
                let outcome = store
                    .conn
                    .query_row(
                        "SELECT outcome FROM sim_fills WHERE condition_id=?1 AND side=?2 LIMIT 1",
                        [&p.condition_id, &p.side],
                        |r| r.get::<_, String>(0),
                    )
                    .ok()
                    .unwrap_or_else(|| "up".into());
                if !und.is_empty() {
                    let st = ind_state.entry(und).or_insert_with(IndicatorState::new);
                    st.side = Some(outcome);
                    st.invested_usdc += p.size * p.avg_price;
                    st.entry_price = Some(p.avg_price);
                    st.entry_ts = Some(p.opened_ts);
                }
            }
            tracing::info!("fourh recover: OPEN {} {} {}sh@{} end={}", p.side, p.asset, p.size, p.avg_price, end_ts);
            let _ = minutes;
        }
    }

    // 发现当前 4h bucket 的资产。
    let now = now_ts();
    let bucket = bucket_start_dur(now, FOUR_HOUR_SECS);
    let mut assets: Vec<String> = Vec::new();
    for u in &fh.underlyings {
        let found = discover_bucket_dur(u, "4h", bucket).await?;
        for (slug, up, down, cond) in found {
            let w = parse_window(&slug).unwrap_or_else(|| {
                crate::market_state::WindowState {
                    underlying: u.clone(), minutes: 240, start_ts: bucket, end_ts: bucket + 14400,
                    reference_price: None, bought: false, buy_side: None, max_size: 0.0,
                    miss_reason: None, peak_ask: 0.0, fav_side: None,
                }
            });
            ctx.insert(up.clone(), (cond.clone(), u.clone(), w.end_ts, "up".into()));
            ctx.insert(down.clone(), (cond.clone(), u.clone(), w.end_ts, "down".into()));
            assets.push(up);
            assets.push(down);
            trend.entry(u.clone()).or_insert_with(|| TrendState::new(u, w.end_ts));
            tracing::info!("fourh discover {u} 4h end={} assets=2", w.end_ts);
        }
    }
    if assets.is_empty() {
        tracing::warn!("fourh: no 4h markets found for bucket {bucket}; exiting");
        return Ok(());
    }

    let mut feed = connect_feed(&assets).await?;
    // 跟单轮询间隔。
    let poll_s = fh.follow_poll_s.max(10);
    let mut poll = tokio::time::interval(std::time::Duration::from_secs(poll_s));
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    poll.tick().await;
    // 4h 窗口滚动检测(每 60s 检查 bucket 是否变化)。
    let mut roll_tick = tokio::time::interval(std::time::Duration::from_secs(60));
    roll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    roll_tick.tick().await;
    let mut current_bucket = bucket;
    // indicator 模式:K 线轮询(每 kline_poll_s 拉 4 品种)+ 指标重评(每 review_interval_s)。
    let kline_poll = fh.kline_poll_s.max(10);
    let mut kline_tick = tokio::time::interval(std::time::Duration::from_secs(kline_poll));
    kline_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let review_s = fh.review_interval_s.max(60);
    let mut review_tick = tokio::time::interval(std::time::Duration::from_secs(review_s));
    review_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    tracing::info!("fourh: running bucket {bucket} ({} assets), trend={} follow_wallet={} scale={}",
                   assets.len(), fh.trend_tiers.len(), fh.follow_wallet, fh.scale);

    // 4h 孤儿结算:启动扫一次过期未结算成交(重启错过 MarketResolved 的窗口),之后周期兜底。
    if let Err(e) = settle_fourh_orphans(&mut store, &mut pb, now_ts()).await {
        tracing::warn!("fourh orphan settle startup failed: {e}");
    }
    // 孤儿结算周期 tick(每 5min):补运行中断连/错过 resolved 的窗口。
    let mut orphan_tick = tokio::time::interval(std::time::Duration::from_secs(300));
    orphan_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            ev = feed.recv() => {
                match ev {
                    Ok(Some(MarketEvent::Book { asset_id, book })) => {
                        let Some((cond, underlying, end_ts, side)) = ctx.get(&asset_id).cloned() else { continue };
                        let Some(ask) = book.best_ask else { continue };
                        let ask_size = book.best_ask_size;
                        // 更新该侧最新价 + 盘口深度(indicator 下单需深度,<=0 不成交)。
                        best.insert((underlying.clone(), side.clone()), ask);
                        best_size.insert((underlying.clone(), side.clone()), ask_size);
                        // 两侧价齐 + 旧趋势模式 -> 趋势决策(试探/加仓/对冲)。
                        // indicator 模式:Book 只更新 best/best_size,决策在 review_tick 周期重评。
                        if fh.mode == "trend" {
                            if let (Some(up_ask), Some(down_ask)) =
                                (best.get(&(underlying.clone(), "up".into())).copied(),
                                 best.get(&(underlying.clone(), "down".into())).copied())
                            {
                                if let Some(ts) = trend.get_mut(&underlying) {
                                    let fav = if up_ask >= down_ask { "up" } else { "down" };
                                    // favorite 方向切换检测:方向翻了则重置档位状态,按新方向重新跟踪。
                                    // (历史 T4X 逆势即源于:开盘押 Down 后方向翻 Up,旧 done_tiers 锁死。)
                                    if let Some(old_fav) = &ts.fav_side {
                                        if old_fav != fav {
                                            tracing::info!("fourh trend {underlying} favorite {old_fav}->{fav}, resetting tiers");
                                            ts.done_tiers.clear();
                                            ts.probed = false;
                                        }
                                    }
                                    ts.fav_side = Some(fav.to_string());
                                    let act = trend_decide(&fh, up_ask, down_ask, ts);
                                    let (candidate_side, intended_usdc, eligible, reason) = match &act {
                                        TrendAction::None => (None, None, false, "trend_conditions_not_met".to_string()),
                                        TrendAction::Probe { side, usdc } => {
                                            (Some(side.clone()), Some(*usdc), true, "trend_probe_candidate".to_string())
                                        }
                                        TrendAction::Tier { side, tier_idx, usdc } => {
                                            (Some(side.clone()), Some(*usdc), true, format!("trend_tier_{tier_idx}_candidate"))
                                        }
                                    };
                                    let intended_price = candidate_side.as_deref().map(|s| if s == "up" { up_ask } else { down_ask });
                                    record_fourh_shadow(
                                        &store, "fourh_trend", end_ts, &underlying, &cond,
                                        Some(up_ask), Some(down_ask), None, None, "legacy_trend_no_oracle",
                                        serde_json::json!({
                                            "favorite_side": fav,
                                            "ask_size": ask_size,
                                            "trend_done_tiers": ts.done_tiers,
                                            "probed": ts.probed,
                                        }).to_string(),
                                        "trend", candidate_side, intended_price, intended_usdc, eligible, reason, now_ts(),
                                    );
                                    // 旧趋势 Book 事件尚未携带可比的 Binance/窗口参考价对，
                                    // 在 source-alignment 记录完成前必须保持影子，不得因关闭全局
                                    // shadow_only 而绕过 v2 资格门控。
                                    let trend_v2_source_aligned = false;
                                    if fh.shadow_only || !trend_v2_source_aligned {
                                        continue;
                                    }
                                    match act {
                                        TrendAction::None => {}
                                        TrendAction::Probe { side: ps, usdc } => {
                                            if !ts.probed {
                                                place_trend(&mut store, &mut pb, &ctx, &mut bought, &mut trig,
                                                            &underlying, end_ts, &ps, usdc, if ps == "up" { up_ask } else { down_ask }, ask_size).await?;
                                                ts.probed = true;
                                            }
                                        }
                                        TrendAction::Tier { side: ts2, tier_idx, usdc } => {
                                            // 主仓:加 favorite 方向;对冲:加反方向。done_tiers 区分。
                                            let key = if ts2 == fav { format!("tier{}", tier_idx) } else { format!("hedge{}", tier_idx) };
                                            if !ts.done_tiers.contains(&key) {
                                                place_trend(&mut store, &mut pb, &ctx, &mut bought, &mut trig,
                                                            &underlying, end_ts, &ts2, usdc, if ts2 == "up" { up_ask } else { down_ask }, ask_size).await?;
                                                ts.done_tiers.insert(key);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        let _ = (cond, end_ts);
                    }
                    Ok(Some(MarketEvent::MarketResolved { assets_ids, winning_asset_id })) => {
                        let winner_side = ctx.get(&winning_asset_id)
                            .map(|(_, _, _, side)| side.as_str())
                            .unwrap_or("");
                        let mut shadow_labeled: HashSet<(String, i64)> = HashSet::new();
                        for asset_id in &assets_ids {
                            if let Some((_, underlying, end_ts, _)) = ctx.get(asset_id) {
                                let key = (underlying.clone(), *end_ts);
                                if !winner_side.is_empty() && shadow_labeled.insert(key) {
                                    if let Err(e) = store.label_strategy_shadow_window(
                                        "fourh_", underlying, *end_ts, winner_side, now_ts(),
                                    ) {
                                        tracing::warn!(
                                            "fourh shadow label failed {underlying} end={end_ts}: {e}",
                                        );
                                    }
                                }
                            }
                        }
                        for asset_id in &assets_ids {
                            if let Some(positions) = bought.remove(asset_id) {
                                let cond = ctx.get(asset_id).map(|(c, _, _, _)| c.clone()).unwrap_or_default();
                                let underlying = ctx.get(asset_id).map(|(_, u, _, _)| u.clone()).unwrap_or_default();
                                for (size, price, opened_ts, marker) in positions {
                                    let won = winning_asset_id == *asset_id;
                                    let pnl = if won { size * (1.0 - price) } else { -size * price };
                                    let equity_after = settle_cash(pb.cash() + size * price, size, price, won);
                                    let status = if pnl >= 0.0 { "WON" } else { "LOST" };
                                    let write = store.transaction(|conn| {
                                        Store::record_pnl_conn(conn, now_ts(), pnl, equity_after, &marker)?;
                                        Store::record_signal_conn(conn, now_ts(), &cond, asset_id, &marker,
                                                                  price, 0.0, 0.0, status,
                                                                  &format!("pnl={pnl:.2}"), &underlying, 240)?;
                                        Store::upsert_position_conn(conn, &cond, asset_id, &marker, size, price,
                                                                    status, opened_ts, now_ts())?;
                                        Ok(())
                                    });
                                    if write.is_ok() {
                                        pb.set_cash(equity_after);
                                        tracing::info!("fourh settle {} [{}] status={} pnl={:.2} cash={:.2}", cond, marker, status, pnl, equity_after);
                                    } else {
                                        tracing::warn!("fourh settle write failed for {}: {:?}", asset_id, write.err());
                                    }
                                }
                            }
                        }
                    }
                    Ok(None) => {
                        tracing::warn!("fourh: feed ended, reconnecting...");
                        feed = reconnect_feed(&assets).await;
                    }
                    Err(e) => {
                        tracing::warn!("fourh: feed error {e}, reconnecting...");
                        feed = reconnect_feed(&assets).await;
                    }
                }
            }
            _ = poll.tick() => {
                if let Err(e) = handle_follow(&mut store, &mut pb, &fh, &mut seen_tx, &mut trig, &ctx, &mut bought).await {
                    tracing::warn!("fourh follow err: {e}");
                }
            }
            _ = orphan_tick.tick() => {
                if let Err(e) = settle_fourh_orphans(&mut store, &mut pb, now_ts()).await {
                    tracing::warn!("fourh orphan settle periodic failed: {e}");
                }
            }
            _ = roll_tick.tick() => {
                let new_bucket = bucket_start_dur(now_ts(), FOUR_HOUR_SECS);
                if new_bucket != current_bucket {
                    match roll_fourh(&fh, &mut feed, &mut ctx, &mut best, &mut trend, &mut ind_state,
                                     &mut trig, &mut assets, new_bucket).await {
                        Ok(()) => {
                            current_bucket = new_bucket;
                            tracing::info!("fourh: rolled to bucket {new_bucket}");
                        }
                        Err(e) => tracing::warn!("fourh roll to {new_bucket} failed, will retry: {e}"),
                    }
                }
            }
            _ = kline_tick.tick() => {
                if fh.mode == "indicator" {
                    let secs = interval_secs(&fh.kline_interval);
                    let now = now_ts();
                    for u in &fh.underlyings {
                        match fetch_klines(symbol_for(u), &fh.kline_interval, fh.kline_limit).await {
                            Ok(klines) => {
                                // 活动 bar 的 close 是拉取时刻的最新可交易方向观测；
                                // 已收盘 bars 仍单独用于 EMA/RSI/ATR/量比，避免未来数据泄漏。
                                let observed_price = klines.last().map(|k| k.close).unwrap_or(0.0);
                                let closed: Vec<_> = klines.into_iter()
                                    .filter(|k| k.open_time + secs <= now)
                                    .collect();
                                let ind = Indicators::compute(&closed, observed_price, now,
                                                              fh.ema_fast, fh.ema_slow, fh.rsi_period,
                                                              fh.atr_period, fh.vol_lookback);
                                if ind.ready() {
                                    tracing::info!("fourh kline {u}: ema={:.4}/{:.4} rsi={:.1} atr%={:.2} volr={:.2}",
                                        ind.ema_fast.unwrap(), ind.ema_slow.unwrap(),
                                        ind.rsi.unwrap(), ind.atr_pct.unwrap(), ind.vol_ratio.unwrap());
                                }
                                indicators.insert(u.clone(), ind);
                            }
                            Err(e) => tracing::warn!("fourh kline {u} fetch err: {e}"),
                        }
                    }
                }
            }
            _ = review_tick.tick() => {
                if fh.mode == "indicator" {
                    if let Err(e) = review_indicators(&mut store, &mut pb, &fh, &ctx, &mut bought,
                                                      &mut trig, &best, &best_size, &indicators,
                                                      &mut direction_refs, &mut ind_state).await {
                        tracing::warn!("fourh indicator review err: {e}");
                    }
                }
            }
        }
    }
}

/// 4h 窗口滚动:发现新 bucket 资产、订阅新资产、清空 per-window 状态。
/// **保留 `bought`**(旧窗口未结算仓位继续等 MarketResolved),不退订旧资产
/// (4h 市场窗口结束即结算,结算事件在滚动期间可能到达;旧资产留着订阅直到静默)。
async fn roll_fourh(
    fh: &Fourh,
    feed: &mut MarketFeed,
    ctx: &mut HashMap<String, (String, String, i64, String)>,
    best: &mut HashMap<(String, String), f64>,
    trend: &mut HashMap<String, TrendState>,
    ind_state: &mut HashMap<String, IndicatorState>,
    trig: &mut HashSet<(i64, String, String)>,
    assets: &mut Vec<String>,
    new_bucket: i64,
) -> Result<()> {
    // 发现新窗口资产。
    let mut new_assets: Vec<String> = Vec::new();
    let mut new_ctx: HashMap<String, (String, String, i64, String)> = HashMap::new();
    for u in &fh.underlyings {
        let found = discover_bucket_dur(u, "4h", new_bucket).await?;
        for (slug, up, down, cond) in found {
            let w = parse_window(&slug).unwrap_or_else(|| {
                crate::market_state::WindowState {
                    underlying: u.clone(), minutes: 240, start_ts: new_bucket, end_ts: new_bucket + 14400,
                    reference_price: None, bought: false, buy_side: None, max_size: 0.0,
                    miss_reason: None, peak_ask: 0.0, fav_side: None,
                }
            });
            new_ctx.insert(up.clone(), (cond.clone(), u.clone(), w.end_ts, "up".into()));
            new_ctx.insert(down.clone(), (cond.clone(), u.clone(), w.end_ts, "down".into()));
            new_assets.push(up);
            new_assets.push(down);
            // 新窗口覆盖旧 trend / indicator 状态(重置 per-window 状态)。
            trend.insert(u.clone(), TrendState::new(u, w.end_ts));
            ind_state.insert(u.clone(), IndicatorState::new());
            tracing::info!("fourh roll discover {u} 4h end={}", w.end_ts);
        }
    }
    if new_ctx.is_empty() {
        tracing::warn!("fourh roll {new_bucket}: no markets yet; keeping old window");
        return Ok(());
    }
    // 订阅新资产(保留旧资产订阅,不退订,等结算静默)。
    if !new_assets.is_empty() {
        feed.add_subscription(&new_assets).await?;
        tracing::info!("fourh roll: subscribed {} new assets", new_assets.len());
    }
    *ctx = new_ctx;
    *assets = new_assets;
    // 清空 per-window 状态(新窗口全新开始;bought 保留未结算旧仓)。
    // 注意 trend 在下方循环里已为各 underlying 重建(entry().or_insert),此处不清 trend,
    // 只清 best/trig。
    best.clear();
    trig.clear();
    Ok(())
}

/// Book 事件 -> 趋势策略决策 + 下单。
/// 趋势下单:买入指定 underlying 的 4h 市场 side(up/down)方向,金额 usdc。
/// marker = T4 + 首字母。幂等:同窗口同 marker 只买一次(fourh_trig)。
async fn place_trend(
    store: &mut Store,
    pb: &mut AnyBroker,
    ctx: &HashMap<String, (String, String, i64, String)>,
    bought: &mut HashMap<String, Vec<(f64, f64, i64, String)>>,
    _trig: &mut HashSet<(i64, String, String)>,
    underlying: &str,
    end_ts: i64,
    side: &str,
    usdc: f64,
    price: f64,
    available_size: f64,
) -> Result<()> {
    let marker = trend_marker(underlying).to_string();
    // 找该 underlying+side 的 asset token 与 condition。
    let mut target: Option<(String, String)> = None;
    for (asset, (cond, und, e, sd)) in ctx.iter() {
        if und == underlying && *e == end_ts && sd == side {
            target = Some((asset.clone(), cond.clone()));
            break;
        }
    }
    let Some((asset, cond)) = target else {
        tracing::debug!("fourh trend: no ctx for {underlying}/{side} end={end_ts}");
        return Ok(());
    };
    match pb.place_buy_stake(&asset, &cond, usdc, price, available_size).await {
        Ok(f) => {
            let fill = Fill {
                ts: now_ts(), condition_id: cond.clone(), asset: asset.clone(),
                side: marker.clone(), size: f.size, price: f.price,
                outcome: side.to_string(), window_end_ts: end_ts,
                underlying: underlying.to_string(), minutes: 240,
            };
            let write = store.transaction(|conn| {
                Store::insert_fill_conn(conn, &fill)?;
                Store::upsert_position_conn(conn, &cond, &asset, &marker,
                                            f.size, f.price, "OPEN", fill.ts, 0)?;
                Ok(())
            });
            if write.is_ok() {
                bought.entry(asset.clone()).or_insert_with(Vec::new)
                    .push((f.size, f.price, fill.ts, marker.clone()));
                tracing::info!("fourh trend {} BUY {side} {:.2}sh@{} ${:.2} end={}",
                               marker, f.size, f.price, f.size * f.price, end_ts);
            } else {
                tracing::warn!("fourh trend write failed: {:?}", write.err());
            }
        }
        Err(e) => tracing::warn!("fourh trend buy failed {underlying}/{side}: {e}"),
    }
    Ok(())
}

/// indicator 模式周期重评:对每 underlying 用最新 K 线指标 + Polymarket 买边价,
/// 调 indicator_decide 决策 → Open/Add 经 place_trend 下单并更新 IndicatorState。
/// 下单深度(available)来自 Book 事件缓存的 best_size(<=0 不成交,防假成交)。
async fn review_indicators(
    store: &mut Store,
    pb: &mut AnyBroker,
    fh: &Fourh,
    ctx: &HashMap<String, (String, String, i64, String)>,
    bought: &mut HashMap<String, Vec<(f64, f64, i64, String)>>,
    trig: &mut HashSet<(i64, String, String)>,
    best: &HashMap<(String, String), f64>,
    best_size: &HashMap<(String, String), f64>,
    indicators: &HashMap<String, Indicators>,
    direction_refs: &mut HashMap<(String, i64), (f64, i64)>,
    ind_state: &mut HashMap<String, IndicatorState>,
) -> Result<()> {
    let icfg = IndicatorCfg {
        ema_fast: fh.ema_fast, ema_slow: fh.ema_slow, rsi_period: fh.rsi_period,
        atr_period: fh.atr_period, vol_lookback: fh.vol_lookback,
        vol_ratio_min: fh.vol_ratio_min, prob_cap: fh.prob_cap,
        rsi_up_max: fh.rsi_up_max, rsi_down_min: fh.rsi_down_min,
        atr_t1_max: fh.atr_t1_max, atr_t2_max: fh.atr_t2_max,
        add_move_pct: fh.add_move_pct, add_min_age_s: fh.add_min_age_s,
        add_usdc: fh.add_usdc, max_per_window: fh.max_per_window,
    };
    let now = now_ts();
    for u in &fh.underlyings {
        let Some(ind) = indicators.get(u) else {
            continue;
        };
        if !ind.ready() {
            tracing::debug!("fourh indicator {u}: K线积累中,暂不决策");
            continue;
        }
        let Some(up_ask) = best.get(&(u.clone(), "up".into())).copied() else { continue };
        let Some(down_ask) = best.get(&(u.clone(), "down".into())).copied() else { continue };
        // 当前窗口 end_ts(ctx 里该 underlying 的任一条记录,up/down 同 end_ts)。
        let Some(end_ts) = ctx.values().find(|(_, und, _, _)| und == u).map(|(_, _, e, _)| *e) else {
            continue;
        };
        // 每一 4h 窗口只固定一次锚点；最新活动 K 线的 close 与接收时刻则每次
        // 拉取更新。若启动过晚、行情停滞或价格位于死区，公共服务返回不确定。
        let (anchor_price, anchor_ts) = *direction_refs
            .entry((u.clone(), end_ts))
            .or_insert((ind.observed_price, ind.observed_at));
        let shared_direction = assess_direction(DirectionInput {
            window_minutes: 240,
            now_ts: now,
            start_ts: end_ts - FOUR_HOUR_SECS,
            end_ts,
            anchor_price: Some(anchor_price),
            anchor_ts: Some(anchor_ts),
            observed_price: Some(ind.observed_price),
            observed_ts: Some(ind.observed_at),
        });
        let condition_id = ctx.values()
            .find(|(_, und, e, _)| und == u && *e == end_ts)
            .map(|(cond, _, _, _)| cond.as_str())
            .unwrap_or("");
        let st = ind_state.entry(u.clone()).or_insert_with(IndicatorState::new);
        let decision = indicator_decide(&icfg, ind, up_ask, down_ask, st, now, end_ts);
        let (candidate_side, intended_usdc, eligible, reason) = match &decision {
            IndicatorDecision::None => (None, None, false, "indicator_conditions_not_met".to_string()),
            IndicatorDecision::Open { side, usdc } => (Some(side.clone()), Some(*usdc), true, "indicator_open_candidate".to_string()),
            IndicatorDecision::Add { usdc } => (st.side.clone(), Some(*usdc), true, "indicator_add_candidate".to_string()),
        };
        let intended_price = candidate_side.as_deref().map(|side| if side == "up" { up_ask } else { down_ask });
        let (v2_eligible, price_bucket, v2_notional, source_deviation_bps, v2_reason) =
            fourh_v2_eligibility(fh, intended_price, Some(ind.observed_price), Some(anchor_price));
        let eligible = eligible && v2_eligible;
        let intended_usdc = if eligible { v2_notional } else { intended_usdc };
        let reason = format!("{reason};{v2_reason}");
        record_fourh_shadow(
            store, "fourh_indicator", end_ts, u, condition_id,
            Some(up_ask), Some(down_ask), Some(anchor_price), Some(ind.observed_price),
            shared_direction.reason(),
            serde_json::json!({
                "ema_fast": ind.ema_fast,
                "ema_slow": ind.ema_slow,
                "rsi": ind.rsi,
                "atr_pct": ind.atr_pct,
                "vol_ratio": ind.vol_ratio,
                "last_close": ind.last_close,
                "prev_close": ind.prev_close,
                "indicator_observed_at": ind.observed_at,
                "price_bucket": price_bucket,
                "source_deviation_bps": source_deviation_bps,
                "target_notional_usdc": v2_notional,
            }).to_string(),
            "indicator", candidate_side, intended_price, intended_usdc, eligible, reason, now,
        );
        if fh.shadow_only || !eligible {
            continue;
        }
        match decision {
            IndicatorDecision::None => {}
            IndicatorDecision::Open { side, usdc } => {
                let Some(candidate_direction) = Direction::from_str(&side) else {
                    tracing::warn!("fourh indicator {u}: invalid candidate side {side}");
                    continue;
                };
                if !shared_direction.allows(candidate_direction) {
                    tracing::debug!(
                        "fourh indicator {u}: skip OPEN {side}; shared direction gate={}",
                        shared_direction.reason(),
                    );
                    continue;
                }
                let ask = if side == "up" { up_ask } else { down_ask };
                let size = best_size.get(&(u.clone(), side.clone())).copied().unwrap_or(0.0);
                place_trend(store, pb, ctx, bought, trig, u, end_ts, &side, usdc, ask, size).await?;
                st.side = Some(side.clone());
                st.invested_usdc += usdc;
                st.entry_price = Some(ask);
                st.entry_ts = Some(now);
                tracing::info!("fourh indicator {u} OPEN {side} ${usdc:.1} @{ask:.3} end={end_ts}");
            }
            IndicatorDecision::Add { usdc } => {
                let side = st.side.clone().unwrap_or_default();
                let Some(candidate_direction) = Direction::from_str(&side) else {
                    tracing::warn!("fourh indicator {u}: missing or invalid ADD side {side}");
                    continue;
                };
                if !shared_direction.allows(candidate_direction) {
                    tracing::debug!(
                        "fourh indicator {u}: skip ADD {side}; shared direction gate={}",
                        shared_direction.reason(),
                    );
                    continue;
                }
                let ask = if side == "up" { up_ask } else { down_ask };
                let size = best_size.get(&(u.clone(), side.clone())).copied().unwrap_or(0.0);
                place_trend(store, pb, ctx, bought, trig, u, end_ts, &side, usdc, ask, size).await?;
                st.invested_usdc += usdc;
                tracing::info!(
                    "fourh indicator {u} ADD ${usdc:.1} @{ask:.3} invested=${:.1}",
                    st.invested_usdc
                );
            }
        }
    }
    Ok(())
}

/// 4h 孤儿结算:引擎重启/断连错过 MarketResolved 的窗口,T4/F4 成交卡 OPEN 永不结算。
/// 周期扫描过期未结算 fills(store.stale_fourh_fills)→ CLOB 解析获胜方向(Up/Down)→
/// 结算三表 + pb.cash(与 MarketResolved 结算同口径:WON +size*(1-p) / LOST -size*p)。
/// 解析失败 → REFUND 退回成本(PnL=0)。防止运行中错过 resolved 的成交永久卡 OPEN。
async fn settle_fourh_orphans(store: &mut Store, pb: &mut AnyBroker, now: i64) -> Result<()> {
    let stale = store.stale_fourh_fills(now - 300)?;
    if stale.is_empty() {
        return Ok(());
    }
    tracing::info!("fourh orphan settle: {} stale window(s)", stale.len());
    for (we, underlying, fills) in stale {
        let cond = fills[0].0.clone();
        let dir = crate::fetch_resolution_direction(&cond).await;
        let winner = match dir.as_deref() {
            Some("Up") => "up",
            Some("Down") => "down",
            _ => "",
        };
        if !winner.is_empty() {
            if let Err(e) = store.label_strategy_shadow_window(
                "fourh_", &underlying, we, winner, now,
            ) {
                tracing::warn!("fourh orphan shadow label {underlying} {we}: {e}");
            }
        }
        for (cond, asset, marker, size, price, outcome) in fills {
            let (status, pnl) = if winner.is_empty() {
                ("REFUND", 0.0)
            } else if outcome == winner {
                ("WON", size * (1.0 - price))
            } else {
                ("LOST", -size * price)
            };
            // REFUND 退回成本;WON/LOST 按 pnl 入账(与 settle_cash 口径一致)。
            let cash_credit = if status == "REFUND" { size * price } else { pnl };
            let equity_after = pb.cash() + cash_credit;
            let write = store.transaction(|conn| {
                Store::record_pnl_conn(conn, now_ts(), pnl, equity_after, &marker)?;
                Store::record_signal_conn(conn, now_ts(), &cond, &asset, &marker,
                                          price, 0.0, 0.0, status,
                                          &format!("pnl={pnl:.2}"), &underlying, 240)?;
                Store::upsert_position_conn(conn, &cond, &asset, &marker, size, price,
                                            status, now_ts(), now_ts())?;
                Ok(())
            });
            if write.is_ok() {
                pb.set_cash(equity_after);
                tracing::info!("fourh orphan {underlying} [{marker}] status={status} pnl={pnl:.2} end={we}");
            } else {
                tracing::warn!("fourh orphan settle write failed for {asset}: {:?}", write.err());
            }
        }
    }
    Ok(())
}

/// 跟单轮询:拉外部账户 activity,复制 4h BUY。
async fn handle_follow(
    store: &mut Store,
    pb: &mut AnyBroker,
    fh: &Fourh,
    seen_tx: &mut HashSet<String>,
    trig: &mut HashSet<(i64, String, String)>,
    ctx: &HashMap<String, (String, String, i64, String)>,
    bought: &mut HashMap<String, Vec<(f64, f64, i64, String)>>,
) -> Result<()> {
    let url = format!(
        "https://data-api.polymarket.com/activity?user={}&limit=200",
        fh.follow_wallet
    );
    let resp = reqwest::get(&url).await?;
    let json: Value = resp.json().await?;
    let trades = parse_follow_trades(&json);
    let mut placed = 0;
    for t in trades {
        if seen_tx.contains(&t.txhash) {
            continue;
        }
        seen_tx.insert(t.txhash.clone());
        let marker = follow_marker(&t.underlying);
        // 幂等:同窗口同品种只跟一次(外部账户可能多次加仓同一窗口,首次跟)。
        // end_ts 从 slug 解析(t.end_ts),不依赖 ctx(旧窗口资产可能不在 ctx)。
        let end_ts = if t.end_ts > 0 { t.end_ts } else {
            ctx.get(&t.asset).map(|(_, _, e, _)| *e).unwrap_or(0)
        };
        if end_ts <= 0 {
            tracing::warn!("fourh follow: cannot resolve end_ts for {} (slug missing window)", t.txhash);
            continue;
        }
        let trig_key = (end_ts, t.underlying.clone(), marker.to_string());
        if trig.contains(&trig_key) {
            continue;
        }
        trig.insert(trig_key);
        // 按比例复制。
        let usdc = t.usdc_size * fh.scale;
        record_fourh_shadow(
            store, "fourh_follow", end_ts, &t.underlying, &t.condition_id,
            if t.outcome == "Up" { Some(t.price) } else { None },
            if t.outcome == "Down" { Some(t.price) } else { None },
            None, None, "external_wallet_activity",
            serde_json::json!({
                "txhash": t.txhash,
                "outcome": t.outcome,
                "price": t.price,
                "source_usdc_size": t.usdc_size,
                "scale": fh.scale,
            }).to_string(),
            "follow", Some(t.outcome.clone()), Some(t.price), Some(usdc), true,
            "follow_trade_candidate".to_string(), now_ts(),
        );
        if usdc < 0.5 {
            continue; // 比例后太小,跳过
        }
        if fh.shadow_only {
            continue;
        }
        match pb.place_buy_stake(&t.asset, &t.condition_id, usdc, t.price, 1e9).await {
            Ok(f) => {
                let fill = Fill {
                    ts: now_ts(),
                    condition_id: t.condition_id.clone(),
                    asset: t.asset.clone(),
                    side: marker.to_string(),
                    size: f.size, price: f.price,
                    outcome: t.outcome.clone(),
                    window_end_ts: end_ts,
                    underlying: t.underlying.clone(),
                    minutes: 240,
                };
                let write = store.transaction(|conn| {
                    Store::insert_fill_conn(conn, &fill)?;
                    Store::upsert_position_conn(conn, &t.condition_id, &t.asset, marker,
                                                f.size, f.price, "OPEN", fill.ts, 0)?;
                    Ok(())
                });
                if write.is_ok() {
                    bought.entry(t.asset.clone()).or_insert_with(Vec::new)
                        .push((f.size, f.price, fill.ts, marker.to_string()));
                    placed += 1;
                    tracing::info!("fourh follow {} BUY {} {:.2}sh@{} end={} (scale={})",
                                   marker, t.outcome, f.size, f.price, end_ts, fh.scale);
                } else {
                    tracing::warn!("fourh follow write failed for {}: {:?}", t.txhash, write.err());
                }
            }
            Err(e) => {
                tracing::warn!("fourh follow buy failed {}: {e}", t.txhash);
            }
        }
    }
    if placed > 0 {
        tracing::info!("fourh follow: placed {placed} new trades");
    }
    Ok(())
}

/// 连接 4h market WSS(独立连接)。
async fn connect_feed(assets: &[String]) -> Result<MarketFeed> {
    tracing::info!("fourh: connecting market WSS ...");
    let mut feed = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        MarketFeed::connect(),
    ).await.map_err(|_| anyhow::anyhow!("fourh market WSS connect timed out"))??;
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        feed.subscribe(assets),
    ).await.map_err(|_| anyhow::anyhow!("fourh subscribe timed out"))??;
    tracing::info!("fourh: subscribed {} assets", assets.len());
    Ok(feed)
}

/// 断线重连(指数退避)。
async fn reconnect_feed(assets: &[String]) -> MarketFeed {
    let mut backoff_s: u64 = 1;
    loop {
        match connect_feed(assets).await {
            Ok(feed) => return feed,
            Err(e) => {
                tracing::warn!("fourh reconnect failed ({e}); retrying in {backoff_s}s");
                tokio::time::sleep(std::time::Duration::from_secs(backoff_s)).await;
                backoff_s = (backoff_s * 2).min(30);
            }
        }
    }
}

/// 当前时间戳(供四h模块用)。
pub fn now_ts() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// 结算现金记账(与 main.rs::settle_cash 同构):输入**买入前**现金余额,返回结算后余额。
/// 胜者:赎回 $1/股 → cash + size*(1-price);败者:全损 → cash - size*price。
fn settle_cash(cash: f64, size: f64, price: f64, won: bool) -> f64 {
    if won {
        cash + size * (1.0 - price)
    } else {
        cash - size * price
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fh() -> Fourh {
        // 默认值即测试所需(probe=1.0/tiers=[0.6..0.9]/usdc=[2..5]/hedge=0.1)。
        Fourh { enabled: true, ..Default::default() }
    }

    #[test]
    fn trend_probe_when_early() {
        let st = TrendState::new("btc", 100);
        let a = trend_decide(&fh(), 0.52, 0.48, &st);
        assert_eq!(a, TrendAction::Probe { side: "up".into(), usdc: 1.0 });
    }

    #[test]
    fn trend_tier_adds_on_favorite_rise() {
        let mut st = TrendState::new("btc", 100);
        st.probed = true;
        st.fav_side = Some("up".into());
        // up@0.65 -> tier0 加仓 2.0
        let a = trend_decide(&fh(), 0.65, 0.35, &st);
        assert_eq!(a, TrendAction::Tier { side: "up".into(), tier_idx: 0, usdc: 2.0 });
    }

    #[test]
    fn trend_tier_no_repeat() {
        let mut st = TrendState::new("btc", 100);
        st.probed = true;
        st.done_tiers.insert("tier0".into());
        let a = trend_decide(&fh(), 0.65, 0.35, &st);
        assert_eq!(a, TrendAction::None);
    }

    #[test]
    fn trend_hedge_on_opposite_crash() {
        let mut st = TrendState::new("btc", 100);
        st.probed = true;
        st.done_tiers.insert("tier0".into());
        st.done_tiers.insert("tier1".into());
        // up@0.75(已加仓), down@0.15 -> 彩票对冲 down 3.0*0.1≈0.3
        let a = trend_decide(&fh(), 0.75, 0.15, &st);
        match a {
            TrendAction::Tier { side, tier_idx, usdc } => {
                assert_eq!(side, "down");
                assert_eq!(tier_idx, 1);
                assert!((usdc - 0.3).abs() < 1e-9, "usdc={usdc}");
            }
            other => panic!("expected Tier hedge, got {other:?}"),
        }
    }

    #[test]
    fn parse_follow_extracts_4h_buys() {
        let json = json!([
            {
                "type": "TRADE", "side": "BUY",
                "slug": "btc-updown-4h-1786248000",
                "conditionId": "cond1", "asset": "tok1",
                "outcome": "Down", "price": 0.7, "usdcSize": 500.0,
                "transactionHash": "0xabc"
            },
            {
                "type": "TRADE", "side": "BUY",
                "slug": "btc-updown-15m-1786248000",
                "conditionId": "cond2", "asset": "tok2",
                "outcome": "Up", "price": 0.5, "usdcSize": 10.0,
                "transactionHash": "0xdef"
            },
            {
                "type": "REDEEM", "side": "",
                "slug": "btc-updown-4h-1786248000",
                "conditionId": "cond3", "asset": "tok3",
                "outcome": "Up", "price": 1.0, "usdcSize": 100.0,
                "transactionHash": "0xghi"
            }
        ]);
        let trades = parse_follow_trades(&json);
        assert_eq!(trades.len(), 1, "只有 4h BUY 被提取");
        assert_eq!(trades[0].underlying, "btc");
        assert_eq!(trades[0].outcome, "Down");
        assert_eq!(trades[0].usdc_size, 500.0);
        assert_eq!(trades[0].txhash, "0xabc");
        // end_ts 从 slug 解析:start 1786248000 + 4h = 1786262400。
        assert_eq!(trades[0].end_ts, 1786262400);
    }

    #[test]
    fn marker_underlying_reverses_follow_marker() {
        assert_eq!(marker_underlying("F4B"), "btc");
        assert_eq!(marker_underlying("F4E"), "eth");
        assert_eq!(marker_underlying("F4S"), "sol");
        assert_eq!(marker_underlying("F4X"), "xrp");
        assert_eq!(marker_underlying("T4B"), "btc");
        assert_eq!(marker_underlying("F4Z"), "");
    }

    #[test]
    fn marker_prefix_matches_4h() {
        assert_eq!(trend_marker("btc"), "T4B");
        assert_eq!(trend_marker("eth"), "T4E");
        assert_eq!(trend_marker("sol"), "T4S");
        assert_eq!(trend_marker("xrp"), "T4X");
        assert_eq!(follow_marker("btc"), "F4B");
        assert_eq!(follow_marker("eth"), "F4E");
        assert_eq!(follow_marker("xrp"), "F4X");
    }
}

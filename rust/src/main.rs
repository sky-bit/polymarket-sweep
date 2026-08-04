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
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use store::{Fill, Store};
use ws::market::{MarketEvent, MarketFeed};
use ws::rtds::{rtds_loop, PriceState};

/// 结算滞后窗口:名义窗口结束后仍可能收到盘口与结算事件。实测 0.99 favorite 在名义
/// 结束后 +22..+92s 出现(中位 +31.5s),故 SETTLE_LAG_S 取 95 覆盖该尾部;此窗口内仍可买
/// (post-end 买入)并可收到 market_resolved 入账。
/// (favorite 价内判定为 [price_min, 1.0) 下界区间 —— 含 0.999、不含 1.0 —— 与基准价前置
/// 常驻 signal::entry_gate(REF_MIN_LEAD_S / REF_MAX_LAG_S),统一判定。)
const SETTLE_LAG_S: i64 = 95;

/// 盘口数据新鲜度看门狗(audit P1 "data freshness 门控",实测确认):CLOB market WSS 经代理会
/// 退化为"连而未静"—— TCP/TLS/WS 全部存活、recv() 无错无 None、也无任何事件,仅靠 recv 错误
/// 触发的 M2 重连永远无法检测。超过此秒数无 book 事件即强制走与 recv 错误相同的退避重连。
const STALE_FEED_TIMEOUT: i64 = 120;
/// 看门狗探测节奏:远小于 STALE_FEED_TIMEOUT,保证发现延迟有界(约 超时 + 间隔)。
const STALE_CHECK_INTERVAL: Duration = Duration::from_secs(15);
/// Chainlink 行情新鲜度门控:RTDS 价格超过此秒数未更新时,pre-end 双信号确认依赖 stale 行情,
/// 跳过 pre-end 买盘;post-end 盘口信任买不依赖 Chainlink,不受门控。
const STALE_PRICE_TIMEOUT: i64 = 180;

fn now_ts() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// 盘口数据新鲜度判定(纯函数,便于单测):`now - last_book_ts > timeout` 视为 stale。
/// 边界:恰好等于 timeout 时视为仍未 stale(允许整秒静默),超过才强制重连。
/// `saturating_sub` 防御时钟异常(last_book_ts 在未来 → 不 stale,避免重连风暴)。
fn feed_stale(now: i64, last_book_ts: i64, timeout: i64) -> bool {
    now.saturating_sub(last_book_ts) > timeout
}

/// Chainlink 行情新鲜度判定(纯函数,便于单测):`now - last_rtds_ts > timeout` 视为 stale。
/// 语义同 `feed_stale`;RTDS 侧只做买盘门控(不强制重连 pump),恢复新鲜后自动重新启用。
fn prices_stale(now: i64, last_rtds_ts: i64, timeout: i64) -> bool {
    now.saturating_sub(last_rtds_ts) > timeout
}

/// 结算现金记账(纯函数):输入**买入前**的现金余额,返回结算后的现金余额。
/// 买入已扣 `size*price`,结算按赎回价值入账:
///   胜者:赎回 $1/股 → `cash + size*(1-price)`(净利)
///   败者:赎回 $0   → `cash - size*price`(全损)
/// 调用方当前现金是买入后的,需先把本次成本加回再调用。
fn settle_cash(cash: f64, size: f64, price: f64, won: bool) -> f64 {
    if won {
        cash + size * (1.0 - price)
    } else {
        cash - size * price
    }
}

/// 单侧守卫判定(纯函数):同一 condition_id(up/down 两个 asset 共享同一 condition_id)是否
/// 已有一笔活跃买入。策略要求一窗只买单侧 favorite,`bought_conditions` 记录已成交的
/// condition;另一侧 asset 即使盘口/信号命中也会被此守卫跳过,避免两侧同时买(赢侧 + 输侧
/// = 必然亏损)。已结算/已退订的 condition 不再清出(窗口唯一,不会再次交易)。
fn condition_already_bought(bought_conditions: &HashSet<String>, cond: &str) -> bool {
    bought_conditions.contains(cond)
}

/// 时钟式发现给定 bucket 的所有 underlying 市场,构建 asset -> (condition_id, WindowState, side)。
/// 启动与窗口滚动共用:同一 engine 发现函数、同一 WindowState 装配。
async fn discover_ctx(cfg: &Config, bucket: i64) -> Result<HashMap<String, (String, WindowState, String)>> {
    let mut asset_to_ctx: HashMap<String, (String, WindowState, String)> = HashMap::new();
    for u in &cfg.market.underlyings {
        let found = engine::discover_bucket(u, bucket).await?;
        tracing::info!("discover {u} bucket {bucket}: {} market(s)", found.len());
        for (slug, up, down, cond) in found {
            if let Some(w) = parse_window(&slug) {
                let w = WindowState { max_size: cfg.strategy.max_size_per_window, ..w };
                asset_to_ctx.insert(up.clone(), (cond.clone(), w.clone(), "up".into()));
                asset_to_ctx.insert(down.clone(), (cond.clone(), w, "down".into()));
            } else {
                tracing::warn!("cannot parse window from slug: {slug}");
            }
        }
    }
    Ok(asset_to_ctx)
}

/// 计算窗口滚动的资产差异。返回 (合并后的 ctx, 需新增订阅的 assets, 需退订的 stale assets)。
/// 合并规则:新旧窗口共有的 asset 保留旧 ctx(基准价 / bought 状态不丢),其余以新窗口为准。
fn roll_assets(
    old_ctx: &HashMap<String, (String, WindowState, String)>,
    new_ctx: HashMap<String, (String, WindowState, String)>,
) -> (HashMap<String, (String, WindowState, String)>, Vec<String>, Vec<String>) {
    let old_set: HashSet<String> = old_ctx.keys().cloned().collect();
    let new_set: HashSet<String> = new_ctx.keys().cloned().collect();
    let mut merged = new_ctx;
    for (asset, entry) in old_ctx {
        if new_set.contains(asset) {
            merged.insert(asset.clone(), entry.clone());
        }
    }
    let new_assets: Vec<String> = new_set.difference(&old_set).cloned().collect();
    let stale_assets: Vec<String> = old_set.difference(&new_set).cloned().collect();
    (merged, new_assets, stale_assets)
}

/// 判定旧窗口资产在滚动时是否应被**保留**:
/// true 当且仅当当前时刻仍在结算滞后窗内(`now <= end_ts + settle_lag_s`)。
/// 旧窗口资产在结算窗内**无论是否已买入**都保留订阅与 ctx:
///   - 未买入的保留,是为了在名义结束后继续接收盘口并买入 post-end 0.99 favorite
///     (该 favorite 在 +22..+92s 出现,正是结算滞后窗口的覆盖区间);
///   - 已买入的保留,是为了继续接收 market_resolved 事件,由 settle 分支入账。
/// 结算窗过期后该资产才算真正 stale:有 bought 则退回成本(孤儿持仓),随后退订。
fn should_retain(now: i64, end_ts: i64, settle_lag_s: i64) -> bool {
    now <= end_ts + settle_lag_s
}

/// 滚动时 stale 旧窗口资产的三分类结果。
struct RollStaleClass {
    /// 需退订并移出 ctx 的资产:结算窗已过且无持仓 / 已结算(bought 已被 settle 分支移除)/ 孤儿持仓。
    to_unsub: Vec<String>,
    /// 仍在结算窗内(`now <= end_ts + settle_lag_s`)→ 保留订阅与 ctx:
    /// 未买入的继续接收盘口以买入 post-end 0.99 favorite,已买入的继续收 market_resolved。
    retained: Vec<String>,
    /// 孤儿持仓(结算窗过期仍未结算)的退款总额,调用方应 `cash += refund`。
    refund: f64,
}

/// 对 stale 资产按结算窗分类(纯逻辑,便于单测):
///   - `now <= end_ts + settle_lag_s` → 保留(无论 bought 与否:未买入等 post-end favorite,
///     已买入等 market_resolved 入账);
///   - 结算窗已过:有 bought(孤儿)→ 移出 bought、计入退款、退订;无 bought → 直接退订。
/// 副作用仅在 `bought` 上:移除被判为孤儿的持仓条目(保留/退订的都不动)。
fn classify_stale(
    stale_assets: &[String],
    old_ctx: &HashMap<String, (String, WindowState, String)>,
    bought: &mut HashMap<String, (f64, f64, i64)>,
    now: i64,
    settle_lag_s: i64,
) -> RollStaleClass {
    let mut to_unsub = Vec::new();
    let mut retained = Vec::new();
    let mut refund = 0.0;
    for a in stale_assets {
        let end_ts = old_ctx.get(a).map(|(_, w, _)| w.end_ts).unwrap_or(0);
        if should_retain(now, end_ts, settle_lag_s) {
            retained.push(a.clone());
            match bought.get(a).copied() {
                Some((size, price, opened_ts)) => tracing::info!(
                    "roll: retaining un-settled position {a} size={size} price={price:.3} opened_ts={opened_ts} end_ts={end_ts} (settle-window open until {})",
                    end_ts + settle_lag_s,
                ),
                None => tracing::info!(
                    "roll: retaining old-window asset {a} without position (settle-window open until {}; waiting for post-end favorite)",
                    end_ts + settle_lag_s,
                ),
            }
            continue;
        }
        match bought.get(a).copied() {
            Some((size, price, _opened_ts)) => {
                bought.remove(a);
                refund += size * price;
                to_unsub.push(a.clone());
                tracing::warn!(
                    "roll: settlement window expired for orphaned position {a} size={size} price={price:.3} end_ts={end_ts}; refunded cost",
                );
            }
            None => {
                to_unsub.push(a.clone());
                tracing::debug!("roll: removing stale subscription {a} (settle-window expired, no position)");
            }
        }
    }
    RollStaleClass { to_unsub, retained, refund }
}

/// 滚动到下一个 5-min bucket:重发现新窗口市场 → 增量订阅新资产、退订旧资产 → 替换 ctx。
/// 新窗口尚无市场(gamma 尚未创建)时返回 Ok(false),调用方延迟重试,不动旧订阅。
/// 旧窗口 stale 资产按结算窗分类(见 `classify_stale`):结算窗内的**全部保留**(不退订、留在 ctx,
/// 未买入的继续收盘口以买 post-end 0.99 favorite,已买入的等 market_resolved 入账),
/// 孤儿持仓退订并退还成本,其余(窗已过 / 已结算)正常退订。结算滞后最长可达 SETTLE_LAG_S 之后,
/// 故滚动既不丢弃未结算持仓,也不丢弃仍可能买入的未持仓旧窗口资产。
async fn roll_window(
    feed: &mut MarketFeed,
    cfg: &Config,
    pb: &mut PaperBroker,
    old_ctx: &mut HashMap<String, (String, WindowState, String)>,
    ref_captured_at: &mut HashMap<String, i64>,
    window_refs: &mut HashMap<(String, i64), (f64, i64)>,
    bought: &mut HashMap<String, (f64, f64, i64)>,
    new_bucket: i64,
) -> Result<bool> {
    tracing::info!("=== rolling to bucket {new_bucket} ===");
    let new_ctx = discover_ctx(cfg, new_bucket).await?;
    if new_ctx.is_empty() {
        tracing::warn!("roll bucket {new_bucket}: no markets discovered yet; deferring (old subscriptions kept)");
        return Ok(false);
    }
    let now = now_ts();
    let (mut merged, new_assets, stale_assets) = roll_assets(old_ctx, new_ctx);

    if !new_assets.is_empty() {
        tracing::info!("roll bucket {new_bucket}: subscribing {} new assets", new_assets.len());
        feed.add_subscription(&new_assets).await?;
    }

    let cls = classify_stale(&stale_assets, old_ctx, bought, now, SETTLE_LAG_S);
    if !cls.to_unsub.is_empty() {
        tracing::info!("roll bucket {new_bucket}: unsubscribing {} stale assets", cls.to_unsub.len());
        feed.remove_subscription(&cls.to_unsub).await?;
        for a in &cls.to_unsub {
            ref_captured_at.remove(a);
        }
    }
    if cls.refund > 0.0 {
        // 孤儿持仓从未结算,已扣的成本应退回,否则 paper equity 永久偏低。
        pb.cash += cls.refund;
        tracing::warn!(
            "roll: refunded {:.2} cost of orphaned un-settled positions, cash={:.2}",
            cls.refund, pb.cash(),
        );
    }
    // 保留的未结算持仓继续留在 ctx(roll_assets 已把它们从 merged 剔除),持续收 market_resolved。
    for a in &cls.retained {
        if let Some(entry) = old_ctx.get(a).cloned() {
            merged.insert(a.clone(), entry);
        }
    }
    // 清理共享基准价表:某 (underlying, start_ts) 窗口的资产全部不在 ctx 时移除(防长期运行内存增长)。
    window_refs.retain(|(underlying, start_ts), _| {
        merged.values().any(|(_, w, _)| w.underlying == *underlying && w.start_ts == *start_ts)
    });
    *old_ctx = merged;
    Ok(true)
}

/// 连接 market WSS 并订阅指定资产(connect/subscribe 各带 15s 超时,避免挂死)。
/// 任一失败返回 Err;启动路径 fail-fast,重连路径由 `reconnect_market_feed` 退避重试。
async fn connect_market_feed(assets: &[String]) -> Result<MarketFeed> {
    tracing::info!("connecting market WSS ...");
    let mut feed = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        MarketFeed::connect(),
    ).await.map_err(|_| anyhow::anyhow!("market WSS connect timed out"))??;
    tracing::info!("market WSS connected; subscribing {} assets ...", assets.len());
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        feed.subscribe(assets),
    ).await.map_err(|_| anyhow::anyhow!("market WSS subscribe timed out"))??;
    tracing::info!("subscribed market WSS to {} assets", assets.len());
    Ok(feed)
}

/// 断线重连:指数退避(1s 起 ×2 封顶 30s)反复尝试 connect+subscribe,重新订阅
/// `asset_to_ctx` 中所有当前资产(含窗口滚动新增的);成功完成订阅后才返回。
/// 永不返回 None —— 失败只会增大退避间隔继续重试。
async fn reconnect_market_feed(
    asset_to_ctx: &HashMap<String, (String, WindowState, String)>,
) -> MarketFeed {
    let mut backoff_s: u64 = 1;
    loop {
        let assets: Vec<String> = asset_to_ctx.keys().cloned().collect();
        match connect_market_feed(&assets).await {
            Ok(feed) => return feed,
            Err(e) => {
                tracing::warn!("market WSS reconnect failed ({e}); retrying in {backoff_s}s");
                tokio::time::sleep(std::time::Duration::from_secs(backoff_s)).await;
                backoff_s = (backoff_s * 2).min(30);
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    // 1) 配置 + 存储:锚定 crate 目录,使二进制与启动目录无关。
    let cfg_path = concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml");
    let cfg = Config::load(cfg_path)?;
    let db_path = concat!(env!("CARGO_MANIFEST_DIR"), "/../sweep.db");
    let mut store = Store::open(db_path)?;
    let mut risk = RiskState::new();
    tracing::info!("loaded config mode={} price_min={} entry_window_s={}",
                   cfg.broker.mode, cfg.strategy.price_min, cfg.strategy.entry_window_s);

    // 2) 时钟式市场发现:当前 5-min bucket 的 slug 是确定的。
    let mut current_bucket_start = engine::bucket_start(now_ts());
    // asset -> (condition_id, WindowState, side)
    let mut asset_to_ctx = discover_ctx(&cfg, current_bucket_start).await?;
    let assets: Vec<String> = asset_to_ctx.keys().cloned().collect();
    tracing::info!("discovered {} assets in bucket {current_bucket_start}", assets.len());

    // 3) 订阅 CLOB market channel 盘口(connect/subscribe 加超时,避免挂死)。
    let mut feed = connect_market_feed(&assets).await?;

    // 4) 订阅 RTDS Chainlink 行情(后台 pump 写共享价格表)。pump 循环自身指数退避
    //    重连(1s ×2 封顶 30s),共享价格表 `prices` 跨重连存活;连接失败不阻塞主循环。
    let syms: Vec<String> = cfg.market.underlyings.iter().map(|u| symbol_for(u)).collect();
    // 共享 Chainlink 价格表 + 最后更新时刻(PriceState):RTDS pump 写入即刷新 last_updated,
    // 供行情新鲜度门控使用(见 loop 内 pre-end 买盘前的 prices_stale 判定)。
    let prices: Arc<Mutex<PriceState>> = Arc::new(Mutex::new(PriceState::new()));
    tracing::info!("spawning RTDS pump loop for [{}]", syms.join(", "));
    tokio::spawn(rtds_loop(prices.clone(), syms));

    // 5) 主循环。PaperBroker 以最近一次持久化的 equity 为起始现金,避免每次进程
    //    重置回 $10,000 造成看板 equity 锯齿;无历史记录时回退初始 $10,000。
    let starting_cash = store.last_equity()?.unwrap_or(10_000.0);
    let mut pb = PaperBroker { cash: starting_cash };
    tracing::info!("paper broker seeded cash={starting_cash:.2}");
    let mut bought: HashMap<String, (f64, f64, i64)> = HashMap::new(); // asset -> (size, price, opened_ts)
    // 单侧守卫:已有一笔活跃买入的 condition_id(up/down 两 asset 共享同一 condition_id)。
    // 策略要求一窗只买单侧 favorite;settle/退款从 `bought` 移除持仓时**不**清出该 condition
    // (窗口唯一,结算后不会再次交易),故仅在成功买入时 insert。
    let mut bought_conditions: HashSet<String> = HashSet::new();
    let mut ref_captured_at: HashMap<String, i64> = HashMap::new(); // asset -> 基准价捕获时刻
    // (underlying, start_ts) -> (ref_price, captured_at):同一窗口 up/down 两 asset 共享同一
    // 基准价与捕获时刻(否则各自在略有不同的时刻 capture,方向基线不一致)。见 Book 分支。
    let mut window_refs: HashMap<(String, i64), (f64, i64)> = HashMap::new();
    let mut book_events: u64 = 0;
    let mut resolutions: u64 = 0;
    // 滚动重试节流:gamma 尚未创建新窗口市场时,避免每事件高频重试。
    let mut last_roll_attempt_ts: i64 = 0;
    // 盘口数据新鲜度看门狗:last_book_ts 在每条 Book 事件刷新;stale_tick 周期性唤醒探测
    // (见 loop 内 select!)。启动时视为 fresh,首个探测在完整间隔后才触发。
    let mut stale_tick = tokio::time::interval(STALE_CHECK_INTERVAL);
    stale_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    stale_tick.tick().await;
    let mut last_book_ts: i64 = now_ts();

    loop {
        // 盘口数据新鲜度看门狗(audit P1 "data freshness 门控",实测确认):CLOB WSS 经代理会
        // 退化为"连而未静"—— TCP/TLS/WS 存活、recv() 无错无 None、也无任何事件,M2 仅按 recv
        // 错误重连永远触发不了。select! 让 stale_tick 在 recv() 阻塞期间周期性唤醒:
        // STALE_FEED_TIMEOUT 内无 book 事件即强制走与 recv 错误相同的退避重连路径。
        let ev = tokio::select! {
            ev = feed.recv() => match ev {
                Ok(Some(ev)) => ev,
                Ok(None) => {
                    // WSS 关闭:不退出 —— 指数退避重连并重新订阅当前全部资产。
                    // 交易状态(asset_to_ctx/ref_captured_at/bought/risk)按 asset 键存于 main 侧,跨重连存活。
                    tracing::warn!("market WSS recv returned None (connection closed); reconnecting with backoff");
                    feed = reconnect_market_feed(&asset_to_ctx).await;
                    last_book_ts = now_ts();
                    continue;
                }
                Err(e) => {
                    // WSS 协议/IO 错误(如 `Connection reset without closing handshake`):同样不退出,退避重连。
                    tracing::warn!("market WSS recv error: {e}; reconnecting with backoff");
                    feed = reconnect_market_feed(&asset_to_ctx).await;
                    last_book_ts = now_ts();
                    continue;
                }
            },
            _ = stale_tick.tick() => {
                let now = now_ts();
                if feed_stale(now, last_book_ts, STALE_FEED_TIMEOUT) {
                    tracing::warn!(
                        "stale market feed (no book events for {}s); forcing reconnect",
                        now.saturating_sub(last_book_ts),
                    );
                    feed = reconnect_market_feed(&asset_to_ctx).await;
                    last_book_ts = now_ts();
                }
                continue;
            }
        };
        let now = now_ts();

        // 窗口滚动:跨入新 5-min bucket 时,增量订阅新窗口、退订旧窗口,继续交易。
        let next_bucket_start = engine::bucket_start(now);
        if next_bucket_start != current_bucket_start && now - last_roll_attempt_ts >= 5 {
            last_roll_attempt_ts = now;
            match roll_window(&mut feed, &cfg, &mut pb, &mut asset_to_ctx, &mut ref_captured_at, &mut window_refs, &mut bought, next_bucket_start).await {
                Ok(true) => {
                    current_bucket_start = next_bucket_start;
                    tracing::info!("now trading bucket {next_bucket_start}");
                }
                Ok(false) => tracing::warn!("roll bucket {next_bucket_start} deferred (no markets yet), retrying"),
                Err(e) => tracing::warn!("roll to bucket {next_bucket_start} failed, will retry: {e}"),
            }
        }

        match ev {
            MarketEvent::Book { asset_id, book } => {
                book_events += 1;
                last_book_ts = now; // 数据新鲜度看门狗:任何 book 事件都证明 feed 仍活跃。
                let Some((cond, mut w, side)) = asset_to_ctx.get(&asset_id).cloned() else { continue };

                // 共享基准价捕获:同一 (underlying, window_start) 的 up/down 两个 asset 共用同一个
                // 基准价与捕获时刻(否则两者在略有不同的时刻各自 capture,方向基线不一致)。
                if w.reference_price.is_none() {
                    let ref_key = (w.underlying.clone(), w.start_ts);
                    match window_refs.get(&ref_key).copied() {
                        Some((rp, captured)) => {
                            w.reference_price = Some(rp);
                            ref_captured_at.insert(asset_id.clone(), captured);
                            asset_to_ctx.insert(asset_id.clone(), (cond.clone(), w.clone(), side.clone()));
                            tracing::info!(
                                "ref price shared for {asset_id}: {rp:.2} @ {captured} (end_ts={})", w.end_ts,
                            );
                        }
                        None => {
                            let sym = symbol_for(&w.underlying);
                            if let Some(p) = prices.lock().unwrap().prices.get(&sym).copied() {
                                w.reference_price = Some(p);
                                window_refs.insert(ref_key, (p, now));
                                ref_captured_at.insert(asset_id.clone(), now);
                                asset_to_ctx.insert(asset_id.clone(), (cond.clone(), w.clone(), side.clone()));
                                tracing::info!("ref price {sym}={p:.2} set for {asset_id} (side={side}, end_ts={})", w.end_ts);
                            }
                        }
                    }
                }

                // 空盘口(无 asks)→ 无流动性,不交易(绝不回退到合成价格)。
                let Some(ask) = book.best_ask else {
                    tracing::debug!("{asset_id}: empty book, skipping");
                    continue;
                };
                let entry_ok = (w.end_ts - now) <= cfg.strategy.entry_window_s
                    && (now - w.end_ts) <= SETTLE_LAG_S;

                // 盘口事件计数日志:放在入场判定之前,保证冒烟测试可观测到收包(即使不在入场窗)。
                if book_events <= 5 || book_events % 50 == 0 {
                    tracing::info!(
                        "[book#{book_events}] {asset_id} side={side} ask={ask:.3} ask_size={:.0} end_ts={} now={} in_window={entry_ok}",
                        book.best_ask_size, w.end_ts, now,
                    );
                }
                // 每 200 个盘口事件打印一次 RTDS 行情快照,验证 Chainlink 价格确实在流入。
                if book_events % 200 == 0 {
                    let ps = prices.lock().unwrap();
                    let snap: Vec<String> = ps.prices.iter().map(|(k, v)| format!("{k}={v:.1}")).collect();
                    tracing::info!("rtds prices snapshot: {}", snap.join(", "));
                }

                let (ref_price, cl_now, prices_last_updated) = {
                    let ps = prices.lock().unwrap();
                    (
                        w.reference_price,
                        ps.prices.get(&symbol_for(&w.underlying)).copied(),
                        ps.last_updated,
                    )
                };
                let (Some(ref_price), Some(cl_now)) = (ref_price, cl_now) else { continue };

                // 入场窗:最后一小段结束前 + 结算滞后的结束后一小段(含"已过名义结束"的买入)。
                if !entry_ok { continue; }
                // 单侧守卫(per-condition):up/down 两个 asset 共享同一 condition_id,各自的
                // WindowState.bought 互相独立 —— 必须在此按 condition 拦住已买侧的另一侧
                // (历史实盘事故:pre-end 买 down 后 post-end 又买 up,双侧持仓必亏)。
                // 此守卫在 `w.bought` 之前,覆盖 pre-end 与 post-end(post-end 走同一
                // compute_signal match)两条买路径。
                if condition_already_bought(&bought_conditions, &cond) { continue; }
                if w.bought { continue; }

                // 行情新鲜度门控(RTDS 侧,audit P1 "data freshness 门控"):Chainlink 价格
                // 超过 STALE_PRICE_TIMEOUT 未更新时,pre-end 双信号确认依赖 stale 行情(方向
                // 可能已反)→ 整窗跳过 pre-end 买入;post-end(now > end_ts)盘口信任买不依赖
                // Chainlink,照常放行。行情恢复新鲜后自动重新启用。
                if now <= w.end_ts && prices_stale(now, prices_last_updated, STALE_PRICE_TIMEOUT) {
                    tracing::warn!(
                        "stale chainlink prices (last updated {}s ago); skipping pre-end buys",
                        now.saturating_sub(prices_last_updated),
                    );
                    continue;
                }

                // 只买盘口 favorite(~price_min 的高价边,唯一可被此区间命中的一侧);低价边(败者,~0.01)
                // 即使 chainlink 误判也绝不买。同时要求基准价足够早捕获(见 signal::entry_gate)。
                let Some(ref_captured) = ref_captured_at.get(&asset_id).copied() else { continue };
                if !entry_gate(ask, cfg.strategy.price_min, ref_captured, w.start_ts, w.end_ts) {
                    continue;
                }

                match compute_signal(ask, cl_now, ref_price, cfg.strategy.price_min, &side, now, w.end_ts) {
                    SignalDecision::Buy { side } => {
                        match risk.check(&cfg.strategy, now, cfg.strategy.max_size_per_window) {
                            GateResult::Allow => {
                                // 实际成交受盘口最优卖价档深度封顶(book.best_ask_size);
                                // 空盘口(ask_size <= 0)→ place_buy 返回 Err,不成交。
                                let f = match pb.place_buy(&asset_id, cfg.strategy.max_size_per_window, ask, book.best_ask_size) {
                                    Ok(f) => f,
                                    Err(e) => { tracing::warn!("place_buy failed: {e}"); continue; }
                                };
                                // 原子写:BUY 信号 + fill 一次提交(失败整体回滚,不留半写状态)。
                                let fill = Fill {
                                    ts: f.ts, condition_id: cond.clone(), asset: asset_id.clone(),
                                    side: "BUY".into(), size: f.size, price: f.price,
                                    outcome: side.clone(), window_end_ts: w.end_ts,
                                };
                                if let Err(e) = store.transaction(|conn| {
                                    Store::record_signal_conn(conn, now, &cond, &asset_id, &side, ask, cl_now, ref_price, "BUY", "dual-confirm")?;
                                    Store::insert_fill_conn(conn, &fill)?;
                                    Ok(())
                                }) {
                                    tracing::warn!("buy writes failed (rolled back): {e}");
                                }
                                bought.insert(asset_id.clone(), (f.size, f.price, f.ts));
                                bought_conditions.insert(cond.clone());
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
                    SignalDecision::Skip { reason } => tracing::info!("skip {cond}: {reason}"),
                }
            }
            MarketEvent::MarketResolved { assets_ids, winning_asset_id } => {
                resolutions += 1;
                tracing::info!(
                    "resolved #{resolutions}: winning {winning_asset_id} assets={}",
                    assets_ids.join(","),
                );
                // 一个 market_resolved 覆盖窗口内全部 token(up/down);逐个结算 bought 中命中的
                // 持仓。历史 bug:旧解析读单个 `asset_id`(事件里没有该字段 → 空串),导致
                // bought.remove 永不命中、sim_pnl 始终为空 —— 现已改用 `assets_ids` 数组。
                for asset_id in &assets_ids {
                    let Some((size, price, opened_ts)) = bought.remove(asset_id) else { continue };
                    // 我们持有该 asset 的 shares:赢 = 每 share 返 $1;输 = 全损。
                    let won = winning_asset_id == *asset_id;
                    let pnl = if won {
                        size * (1.0 - price)
                    } else {
                        -size * price
                    };
                    risk.record_result(now, pnl, &cfg.strategy);
                    // 入账现金:买入已扣 size*price,结算只补赎回价值(胜 +size / 败 +0),
                    // 而非累加 pnl(否则成本被双重扣除,equity 端到端偏低)。
                    // settle_cash 以买入前余额为输入,先加回本次成本。
                    pb.cash = settle_cash(pb.cash + size * price, size, price, won);
                    let equity = pb.cash;
                    // 原子写:pnl + SETTLE 信号 + position 一次提交(失败整体回滚)。
                    // SETTLE 行与 BUY 行共用真实 condition_id(从 ctx 查,可 join);
                    // 找不到 ctx 时现金仍入账,仅跳过 db 侧写(理论上不发生)。
                    let write_res = store.transaction(|conn| {
                        Store::record_pnl_conn(conn, now, pnl, equity)?;
                        match asset_to_ctx.get(asset_id) {
                            Some((cond, _, side)) => {
                                let status = if pnl >= 0.0 { "WON" } else { "LOST" };
                                Store::record_signal_conn(conn, now, cond, asset_id, "SETTLE", price, 0.0, 0.0,
                                                          status, &format!("pnl={pnl:.2}"))?;
                                Store::upsert_position_conn(conn, cond, asset_id, side, size, price,
                                                            status, opened_ts, now)?;
                                tracing::info!("settle {cond} status={status} pnl={pnl:.2} cash={equity:.2}");
                            }
                            None => tracing::warn!(
                                "settle {asset_id}: no ctx; cash credited={equity:.2}, position not written"
                            ),
                        }
                        Ok(())
                    });
                    if let Err(e) = write_res {
                        tracing::warn!("settle writes failed (rolled back): {e}");
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 测试用 WindowState 构造器。
    fn ws(start: i64, reference_price: Option<f64>, bought: bool) -> WindowState {
        WindowState {
            underlying: "btc".into(),
            minutes: 5,
            start_ts: start,
            end_ts: start + 300,
            reference_price,
            bought,
            buy_side: if bought { Some("up".into()) } else { None },
            max_size: 250.0,
        }
    }

    #[test]
    fn roll_assets_adds_new_and_drops_stale_preserving_overlap() {
        // 旧窗口:up1/down1(两窗共存)+ stale_only(仅旧);新窗口:up1/down1(共存)+ up2/down2(新增)。
        let old = HashMap::from([
            ("up1".into(), ("cond_old".to_string(), ws(100, Some(0.5), true), "up".to_string())),
            ("down1".into(), ("cond_old".to_string(), ws(100, Some(0.5), false), "down".to_string())),
            ("stale_only".into(), ("cond_stale".to_string(), ws(100, None, false), "up".to_string())),
        ]);
        let new = HashMap::from([
            ("up1".into(), ("cond_new".to_string(), ws(400, None, false), "up".to_string())),
            ("down1".into(), ("cond_new".to_string(), ws(400, None, false), "down".to_string())),
            ("up2".into(), ("cond_new2".to_string(), ws(400, None, false), "up".to_string())),
            ("down2".into(), ("cond_new2".to_string(), ws(400, None, false), "down".to_string())),
        ]);
        let (merged, new_assets, stale_assets) = roll_assets(&old, new);
        // 新窗口 4 个 asset 都在;stale_only 被剔除。
        assert!(merged.contains_key("up1") && merged.contains_key("down1"));
        assert!(merged.contains_key("up2") && merged.contains_key("down2"));
        assert!(!merged.contains_key("stale_only"));
        // 共有的 up1 保留旧 ctx:基准价与 bought 状态不丢。
        assert_eq!(merged["up1"].1.reference_price, Some(0.5));
        assert!(merged["up1"].1.bought);
        // 新增 = up2/down2;退订 = stale_only。
        let mut new_sorted = new_assets.clone();
        new_sorted.sort();
        assert_eq!(new_sorted, vec!["down2", "up2"]);
        let mut stale_sorted = stale_assets.clone();
        stale_sorted.sort();
        assert_eq!(stale_sorted, vec!["stale_only"]);
    }

    #[test]
    fn roll_assets_empty_new_window_keeps_nothing_and_subscribes_nothing_new() {
        // 新窗口发现为空(空 HashMap)时:merged 为空、无新增、全部旧 asset 被判 stale。
        // 该分支由 roll_window 前置的 `new_ctx.is_empty()` 拦截,不会真正走到退订。
        let old = HashMap::from([("up1".into(), ("c".to_string(), ws(100, None, false), "up".to_string()))]);
        let (merged, new_assets, stale_assets) = roll_assets(&old, HashMap::new());
        assert!(merged.is_empty());
        assert!(new_assets.is_empty());
        assert_eq!(stale_assets, vec!["up1"]);
    }

    #[test]
    fn should_retain_keeps_within_settlement_lag() {
        // 结算窗未过(闭区间)→ 保留。保留不再要求 bought:未买入的旧窗口资产也要留着
        // 等 post-end 0.99 favorite,已买入的等 market_resolved 入账。
        assert!(should_retain(60, 60, 95));   // now == end_ts
        assert!(should_retain(154, 60, 95));  // 窗内
        assert!(should_retain(155, 60, 95));  // now == end_ts + settle_lag_s 边界
    }

    #[test]
    fn should_retain_retires_past_lag() {
        // 结算窗已过 → 退役(孤儿持仓退款 / 纯订阅退订)。
        assert!(!should_retain(156, 60, 95));
        assert!(!should_retain(1000, 60, 95));
    }

    #[test]
    fn should_retain_holds_unbought_through_lag_for_post_end_buy() {
        // 核心修复的判定层:0.99 favorite 名义结束后 +22..+92s 出现(中位 +31.5s),
        // 未买入的旧窗口资产只要还在结算窗内就必须保留订阅,否则 favorite 一出现就被退订漏买。
        assert!(should_retain(60, 60, 95));    // 结束时刻
        assert!(should_retain(91, 60, 95));    // +31s(中位出现点)
        assert!(should_retain(152, 60, 95));   // +92s(实测尾点)
        assert!(!should_retain(160, 60, 95));  // +100s 已过窗 → 退订
    }

    #[test]
    fn classify_stale_retains_unsettled_within_lag_and_refunds_orphans() {
        // old_ctx:retained(end_ts=500,买过)、orphan(end_ts=400,买过)、plain(没买过)。
        // now=500, settle_lag=60:retained 结算窗到 560(未过)→ 保留;orphan 到 460(<500)→ 退款退订;plain → 退订。
        let old = HashMap::from([
            ("retained".into(), ("c1".to_string(), ws(200, Some(0.5), true), "up".to_string())),
            ("orphan".into(), ("c2".to_string(), ws(100, Some(0.5), true), "up".to_string())),
            ("plain".into(), ("c3".to_string(), ws(100, None, false), "down".to_string())),
        ]);
        let mut bought: HashMap<String, (f64, f64, i64)> = HashMap::from([
            ("retained".into(), (250.0, 0.99, 470)),
            ("orphan".into(), (100.0, 0.90, 430)),
        ]);
        let stale: Vec<String> = vec!["retained".into(), "orphan".into(), "plain".into()];
        let cls = classify_stale(&stale, &old, &mut bought, 500, 60);

        assert_eq!(cls.retained, vec!["retained"]);
        let mut to_unsub = cls.to_unsub.clone();
        to_unsub.sort();
        assert_eq!(to_unsub, vec!["orphan", "plain"]);
        // 孤儿持仓退款 = size*price = 100*0.90 = 90.0。
        assert!((cls.refund - 90.0).abs() < 1e-6);
        // orphan 已从 bought 移除,retained 仍在(等 settle 分支后续入账)。
        assert!(!bought.contains_key("orphan"));
        assert!(bought.contains_key("retained"));
    }

    #[test]
    fn classify_stale_removes_settled_assets_with_no_bought() {
        // 已结算资产(bought 已被 settle 分支移除)→ 结算窗过(now=500 > end_ts=400+60)→ 直接退订,无退款。
        let old = HashMap::from([
            ("settled".into(), ("c1".to_string(), ws(100, Some(0.5), true), "up".to_string())),
        ]);
        let mut bought: HashMap<String, (f64, f64, i64)> = HashMap::new();
        let stale: Vec<String> = vec!["settled".into()];
        let cls = classify_stale(&stale, &old, &mut bought, 500, 60);
        assert_eq!(cls.to_unsub, vec!["settled"]);
        assert!(cls.retained.is_empty());
        assert_eq!(cls.refund, 0.0);
    }

    #[test]
    fn classify_stale_retains_unbought_within_lag_for_post_end_buy() {
        // 核心修复:未买入的旧窗口资产在结算窗内**保留**(为了买名义结束后 +22..+92s 才出现的
        // 0.99 favorite),结算窗过后才退订;已买入 + 窗内保留等结算,已买入 + 窗过 = 孤儿退款。
        // ws(start) → end_ts = start + 300,三条 asset 的 end_ts 均为 300。
        let old = HashMap::from([
            ("not_bought_fav".into(), ("c1".to_string(), ws(0, Some(0.5), false), "up".to_string())),
            ("bought_fav".into(), ("c2".to_string(), ws(0, Some(0.5), true), "up".to_string())),
            ("not_bought_stale".into(), ("c3".to_string(), ws(0, None, false), "down".to_string())),
        ]);
        // now=350, settle_lag=95:窗内(end_ts+95=395)→ 全部保留,即使未买入。
        let stale: Vec<String> = vec!["not_bought_fav".into(), "bought_fav".into(), "not_bought_stale".into()];
        let mut bought: HashMap<String, (f64, f64, i64)> = HashMap::from([
            ("bought_fav".into(), (250.0, 0.99, 280)),
        ]);
        let cls = classify_stale(&stale, &old, &mut bought, 350, 95);
        let mut retained = cls.retained.clone();
        retained.sort();
        assert_eq!(retained, vec!["bought_fav", "not_bought_fav", "not_bought_stale"]);
        assert!(cls.to_unsub.is_empty());
        assert_eq!(cls.refund, 0.0);
        assert!(bought.contains_key("bought_fav"));

        // 同一批资产,now=396 已过窗(> 395)→ 未买入的退订,已买入的孤儿退款 size*price。
        let mut bought2: HashMap<String, (f64, f64, i64)> = HashMap::from([
            ("bought_fav".into(), (250.0, 0.99, 280)),
        ]);
        let cls2 = classify_stale(&stale, &old, &mut bought2, 396, 95);
        let mut to_unsub2 = cls2.to_unsub.clone();
        to_unsub2.sort();
        assert_eq!(to_unsub2, vec!["bought_fav", "not_bought_fav", "not_bought_stale"]);
        assert!(cls2.retained.is_empty());
        assert!((cls2.refund - 250.0 * 0.99).abs() < 1e-6);
        assert!(!bought2.contains_key("bought_fav"));
    }

    #[test]
    fn settle_cash_win_net_profit() {
        // 完整 roundtrip:10000 买入 100@0.99 → 9901;胜者结算(还原买入前 10000,
        // 赎回 $1/股)→ 10001 = 初始 + 0.01*size(净利 size*(1-price))。
        let mut b = PaperBroker { cash: 10000.0 };
        b.place_buy("asset", 100.0, 0.99, 1000.0).unwrap();
        let cash = settle_cash(b.cash() + 100.0 * 0.99, 100.0, 0.99, true);
        assert!((cash - (10000.0 + 0.01 * 100.0)).abs() < 1e-6);
    }

    #[test]
    fn settle_cash_loss_net_full_loss() {
        // 10000 买入 100@0.99 → 9901;败者结算(赎回 0)→ 9901 = 初始 - 0.99*size(全损)。
        let mut b = PaperBroker { cash: 10000.0 };
        b.place_buy("asset", 100.0, 0.99, 1000.0).unwrap();
        let cash = settle_cash(b.cash() + 100.0 * 0.99, 100.0, 0.99, false);
        assert!((cash - (10000.0 - 0.99 * 100.0)).abs() < 1e-6);
    }

    #[test]
    fn settle_cash_credits_redemption_not_pnl() {
        // 直接验证记账口径:胜者入账 size(赎回价值),败者入账 0 —— 而非 pnl(0.01*size / -0.99*size)。
        // 买入前 10000、买入后 9901,胜者结算应回到 10001(+100 赎回),败者保持 9901。
        let won_cash = settle_cash(10000.0, 100.0, 0.99, true);
        assert!((won_cash - 10001.0).abs() < 1e-6);
        let lost_cash = settle_cash(10000.0, 100.0, 0.99, false);
        assert!((lost_cash - 9901.0).abs() < 1e-6);
    }

    #[test]
    fn buy_then_settle_roundtrip_matches_pnl() {
        // place_buy + settle 的完整闭环:结算后现金 = 初始现金 + pnl(成本不双重扣除)。
        let mut b = PaperBroker { cash: 10000.0 };
        let f = b.place_buy("asset", 100.0, 0.99, 1000.0).unwrap();
        let pnl_win = 100.0 * (1.0 - f.price); // +1.0
        let cash_after_win = settle_cash(b.cash() + f.size * f.price, f.size, f.price, true);
        // 结算后 = 初始 + 净利(而非 初始 - 成本 + pnl,后者双重扣成本)。
        assert!((cash_after_win - (10000.0 + pnl_win)).abs() < 1e-6); // 10001.0
        // 结算阶段只入账赎回价值:现金增量 = size(而非 pnl=1)。
        assert!((cash_after_win - b.cash()).abs() - f.size < 1e-6); // 10001 - 9901 = 100
    }

    // --- 单侧守卫(per-condition):一窗只买一侧 favorite,禁止两侧同时买 ---

    #[test]
    fn condition_guard_allows_first_buy_of_a_window() {
        // 全新 condition(bought_conditions 为空)→ 放行(首次买入允许)。
        let bc: HashSet<String> = HashSet::new();
        assert!(!condition_already_bought(&bc, "cond_win_123"));
    }

    #[test]
    fn condition_guard_blocks_opposite_side_of_bought_condition() {
        // 已买入 up 后,down 侧 asset 共享同一 condition_id → 必须拦截。
        // 这正是历史实盘事故的路径:pre-end 买 down 后,post-end 盘口 favorite 翻到 up,
        // 旧逻辑(w.bought 按 asset 独立)放行了第二侧,双侧持仓必亏。
        let mut bc: HashSet<String> = HashSet::new();
        bc.insert("cond_123".into());
        assert!(condition_already_bought(&bc, "cond_123"));
    }

    #[test]
    fn condition_guard_allows_different_condition() {
        // 同一 underlying 相邻窗口是不同 condition_id → 互不阻塞,均可各自买入。
        let mut bc: HashSet<String> = HashSet::new();
        bc.insert("cond_123".into());
        assert!(!condition_already_bought(&bc, "cond_456"));
    }

    // --- 数据新鲜度看门狗(audit P1 "data freshness 门控")判定层 ---
    // 判定是纯函数(判定放 loop 内,重连/门控的接线靠实盘冒烟验证,见 watchdog-report)。

    #[test]
    fn feed_stale_boundaries() {
        // 边界:恰好等于 timeout 不算 stale(允许整秒静默);超过才 stale;以下为 fresh。
        assert!(!feed_stale(120, 0, 120));   // now - last == timeout:边界,不算 stale
        assert!(!feed_stale(119, 0, 120));   // 差 1s:fresh
        assert!(feed_stale(121, 0, 120));    // 超过 1s:stale → 触发强制重连
        // last_book_ts 在未来(时钟异常)→ 不 stale,避免重连风暴。
        assert!(!feed_stale(100, 200, 120));
    }

    #[test]
    fn prices_stale_boundaries() {
        // 与 feed_stale 同语义:恰好等于 timeout 不算 stale;超过才跳过 pre-end 买盘。
        assert!(!prices_stale(180, 0, 180)); // 边界,不算 stale
        assert!(!prices_stale(179, 0, 180)); // fresh
        assert!(prices_stale(181, 0, 180));  // stale
        assert!(!prices_stale(100, 300, 180)); // last 在未来 → 不 stale
    }

    #[test]
    fn price_state_starts_stale_until_first_update() {
        // 启动即 stale:last_updated=0,任何正常 now 都判定 prices stale,直到 RTDS 首条写入。
        // 语义:RTDS 从未确认过行情前,pre-end 双信号买盘不应放行。
        let st = PriceState::new();
        assert_eq!(st.last_updated, 0);
        assert!(prices_stale(now_ts(), st.last_updated, STALE_PRICE_TIMEOUT));
    }
}

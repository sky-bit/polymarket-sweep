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
mod direction;
mod engine;
mod market_state;
mod rules;
mod signal;
mod store;
mod twap;
mod comeback;
mod comeback_shadow;
mod recorder;
mod matrix;
mod orderflow;
mod fourh;
mod hongmeng;
mod binance;
mod indicator;
mod ws;

use anyhow::Result;
use broker::{paper::PaperBroker, AnyBroker, Broker, GtcResult};
use config::{Config, Strategy};
use direction::{assess as assess_direction, Direction, DirectionInput};
use market_state::{parse_window, symbol_for, WindowState};
use rules::{GateResult, RiskState};
use signal::{buy_signal_inputs, compute_signal, entry_gate, SignalDecision};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use store::{
    ComebackObservation, ComebackShadowDecision, Fill, Store, StrategyShadowDecision,
    StrategyShadowObservation,
};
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

/// P0-01: 孤儿持仓结算恢复的 CLOB 解析超时。超时(或网络/解析失败)时回退到
/// 当前盲退款(退回成本),不等死阻塞窗口滚动 —— 孤儿是少数、每窗最多几个。
const ORPHAN_RESOLVE_TIMEOUT_S: u64 = 5;

/// P0-04: kill-switch 停止文件路径(相对当前工作目录)。文件存在 → 优雅停机:
/// 日志 KILL SWITCH、最后保存一次 risk 快照、退出。
const STOP_FILE: &str = "STOP";

// --- 未成交窗口的漏单原因(看板 miss 统计) ---
// 沿买入路径在拦截点把具体原因写入 WindowState.miss_reason;退役时由 classify_stale
// 落库。`pick_miss_reason` 按"最具体优先"保留:同一窗口可能先后因多种原因不能买入
// (如先"盘口未到0.99"后"链上方向不符"),只记最能定位根因的那一个,已设的更具体原因
// 不被后续较笼统原因降级。
/// 盘口到价但 favorite 未达 price_min 下界(含空盘口:无 best_ask 可买)。
const MR_BOOK_FLOOR: &str = "盘口未到0.99";
/// 参考价在开盘后 REF_MAX_LAG_S 内未捕获(启动过晚 / 首包迟到,错过开盘)。
const MR_REF_NOT_CAPTURED: &str = "基准价未捕获";
/// pre-end 无 Chainlink 价格(underlying 未被 RTDS 覆盖)。
const MR_NO_FEED: &str = "无行情源";
/// pre-end Chainlink 方向与盘口 favorite 相反(双信号不一致)。
const MR_CHAINLINK_CONTRADICT: &str = "链上方向不符";
/// RiskState 门拒绝(日回撤硬停 / 亏损冷却)。
const MR_RISK_BLOCKED: &str = "风控拦截(日停/冷却)";
/// 退役时从未收到任何盘口事件(可能断连)——默认原因。
const MR_NO_BOOK: &str = "无盘口数据(可能断连)";
/// TWAP 翻转预警门拦截:book 到价但 30s/60s TWAP 趋势已朝 favorite 反方向漂移。
const MR_TWAP_FLIP: &str = "TWAP翻盘预警";
/// TWAP 服务不可达 / 无数据(fail-closed:无法确认趋势即跳过)。
const MR_TWAP_UNAVAILABLE: &str = "TWAP服务不可用";

/// 漏单原因的特定性等级(数值越大越具体)。作为 `pick_miss_reason` 的覆盖依据:
/// 越具体 = 越接近"本可成交"的拦截点 → 对看板越可行动。排序:
///   风控拦截 > 链上方向不符 > 盘口未到0.99 > 基准价未捕获 > 无行情源 > 无盘口数据(默认)
fn miss_reason_rank(reason: &str) -> u8 {
    match reason {
        // TWAP 翻盘预警与风控拦截同属"本可成交"的拦截点 → 最具体一档。
        MR_TWAP_FLIP => 6,
        MR_RISK_BLOCKED => 6,
        MR_CHAINLINK_CONTRADICT => 5,
        MR_BOOK_FLOOR => 4,
        MR_REF_NOT_CAPTURED => 3,
        MR_NO_FEED => 2,
        MR_TWAP_UNAVAILABLE => 2,
        MR_NO_BOOK => 1,
        _ => 0, // 未知原因视为最不具体
    }
}

/// 纯函数:决定是否用 `new` 覆盖当前漏单原因(优先级见 `miss_reason_rank`)。
/// 返回 `Some` 表示应更新为 `new`,`None` 表示保留当前(不降级)。
/// 规则:首次赋值(`current=None`)必设;仅当 `new` 比当前**更具体**(rank 更高)时覆盖,
/// 同级或更笼统的原因不覆盖 → 保证已记录的原因只升不降。
fn pick_miss_reason(current: Option<&str>, new: &str) -> Option<String> {
    match current {
        None => Some(new.to_string()),
        Some(c) if miss_reason_rank(new) > miss_reason_rank(c) => Some(new.to_string()),
        Some(_) => None,
    }
}

/// 沿买入路径记录漏单原因:按 `pick_miss_reason` 的优先级更新 `asset_to_ctx` 中该 asset
/// 窗口的 `miss_reason`(map 内就地改,无需额外写回)。已成交窗口由 buy 分支显式清 None。
fn set_miss_reason(
    asset_to_ctx: &mut HashMap<String, (String, WindowState, String)>,
    asset_id: &str,
    reason: &str,
) {
    if let Some((_, w, _)) = asset_to_ctx.get_mut(asset_id) {
        if let Some(new) = pick_miss_reason(w.miss_reason.as_deref(), reason) {
            w.miss_reason = Some(new);
        }
    }
}

pub fn now_ts() -> i64 {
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
pub fn settle_cash(cash: f64, size: f64, price: f64, won: bool) -> f64 {
    if won {
        cash + size * (1.0 - price)
    } else {
        cash - size * price
    }
}

/// 从 sim_fills.side 列(如 "CMA_T2" / "CMCBS_T1" / "A" / "SWEEP")提取 matrix marker 前缀。
/// 用于重启恢复:把 side 前缀映射回 TriggerState 的 marker 位(CMA/CMAS/CMCB/CMCE/CMCBS/CMCES)。
/// 非 CM 前缀(sweep 路径 "A"/恢复兜底)→ "CMA" 占位(仅影响 matrix 幂等位,默认即不重复)。
/// T7 会扩展 store.rs 返回精确 marker;此函数是 main.rs 侧的适配层。
fn marker_prefix(side: &str) -> &str {
    // 优先匹配长前缀。CMSO/CMXR 必须在 CMA/CMB 等短前缀前(虽不冲突,但保持一致性)。
    for m in ["CMCBS", "CMCES", "CMAS", "CMCB", "CMCE", "CMSO", "CMXR", "CMA", "CMD",
              "CMDSO", "CMDXR", "CMDA", "CMDAS", "CMDB", "CMDE", "CMDBS", "CMDES",
              "DSDSO", "DSDXR", "DSDA", "DSDAS", "DSDB", "DSDE", "DSDBS", "DSDES",
              "CDSO", "CDXR", "CDB", "CDE",
              "T4B", "T4E", "T4S", "T4X", "F4B", "F4E", "F4S", "F4X"] {
        if side.starts_with(m) {
            return m;
        }
    }
    "CMCB"
}

/// 策略 D 反向单 marker(每路独立)。
const REVERSE_MARKERS: [&str; 6] = ["CMDB", "CMDE", "CMDBS", "CMDES", "CMDSO", "CMDXR"];

/// 原 comeback marker -> 反向 marker。兜底返回 CMDB。
fn reverse_marker(marker: &str) -> &'static str {
    match marker {
        "CMCB" => "CMDB", "CMCE" => "CMDE",
        "CMCBS" => "CMDBS", "CMCES" => "CMDES",
        "CMSO" => "CMDSO", "CMXR" => "CMDXR",
        _ => "CMDB",
    }
}

/// 策略 D down 顺势 marker(每路独立)。
const DSD_MARKERS: [&str; 6] = ["DSDB", "DSDE", "DSDBS", "DSDES", "DSDSO", "DSDXR"];

/// 原 comeback marker -> down 顺势 marker。兜底返回 DSDB。
fn dsd_marker(marker: &str) -> &'static str {
    match marker {
        "CMCB" => "DSDB", "CMCE" => "DSDE",
        "CMCBS" => "DSDBS", "CMCES" => "DSDES",
        "CMSO" => "DSDSO", "CMXR" => "DSDXR",
        _ => "DSDB",
    }
}

/// comeback down 路(午盘/深夜买 down 深跌反弹,按时段选方向):品种专属 marker。
/// 前缀 CD 与 CM(up)/CMD(策略D)/DSD(顺势)/REV 都不冲突。
const DOWN_COMEBACK_MARKERS: [&str; 4] = ["CDB", "CDE", "CDSO", "CDXR"];

/// 品种 -> comeback down marker。兜底 CDB。
fn down_marker(underlying: &str) -> &'static str {
    match underlying {
        "btc" => "CDB", "eth" => "CDE",
        "sol" => "CDSO", "xrp" => "CDXR",
        _ => "CDB",
    }
}

/// ET 小时(美东;8 月夏令时按 UTC-4 简化)。用于 comeback 按时段选方向:
/// 早盘 06-09ET 买 up,午盘 12-18ET 买 down(00-06ET 全停)。
fn et_hour(now: i64) -> i64 {
    ((now / 3600 - 4) % 24 + 24) % 24
}

/// 把持仓 tag / sim_positions.side 统一映射到 sim_pnl.strategy 与 signals.side 用的裸 marker。
///
/// 用于三处结算/恢复路径,消除历史重复与遗漏(orphan settle 曾漏认 CD*、恢复路径曾漏认 CD 前缀):
///   - 正常 settle(`MarketResolved` per-position 循环)
///   - 孤儿结算(`settle_orphan_commit`)
///   - 重启恢复(`recover_session` 的 tag 推导)
///
/// 认得 ALL_MARKERS(CM*)+ REVERSE_MARKERS(CMD*)+ DSD_MARKERS + DOWN_COMEBACK_MARKERS(CD*)
/// + REV/REVM;sweep 路径 tag=="A" -> "SWEEP";其余未知 -> "CMA"(恢复兜底,与旧行为一致)。
fn position_marker(tag: &str) -> &'static str {
    match tag {
        "CMCB" => "CMCB", "CMCE" => "CMCE", "CMCBS" => "CMCBS", "CMCES" => "CMCES",
        "CMSO" => "CMSO", "CMXR" => "CMXR",
        "CMDB" => "CMDB", "CMDE" => "CMDE", "CMDBS" => "CMDBS", "CMDES" => "CMDES",
        "CMDSO" => "CMDSO", "CMDXR" => "CMDXR",
        "DSDB" => "DSDB", "DSDE" => "DSDE", "DSDBS" => "DSDBS", "DSDES" => "DSDES",
        "DSDSO" => "DSDSO", "DSDXR" => "DSDXR",
        "CDB" => "CDB", "CDE" => "CDE", "CDSO" => "CDSO", "CDXR" => "CDXR",
                "T4B" => "T4B", "T4E" => "T4E", "T4S" => "T4S", "T4X" => "T4X",
        "F4B" => "F4B", "F4E" => "F4E", "F4S" => "F4S", "F4X" => "F4X",
        "A" => "SWEEP",
        _ => "CMA",
    }
}

/// 策略 D 买 down 通用 helper(顺势 DSDA.. 和 连胜中断 CMDA.. 共用)。
/// place_buy_stake 统一 paper/sidecar 语义(Paper 内部 shares=stake/price=(shares*ask)/ask=shares 股;
/// Sidecar 下 shares*ask USDC 市价单)。≥5 股约束:深度不足 <5 → 撤单回滚。
async fn sd_buy_down(
    pb: &mut AnyBroker,
    store: &mut Store,
    now: i64,
    asset_id: &str,
    cond: &str,
    underlying: &str,
    minutes: i64,
    ask: f64,
    cum_bid: f64,
    cum_ask: f64,
    available: f64,
    end_ts: i64,
    marker: &str,   // 反向/顺势 marker(CMDA/DSDA...)
    shares: f64,
    outcome: &str,
    cmd_trig: &mut HashSet<(i64, String, String)>,
    bought: &mut HashMap<String, Positions>,
    active: u32,
) {
    let stake_usdc = shares * ask;
    match pb.place_buy_stake(asset_id, cond, stake_usdc, ask, available).await {
        Ok(f) => {
            if f.size < 5.0 {
                pb.set_cash(pb.cash() + f.size * f.price);
                let _ = Store::record_signal_conn(
                    &store.conn, now, cond, asset_id, marker,
                    f.price, cum_bid, cum_ask,
                    "CMD_SKIP", &format!("成交{:.0}股<5(深度不足)", f.size),
                    underlying, minutes,
                );
            } else {
                let fill = Fill {
                    ts: f.ts, condition_id: cond.to_string(), asset: asset_id.to_string(),
                    side: marker.to_string(), size: f.size, price: f.price,
                    outcome: outcome.to_string(), window_end_ts: end_ts,
                    underlying: underlying.to_string(), minutes,
                };
                match store.transaction(|conn| {
                    Store::insert_fill_conn(conn, &fill)?;
                    Store::upsert_position_conn(conn, cond, asset_id, marker,
                                                f.size, f.price, "OPEN", f.ts, 0)?;
                    Ok(())
                }) {
                    Ok(()) => {
                        cmd_trig.insert((end_ts, underlying.to_string(), marker.to_string()));
                        bought.entry(asset_id.to_string())
                            .or_insert_with(Vec::new)
                            .push((f.size, f.price, f.ts, marker.to_string()));
                        tracing::info!(
                            "strategy_d {} BUY down {:.2}sh@{:.3} {} end={} win_left={} cash={:.2}",
                            marker, f.size, f.price, underlying, end_ts, active, pb.cash(),
                        );
                    }
                    // H3:事务失败 → 退回已扣现金。
                    Err(e) => {
                        pb.set_cash(pb.cash() + f.size * f.price);
                        tracing::warn!("strategy_d {} buy writes failed (rolled back, cash refunded): {e}", marker);
                    }
                }
            }
        }
        Err(e) => {
            tracing::warn!("strategy_d {} place_buy failed: {e}", marker);
            let _ = Store::record_signal_conn(
                &store.conn, now, cond, asset_id, marker,
                ask, cum_bid, cum_ask, "CMD_SKIP", "place_buy失败", underlying, minutes,
            );
        }
    }
}

/// 多路持仓:同一 asset 可能被 6 路 marker 各买一笔(Vec),每笔带 marker 标签。
/// (size, price, opened_ts, marker) —— marker="CMA"/"CMAS"/"CMCB"/"CMCE"/"CMCBS"/"CMCES",
/// 或 "A"(sweep 路径/恢复兜底)。tag 是运行时 String(matrix marker 非 'static)。
type Positions = Vec<(f64, f64, i64, String)>;

/// 从 CLOB `/markets/{condition_id}`(或 gamma)响应中解析获胜 token id(纯函数)。
/// `tokens_json` 是响应体 JSON;`outcomes` 是市场结果名数组(["Up","Down"]),用作
/// outcomePrices 对齐时的交叉参照。兼容两种实测响应形态:
///   - CLOB markets: `{"tokens":[{token_id, outcome, winner: bool}, ...]}`
///     —— 结算后 winner=true 的那枚即胜者;也兼容每 token 标量 `outcomePrices`("1"/"0")。
///   - gamma slug: 市场级 `clobTokenIds` + `outcomePrices`(JSON 数组字符串,
///     与 outcomes 索引对齐)—— 取价格最大(≈1)的索引对应的 token id。
/// 未解析(无 winner / 价格 0.5 持平)/ 解析失败 → None(调用方回退退款)。
fn resolution_winner(tokens_json: &str, outcomes: &[String]) -> Option<String> {
    use serde_json::Value;
    let v: Value = serde_json::from_str(tokens_json).ok()?;
    let tokens: Vec<Value> = v.get("tokens").and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    // 1) 每 token 显式信号:winner 布尔 = true,或标量 outcomePrices > 0.5。
    //    用 if-let 跳过畸形 token(缺 token_id / 非字符串)—— 单枚畸形不能中止整场搜索
    //    (另一枚可能携带 winner:true);无有效 id 的 token 无法作为胜者返回。
    for t in &tokens {
        let Some(tid) = t.get("token_id").or_else(|| t.get("tokenId")).and_then(Value::as_str) else {
            continue;
        };
        if t.get("winner").and_then(Value::as_bool) == Some(true) {
            return Some(tid.to_string());
        }
        if let Some(p) = t.get("outcomePrices").and_then(Value::as_str)
            .and_then(|s| s.trim().parse::<f64>().ok())
        {
            if p > 0.5 {
                return Some(tid.to_string());
            }
        }
    }

    // 2) gamma 形态:市场级 outcomePrices + clobTokenIds(JSON 数组字符串,索引对齐)。
    let prices_arr: Vec<String> = v.get("outcomePrices").and_then(Value::as_str)
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default();
    let ids_arr: Vec<String> = v.get("clobTokenIds").and_then(Value::as_str)
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default();
    if !prices_arr.is_empty() && prices_arr.len() == ids_arr.len() {
        if let Some((wi, wp)) = max_price_index(&prices_arr) {
            if wp > 0.5 {
                return ids_arr.get(wi).cloned();
            }
        }
    }

    // 3) outcome 名交叉参照:token 携带 outcome 名,价格数组与 `outcomes` 索引对齐。
    if !prices_arr.is_empty() && prices_arr.len() == outcomes.len() {
        if let Some((wi, wp)) = max_price_index(&prices_arr) {
            if wp > 0.5 {
                let want = outcomes.get(wi)?;
                for t in &tokens {
                    if t.get("outcome").and_then(Value::as_str) == Some(want.as_str()) {
                        return t.get("token_id").or_else(|| t.get("tokenId"))?.as_str().map(String::from);
                    }
                }
            }
        }
    }
    None
}

/// 返回价格数组中价格最大项的 (索引, 价格);空数组返回 None。
fn max_price_index(prices: &[String]) -> Option<(usize, f64)> {
    prices
        .iter()
        .enumerate()
        .filter_map(|(i, s)| s.trim().parse::<f64>().ok().map(|p| (i, p)))
        .max_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal))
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

/// P0-03: 重启恢复的 OPEN 持仓是否仍在可结算窗内(纯函数)。`end_ts<=0`(无法从
/// fill 推导出窗口结束)→ 无法判定,保守返回 false(调用方按孤儿处理,解析/退款关闭)。
fn position_still_settleable(now: i64, end_ts: i64, settle_lag_s: i64) -> bool {
    end_ts > 0 && now <= end_ts + settle_lag_s
}

/// P0-04: kill-switch 停止文件检测(纯函数)。`STOP` 文件存在 → true,主循环优雅停机。
fn stop_requested(stop_path: &str) -> bool {
    std::path::Path::new(stop_path).exists()
}

/// 孤儿持仓:结算窗已过仍未收到 market_resolved 的持仓。P0-01 起不再盲目退款,
/// 而是尝试经 CLOB 解析真实结果(赢 +size / 输 +0),失败才回退退款(size*price)。
/// `underlying`/`minutes` 供 SETTLE 信号行落产品维度(看板归集)。
#[derive(Debug, Clone)]
struct OrphanPosition {
    asset: String,
    condition_id: String,
    side: String,
    size: f64,
    price: f64,
    opened_ts: i64,
    end_ts: i64,
    underlying: String,
    minutes: i64,
    strategy: String,
}

/// 滚动时 stale 旧窗口资产的分类结果。
struct RollStaleClass {
    /// 需退订并移出 ctx 的资产:结算窗已过且无持仓 / 已结算(bought 已被 settle 分支移除)/ 孤儿持仓。
    to_unsub: Vec<String>,
    /// 仍在结算窗内(`now <= end_ts + settle_lag_s`)→ 保留订阅与 ctx:
    /// 未买入的继续接收盘口以买入 post-end 0.99 favorite,已买入的继续收 market_resolved。
    retained: Vec<String>,
    /// 孤儿持仓明细(P0-01):调用方(roll_window)对每个孤儿解析真实结果入账。
    orphans: Vec<OrphanPosition>,
    /// 孤儿持仓的退款总额 = Σ size*price(纯逻辑层的**回退**口径,供测试断言;调用方
    /// 不再直接 `cash += refund`,改走 orphans 的按结果入账,失败才用回退值)。
    refund: f64,
    /// 从未买入且已退役(结算窗已过)的窗口,按 (window_start_ts, underlying, minutes) 去重。
    /// 元组:(start_ts, underlying, minutes, reason, max_ask, fav_side, post_end)。
    /// reason 是窗口累计的具体漏单原因;max_ask 是 favorite 峰值卖价(离 0.99 多近);
    /// fav_side 是 favorite 方向;post_end 是否结算滞后窗(名义收盘后)。看板据此统计漏单。
    missed: Vec<(i64, String, i64, String, f64, String, bool)>,
}

/// 对 stale 资产按结算窗分类(纯逻辑,便于单测):
///   - `now <= end_ts + settle_lag_s` → 保留(无论 bought 与否:未买入等 post-end favorite,
///     已买入等 market_resolved 入账);
///   - 结算窗已过:有 bought(孤儿)→ 移出 bought、计入退款、退订;无 bought → 直接退订。
/// 副作用仅在 `bought` 上:移除被判为孤儿的持仓条目(保留/退订的都不动)。
fn classify_stale(
    stale_assets: &[String],
    old_ctx: &HashMap<String, (String, WindowState, String)>,
    bought: &mut HashMap<String, Positions>,
    now: i64,
    settle_lag_s: i64,
) -> RollStaleClass {
    let mut to_unsub = Vec::new();
    let mut retained = Vec::new();
    let mut orphans = Vec::new();
    let mut refund = 0.0;
    let mut missed: Vec<(i64, String, i64, String, f64, String, bool)> = Vec::new();
    for a in stale_assets {
        let end_ts = old_ctx.get(a).map(|(_, w, _)| w.end_ts).unwrap_or(0);
        if should_retain(now, end_ts, settle_lag_s) {
            retained.push(a.clone());
            match bought.get(a) {
                Some(positions) if !positions.is_empty() => {
                    for (size, price, opened_ts, tag) in positions {
                        tracing::info!(
                            "roll: retaining un-settled position {a} [{tag}] size={size} price={price:.3} opened_ts={opened_ts} end_ts={end_ts} (settle-window open until {})",
                            end_ts + settle_lag_s,
                        );
                    }
                }
                _ => tracing::info!(
                    "roll: retaining old-window asset {a} without position (settle-window open until {}; waiting for post-end favorite)",
                    end_ts + settle_lag_s,
                ),
            }
            continue;
        }
        match bought.remove(a) {
            Some(positions) if !positions.is_empty() => {
                for (size, price, _opened_ts, _tag) in &positions {
                    refund += size * price;
                }
                to_unsub.push(a.clone());
                // P0-01: 记录孤儿明细供调用方解析真实结果;`end_ts` 一并带上供日志/恢复判定。
                // 双策略:Vec 中每个持仓独立结算(各自 strategy 标签)。
                if let Some((cond, w, side)) = old_ctx.get(a) {
                    for (size, price, opened_ts, tag) in &positions {
                        orphans.push(OrphanPosition {
                            asset: a.clone(),
                            condition_id: cond.clone(),
                            side: side.clone(),
                            size: *size,
                            price: *price,
                            opened_ts: *opened_ts,
                            end_ts: w.end_ts,
                            underlying: w.underlying.clone(),
                            minutes: w.minutes,
                            strategy: tag.clone(),
                        });
                    }
                }
                tracing::warn!(
                    "roll: settlement window expired for orphaned asset {a} ({} position(s)) end_ts={end_ts}; recovering real outcome",
                    positions.len(),
                );
            }
            _ => {
                to_unsub.push(a.clone());
                // 未成交窗口记录(看板漏单统计):`w.bought` 为 false 说明该资产从未买入(已结算
                // 资产 w.bought 仍为 true,不会被误记)。up/down 两 asset 共享同一窗口,按
                // (start_ts, underlying) 去重,一窗一行;已存在时保留更具体的原因(不降级)。
                if let Some((_, w, _)) = old_ctx.get(a) {
                    if !w.bought {
                        let key = (w.start_ts, w.underlying.clone(), w.minutes);
                        // 漏单原因:买路径累计的具体原因;从未收到盘口(未写入任何原因)→ 默认断连。
                        let reason = w.miss_reason.clone().unwrap_or_else(|| MR_NO_BOOK.to_string());
                        // 未成交详情:峰值卖价 / favorite 方向 / 是否结算滞后窗(post-end)。
                        let max_ask = w.peak_ask;
                        let side = w.fav_side.clone().unwrap_or_default();
                        let post_end = now > w.end_ts;
                        match missed.iter_mut().find(|(s, u, m, _, _, _, _)| *s == key.0 && *u == key.1 && *m == key.2) {
                            Some(existing) => {
                                if let Some(new) = pick_miss_reason(Some(&existing.3), &reason) {
                                    existing.3 = new;
                                }
                                if max_ask > existing.4 { existing.4 = max_ask; }
                                if existing.5.is_empty() { existing.5 = side.clone(); }
                            }
                            None => missed.push((w.start_ts, w.underlying.clone(), w.minutes, reason,
                                                max_ask, side, post_end)),
                        }
                    }
                }
                tracing::debug!("roll: removing stale subscription {a} (settle-window expired, no position)");
            }
        }
    }
    RollStaleClass { to_unsub, retained, orphans, refund, missed }
}

/// 经 CLOB `/markets/{condition_id}` 解析指定 condition 的获胜 token id(带 5s 超时)。
/// 超时 / 网络错误 / 解析不出获胜者(未结算、0.5 持平)→ None,调用方回退退款。
async fn fetch_resolution_winner(condition_id: &str) -> Option<String> {
    let url = format!("https://clob.polymarket.com/markets/{condition_id}");
    let body = tokio::time::timeout(
        Duration::from_secs(ORPHAN_RESOLVE_TIMEOUT_S),
        async {
            let resp = reqwest::get(&url).await.ok()?;
            resp.text().await.ok()
        },
    )
    .await
    .ok()??;
    resolution_winner(&body, &["Up".into(), "Down".into()])
}

/// 解析指定 condition 的获胜**方向**("Up"/"Down")。hongmeng 孤儿结算用:同 fetch_resolution_winner
/// 请求形态,但返回 outcome 名而非 token id(红盟方向是 Yes/No,需要 Up/Down)。
/// 失败 / 未结算(无 winner 标志) → None,调用方回退退款。
async fn fetch_resolution_direction(condition_id: &str) -> Option<String> {
    let url = format!("https://clob.polymarket.com/markets/{condition_id}");
    let body = tokio::time::timeout(
        Duration::from_secs(ORPHAN_RESOLVE_TIMEOUT_S),
        async {
            let resp = reqwest::get(&url).await.ok()?;
            resp.text().await.ok()
        },
    )
    .await
    .ok()??;
    let v: serde_json::Value = serde_json::from_str(&body).ok()?;
    let tokens = v.get("tokens")?.as_array()?;
    for t in tokens {
        if t.get("winner").and_then(|w| w.as_bool()) == Some(true) {
            if let Some(outcome) = t.get("outcome").and_then(|o| o.as_str()) {
                return Some(outcome.to_string());
            }
        }
    }
    None
}

/// 结算前核对 GTC 挂单(2026-08-11 方案 B):带 order_id 的 OPEN 挂单查 executor 状态,
/// 真实成交(FILLED)→ 留 OPEN 进 settle;未成交/查询失败 → 取消挂单 + 标记 CANCELLED
/// (PnL=0,不计入结算/日停,防幻影结算)。paper 无挂单(place_buy_gtc 恒 Filled)→ no-op。
async fn reconcile_hongmeng_pending(
    store: &mut Store,
    hm_pb: &mut AnyBroker,
    window_end: i64,
    underlying: &str,
) -> Result<()> {
    let pend = store.pending_hongmeng_trades(window_end, underlying)?;
    if pend.is_empty() {
        return Ok(());
    }
    for (id, order_id) in pend {
        match hm_pb.get_order_status(&order_id).await {
            Ok(Some(s)) if s.status == "FILLED" => {
                // 挂单真实成交:更新为实际成交数据(部分成交/成交价≠限价时 settle 才准确)。
                // **成本不再在此扣**(2026-08-11 修复双扣 bug):settle_hongmeng_window 的 realized
                // 已是净 PnL —— WON=shares×(1-entry) 含成本、LOST=-bet 即成本。reconcile 再扣
                // 会与 settle 双扣,导致 lost resting 单 cash 虚扣一倍(实测 cash 走到 -$17.83)。
                // 取盈利(live 中途卖出)路径有自己的成本处理(place_sell + trade_order_id 判定)。
                if s.filled_size > 0.0 {
                    store.update_hongmeng_fill(id, s.avg_price, s.filled_size * s.avg_price, s.filled_size)?;
                }
                tracing::info!("hongmeng pending {order_id} filled {:.2}sh@{:.3}",
                    s.filled_size, s.avg_price);
            }
            _ => {
                // 未成交/查询失败/未知 → 取消挂单 + 标记 CANCELLED(不计 PnL/现金)。
                if let Err(e) = hm_pb.cancel_order(&order_id).await {
                    tracing::warn!("hongmeng pending {order_id} cancel failed at settle: {e}");
                } else {
                    tracing::info!("hongmeng pending {order_id} unfilled at settle; cancelled");
                }
                store.cancel_hongmeng_trade(id)?;
            }
        }
    }
    Ok(())
}

/// hongmeng 孤儿结算:引擎错过 MarketResolved(重启/断连)时,窗口不会触发 settle_hongmeng_window,
/// 成交卡 OPEN。启动时扫描过期窗口:有 condition 则 CLOB 解析真实方向补结算(WON/LOST),
/// 解析失败 → REFUND 退回成本(PnL=0)。hm_pb.cash 一并回补(与 settle_orphan 同口径)。
async fn settle_hongmeng_orphans(
    store: &mut Store,
    hm_pb: &mut AnyBroker,
    now: i64,
) -> Result<()> {
    // 窗口结算 lag 300s:end_ts 后 5min 仍未结算视为孤儿(5m 市场 settle-window)。
    let orphans = store.stale_hongmeng_trades(now - 300)?;
    if orphans.is_empty() {
        return Ok(());
    }
    tracing::info!(
        "hongmeng orphan settle: {} stale window(s) with OPEN trades",
        orphans.len()
    );
    let mut total_realized = 0.0;
    for (we, underlying, trades) in orphans {
        // 优先用成交自带的 condition_id(精确,hongmeng 独立下单的窗口也有);为空回退 sim_fills。
        // trade 元组第 7 项是 condition_id(旧成交为空,新成交插入时写入)。
        let cond = trades
            .iter()
            .find(|t| !t.6.is_empty())
            .map(|t| t.6.clone())
            .or(store.condition_for_window(&underlying, we)?);
        let direction = match &cond {
            Some(c) => fetch_resolution_direction(c).await,
            None => None,
        };
        match direction {
            Some(d) => {
                let winner_side = if d == "Up" { "Yes" } else { "No" };
                // 结算前核对 GTC 挂单:未成交 → 取消 + CANCELLED,防幻影结算。
                if let Err(e) = reconcile_hongmeng_pending(store, hm_pb, we, &underlying).await {
                    tracing::warn!("hongmeng reconcile pending {underlying} {we} failed: {e}");
                }
                match store.settle_hongmeng_window(we, &underlying, winner_side) {
                    Ok((sn, realized)) => {
                        if let Err(e) = store.label_strategy_shadow_window(
                            "hongmeng_", &underlying, we, winner_side, now,
                        ) {
                            tracing::warn!("hongmeng orphan shadow label {underlying} {we}: {e}");
                        }
                        total_realized += realized;
                        tracing::info!(
                            "hongmeng orphan {underlying} end={we} winner={winner_side} settled={sn} realized={realized:.2}"
                        );
                    }
                    Err(e) => tracing::warn!("hongmeng orphan settle {underlying} {we}: {e}"),
                }
            }
            None => match store.refund_hongmeng_trades(we, &underlying) {
                Ok((rn, cost)) => {
                    total_realized += cost; // REFUND:退回成本,PnL=0
                    tracing::warn!(
                        "hongmeng orphan {underlying} end={we}: 解析失败,REFUND {rn} 笔退回成本 {cost:.2}"
                    );
                }
                Err(e) => tracing::warn!("hongmeng orphan refund {underlying} {we}: {e}"),
            },
        }
    }
    if total_realized != 0.0 {
        hm_pb.set_cash(hm_pb.cash() + total_realized);
    }
    Ok(())
}

/// 孤儿持仓入账的落库 + 内存提交部分(与 CLOB 解析解耦,便于单测)。
/// **先写库、成功提交后才改动内存**(pb.cash / risk)—— 写库失败(事务整体回滚)时:
///   - 现金不记(杜绝双记:位置保持 OPEN,重启 `recover_session` 会重新按孤儿结算);
///   - risk 不就地改动(避免失败后 daily_pnl 被重复累加 / cooldown 被重复武装)。
/// `equity` = 写库成功后的现金(当前 + credit);`rday/rpnl/rcool` 是
/// 引擎结算后合并 risk 的目标快照(先算后写,事务失败不动内存)。
/// day 跨日 → daily_pnl 重置为 realized;否则累加;亏损 → 冷却 cooldown_after_loss×300s。
/// 返回 (rday, rpnl, rcool)。与 RiskState::record_result 语义一致,但返回而非 mutate,
/// 供调用方"写库成功后再改内存"。comeback 结算 / hongmeng 结算 / 孤儿结算共用。
fn risk_mirror(risk: &RiskState, cfg: &Strategy, now: i64, realized: f64) -> (i64, f64, i64) {
    let day = now / 86400;
    let rday = if day != risk.day { day } else { risk.day };
    let rpnl = if day != risk.day { realized } else { risk.daily_pnl + realized };
    let rcool = if realized < 0.0 {
        now + cfg.cooldown_after_loss as i64 * 300
    } else { risk.cooldown_until };
    (rday, rpnl, rcool)
}

/// `RiskState::record_result` 的纯计算镜像(不先 mutate 再读回)。
/// 双策略:risk_a / risk_b 按 op.strategy 路由;sim_pnl 写 strategy 列;
/// sim_positions 的 side 列写策略标记(op.side 保持方向,marker 单独传)。
fn settle_orphan_commit(
    store: &mut Store,
    risk_a: &mut RiskState,
    risk_b: &mut RiskState,
    pb: &mut AnyBroker,
    cfg: &Strategy,
    now: i64,
    op: &OrphanPosition,
    status: &str,
    reason: &str,
    cash_credit: f64,
    realized: f64,
) -> Result<()> {
    let equity = pb.cash() + cash_credit;
    // risk 全归 risk_a(6 路矩阵共享单 PaperBroker,不再按策略路由 risk)。
    // risk_b 形参保留以维持签名稳定(调用方仍传),本函数不再使用。
    let risk = risk_a;
    let _ = risk_b;
    // live-only 记账(2026-08-11):只有 sidecar(实盘)引擎的盈亏计入 risk_a.daily_pnl,
    // paper 引擎(comeback/4h 照跑)不污染日停门 —— 否则 paper 亏会错停实盘 hongmeng。
    let live = pb.is_live();
    // record_result 的纯计算镜像:目标快照(day 跨日重置 / daily_pnl 累加 / 亏损冷却)。
    let (rday, rpnl, rcool) = risk_mirror(risk, cfg, now, realized);
    // sim_positions side 列:策略 marker(CMA/CMAS/CMCB/CMCE/CMCBS/CMCES);OUTCOME 字段仍为方向(up/down)。
    // 孤儿来源:sweep 路径(strategy="A")→ "SWEEP";6 路 marker 直接用 op.strategy;
    // 恢复兜底(strategy 未知)→ "CMA"。
    // **必须用 marker 而非 op.side**:BUY 时 sim_positions.side 写裸 marker(如 CDXR),
    // 而 op.side 可能是方向("down",来自 ctx winner 方向字段)或 marker(恢复路径)。
    // 用 op.side 写 REFUND/WON/LOST -> 新建 side=down 幻影行,真实买仓 side=CDXR 卡 OPEN。
    // position_marker 统一认 CM*/CMD*/DSD*/CD*/REV/REVM;sweep("A")->"SWEEP";未知->"CMA"。
    let marker: &str = position_marker(&op.strategy);
    store.transaction(|conn| {
        Store::record_pnl_conn(conn, now, realized, equity, marker)?;
        // risk 快照仅存 risk_a;paper 不记(live-only,见上)。
        if live { Store::save_risk_conn(conn, rday, rpnl, rcool)?; }
        Store::record_signal_conn(conn, now, &op.condition_id, &op.asset, marker,
                                  op.price, 0.0, 0.0, status, reason, &op.underlying, op.minutes)?;
        Store::upsert_position_conn(conn, &op.condition_id, &op.asset, marker,
                                    op.size, op.price, status, op.opened_ts, now)?;
        Ok(())
    })?;
    // 写库已提交 → 现在把内存状态对账(现金 + risk),与持久化快照保持一致。
    pb.set_cash(equity);
    if live {
        risk.day = rday;
        risk.daily_pnl = rpnl;
        risk.cooldown_until = rcool;
    }
    Ok(())
}

/// 结算一笔孤儿持仓(P0-01):优先经 CLOB 解析真实结果入账,失败回退退款。
/// 记账口径与正常 settle 分支完全一致:
///   赢 → `cash += size`(赎回 $1/股,净利 size*(1-price));
///   输 → `cash += 0`(全损 -size*price);
///   回退(解析不可用)→ `cash += size*price`(退回成本,PnL=0)。
/// 三条路径都写 sim_pnl + SETTLE 信号 + upsert position,把 OPEN 行关掉,避免重启
/// 恢复时把已处理的孤儿当 OPEN 重新结算(双记)。写库失败 → 现金不记、位置保持 OPEN,
/// 重启重试(见 settle_orphan_commit)。
async fn settle_orphan(
    store: &mut Store,
    risk_a: &mut RiskState,
    risk_b: &mut RiskState,
    pb: &mut AnyBroker,
    cfg: &Strategy,
    now: i64,
    op: &OrphanPosition,
) {
    // 解析结果只影响入账口径;fetch 失败时 `winner=None` → 走回退退款分支。
    let winner = fetch_resolution_winner(&op.condition_id).await;
    let (status, reason, cash_credit, realized) = match winner {
        Some(w) if w == op.asset => {
            tracing::info!("orphan {} [{}] won (recovered, winner={})", op.asset, op.strategy, w);
            ("WON", "orphan-recovered", op.size, op.size * (1.0 - op.price))
        }
        Some(_) => {
            tracing::info!("orphan {} [{}] lost (recovered)", op.asset, op.strategy);
            ("LOST", "orphan-recovered", 0.0, -op.size * op.price)
        }
        None => {
            tracing::warn!("orphan {} [{}] refunded cost {:.2}", op.asset, op.strategy, op.size * op.price);
            ("REFUND", "orphan-refund", op.size * op.price, 0.0)
        }
    };
    if let Err(e) = settle_orphan_commit(store, risk_a, risk_b, pb, cfg, now, op, status, reason, cash_credit, realized) {
        tracing::error!(
            "orphan {} [{}] settle writes failed (rolled back); cash NOT credited, position left OPEN, restart will re-attempt: {e}",
            op.asset, op.strategy,
        );
    } else if status == "WON" && pb.is_live() {
        // H5:孤儿 WON 也要链上赎回 —— 本地现金已在 settle_orphan_commit 按 size 入账,
        // 但 sidecar 钱包仍持有中奖条件代币;不赎回则资金卡链上,本地现金高估。
        // winner = op.asset(解析出的获胜 token,见上方 winner==op.asset 判定)。
        if let Err(e) = pb.trigger_redeem(&op.condition_id, &op.asset).await {
            tracing::warn!(
                "orphan {} [{}] WON redeem failed (sidecar will reconcile): {e}",
                op.asset, op.strategy,
            );
        }
    }
}

/// 把未成交窗口写入 missed_windows(看板漏单统计)。`missed` 已按 (start_ts, underlying)
/// 去重(classify_stale 保证)并携带每窗具体原因(第 4 元),这里逐条落库;失败仅告警,
/// 不阻塞滚动。
fn record_missed(store: &mut Store, missed: &[(i64, String, i64, String, f64, String, bool)], now: i64) {
    for (start_ts, underlying, minutes, reason, max_ask, side, post_end) in missed {
        if let Err(e) = store.record_missed_window(*start_ts, underlying, *minutes, reason,
                                                   *max_ask, side, *post_end, now) {
            tracing::warn!("record_missed_window failed for {underlying}@{start_ts}: {e}");
        }
    }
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
    store: &mut Store,
    risk_a: &mut RiskState,
    risk_b: &mut RiskState,
    pb: &mut AnyBroker,
    old_ctx: &mut HashMap<String, (String, WindowState, String)>,
    ref_captured_at: &mut HashMap<String, i64>,
    window_refs: &mut HashMap<(String, i64), (f64, i64)>,
    bought: &mut HashMap<String, Positions>,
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
        // 订阅失败不中止滚动:未订阅的新资产只是暂时收不到盘口,下一轮滚动会再试。
        if let Err(e) = feed.add_subscription(&new_assets).await {
            tracing::warn!("roll bucket {new_bucket}: failed to subscribe new assets ({e}); continuing without them");
        }
    }

    let cls = classify_stale(&stale_assets, old_ctx, bought, now, SETTLE_LAG_S);
    // 未成交窗口:退役时记录(看板漏单统计),每窗带具体原因(classify_stale 已按窗口去重
    // 并保留最具体原因;从未收到盘口的窗口默认"无盘口数据(可能断连)")。独立于孤儿入账,
    // 失败仅告警不阻塞滚动。
    record_missed(store, &cls.missed, now);
    // P0-01: 孤儿持仓先结算入账(现金安全),再退订 —— 退订是文档化的不稳定 WSS 操作,
    // 若在退订之后结算,`?` 提前返回会让孤儿永远不入账(现金丢失 / OPEN 行泄漏)。
    for op in &cls.orphans {
        settle_orphan(store, risk_a, risk_b, pb, &cfg.strategy, now, op).await;
    }
    if !cls.to_unsub.is_empty() {
        tracing::info!("roll bucket {new_bucket}: unsubscribing {} stale assets", cls.to_unsub.len());
        // 退订失败仅记录告警并继续:资产已移出 merged ctx,残留订阅在后续滚动/重连中收敛。
        if let Err(e) = feed.remove_subscription(&cls.to_unsub).await {
            tracing::warn!("roll bucket {new_bucket}: failed to unsubscribe stale assets ({e}); continuing");
        }
        for a in &cls.to_unsub {
            ref_captured_at.remove(a);
        }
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

/// P0-03: 为重启恢复的 OPEN 持仓重建 WindowState(放进 asset_to_ctx,使 settle 分支
/// 能找到 condition/side 写 WON/LOST)。恢复的持仓已 `bought=true`,Book 分支不会再次
/// 买入;underlying 仅用于 Book 分支的 Chainlink 符号(已跳过),故用占位符。
fn window_for_recovered(end_ts: i64, side: &str) -> WindowState {
    WindowState {
        underlying: "recovered".into(),
        minutes: 5,
        start_ts: end_ts - 300,
        end_ts,
        reference_price: Some(0.99),
        bought: true,
        buy_side: Some(side.to_string()),
        max_size: 0.0,
        miss_reason: None,
        peak_ask: 0.0,
        fav_side: None,
    }
}

/// P0-04: 从 DB 恢复 risk 快照(单行 risk_state)。**无条件**调用 —— 即使无 OPEN 持仓
/// 也要读回 kill-switch 停机前最后保存的 daily_pnl / cooldown_until,否则两者重启后
/// 重置为 0,daily_stop 静默重新武装。无快照记录(全新会话)→ Ok(()) 不动;DB 错误 →
/// Err → 调用方 fail-closed(与有持仓路径一致)。
fn restore_risk_snapshot(store: &Store, risk: &mut RiskState) -> Result<()> {
    if let Some((day, daily_pnl, cooldown_until)) = store.load_risk()? {
        risk.day = day;
        risk.daily_pnl = daily_pnl;
        risk.cooldown_until = cooldown_until;
        tracing::info!("recover: restored risk day={day} daily_pnl={daily_pnl:.2} cooldown_until={cooldown_until}");
    }
    Ok(())
}

/// P0-03: 重启恢复会话状态 —— 从 DB 加载 OPEN 持仓 + risk 快照。
///   - 仍在结算窗内(`end_ts + SETTLE_LAG_S`):重建 bought / bought_conditions / ctx,
///     并补订阅这些 asset 以接收 market_resolved;
///   - 已过结算窗:按孤儿处理(解析真实结果 / 退款),关闭 OPEN 行;
///   - risk 快照**无条件**恢复(P0-04,即使无 OPEN 持仓;day 跨日由 check() 自行重置)。
/// 任一步骤失败 → Err,调用方 fail-closed(禁止新买入,等人工处理)。
/// `window_end_ts` 由 store::load_open_positions 从最近 BUY fill 推导(文档见 store.rs)。
async fn recover_session(
    feed: &mut MarketFeed,
    store: &mut Store,
    pb: &mut AnyBroker,
    risk_a: &mut RiskState,
    risk_b: &mut RiskState,
    cfg: &Strategy,
    asset_to_ctx: &mut HashMap<String, (String, WindowState, String)>,
    bought: &mut HashMap<String, Positions>,
    bought_conditions: &mut HashSet<String>,
    now: i64,
) -> Result<()> {
    // P0-04: risk 快照先于 OPEN 持仓早退无条件恢复(见 restore_risk_snapshot 文档)。
    // 双策略:仅恢复 risk_a(risk_b 不持久化;daily_stop=0 非阻塞,cosmetic)。
    restore_risk_snapshot(store, risk_a)?;
    let open_positions = store.load_open_positions()?;
    if open_positions.is_empty() {
        tracing::info!("recover: no OPEN positions to recover");
        return Ok(());
    }

    let mut to_subscribe: Vec<String> = Vec::new();
    for op in open_positions {
        // 4h 双策略持仓(T4*/F4*)由 fourh 引擎独立恢复,5m 恢复不处理,避免误入 bought。
        if op.side.starts_with("T4") || op.side.starts_with("F4") {
            continue;
        }
        // 恢复的 OPEN 持仓:op.side(simb_positions.side)在 comeback 路径写入的是 marker_tier
        // (如 "CMA_T2"),提取 marker 前缀作为 bought tag;非 CM 前缀(sweep 路径 "up"/"down")→ "A"。
        // cb_trig 的幂等位恢复在 main() 的 recent_comeback_fills_today 块统一处理(此处不涉及)。
        let tag = if op.side.starts_with("CM") || op.side.starts_with("CD") {
            marker_prefix(&op.side).to_string()
        } else {
            "A".to_string()
        };
        if position_still_settleable(now, op.window_end_ts, SETTLE_LAG_S) {
            // daily_stop=0 非阻塞,settle 时 risk_a 记账(cosmetic);tag 用于 settle 路由归因。
            bought.entry(op.asset.clone())
                .or_insert_with(Vec::new)
                .push((op.size, op.avg_price, op.opened_ts, tag.clone()));
            bought_conditions.insert(op.condition_id.clone());
            asset_to_ctx.insert(
                op.asset.clone(),
                (op.condition_id.clone(), window_for_recovered(op.window_end_ts, &op.side), op.side.clone()),
            );
            to_subscribe.push(op.asset.clone());
            tracing::info!(
                "recover: resumed OPEN position {} [{}] size={} price={:.3} opened_ts={} (settleable until {})",
                op.asset, tag, op.size, op.avg_price, op.opened_ts, op.window_end_ts + SETTLE_LAG_S,
            );
        } else {
            tracing::warn!(
                "recover: OPEN position {} past settle window (end_ts={}); recovering real outcome",
                op.asset, op.window_end_ts,
            );
            settle_orphan(store, risk_a, risk_b, pb, cfg, now, &OrphanPosition {
                asset: op.asset.clone(),
                condition_id: op.condition_id.clone(),
                side: op.side.clone(),
                size: op.size,
                price: op.avg_price,
                opened_ts: op.opened_ts,
                end_ts: op.window_end_ts,
                underlying: "recovered".into(),
                minutes: 5,
                strategy: tag,
            })
            .await;
        }
    }
    if !to_subscribe.is_empty() {
        tracing::info!("recover: subscribing {} resumed assets", to_subscribe.len());
        if let Err(e) = feed.add_subscription(&to_subscribe).await {
            // 订阅失败不致命:未订阅的已恢复持仓会在结算窗过期时走孤儿路径,
            // 经 CLOB 解析真实结果,不丢失入账。
            tracing::warn!("recover: failed to subscribe resumed assets: {e}");
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    // 1) 配置 + 存储:锚定 crate 目录,使二进制与启动目录无关。
    let cfg_path = concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml");
    let cfg = Config::load(cfg_path)?;
    let db_path = concat!(env!("CARGO_MANIFEST_DIR"), "/../sweep.db");
    let mut store = Store::open(db_path)?;
    // 双策略:risk_a(纯 comeback)/ risk_b(comeback+TWAP)各自独立记账。
    // daily_stop=0 → 两者都不停摆;持久化仅存 risk_a。2026-08-10 起 risk_a.daily_pnl
    // 统一合并 comeback + hongmeng 结算,引擎买入前经 risk_gate! 真正拦单(不再 cosmetic)。
    let mut risk_a = RiskState::new();
    let mut risk_b = RiskState::new();
    // risk_gate! 的状态翻转日志:日停/冷却触发→阻塞 记一次,恢复→记一次(避免每 book 事件刷屏)。
    let mut risk_blocked = false;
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

    // 4.5) 4h 双策略引擎(独立于 5m 系统)。独立 Store 连接(WAL 允许多写)与独立
    //     AnyBroker(paper 各记各账)。four_h_loop 内部 own 它们,不共享 5m 的 pb/store。
    if cfg.fourh.enabled {
        let starting_cash4 = store.last_equity()?.unwrap_or(10_000.0);
        let fourh_pb = AnyBroker::from_mode(&cfg.broker.mode, &cfg.broker.sidecar_url, &cfg.broker.live_tif, starting_cash4);
        let fourh_store = Store::open(db_path)?;
        let fourh_cfg = cfg.clone();
        tracing::info!("spawning fourh engine (4h trend + follow), cash seed ${starting_cash4:.2}");
        tokio::spawn(fourh::four_h_loop(fourh_store, fourh_cfg, fourh_pb));
    } else {
        tracing::info!("fourh disabled (config [fourh].enabled=false); not spawning");
    }

    // 5) 主循环。PaperBroker 以最近一次持久化的 equity 为起始现金,避免每次进程
    //    重置回 $10,000 造成看板 equity 锯齿;无历史记录时回退初始 $10,000。
    let starting_cash = store.last_equity()?.unwrap_or(10_000.0);
    let mut pb = AnyBroker::from_mode(&cfg.broker.mode, &cfg.broker.sidecar_url, &cfg.broker.live_tif, starting_cash);
    // M2: 实盘现金用 sidecar 真实 USDC 余额 seed(替代纸面权益),否则看板 equity 是假象、
    // 本地 cash 压力门失效。取不到时保留纸面 seed(仅影响本地记账,真实资金以链上为准)。
    if pb.is_live() {
        match pb.balance().await {
            Ok(b) => {
                pb.set_cash(b);
                tracing::info!("live cash seeded from sidecar balance=${b:.2}");
            }
            Err(e) => tracing::error!("live balance fetch failed ({e}); keeping paper seed ${starting_cash:.2}"),
        }
    } else {
        tracing::info!("paper broker seeded cash={starting_cash:.2}");
    }
    // 双策略:同一 asset 可能有 A 和 B 两笔持仓(Vec);每笔 (size, price, opened_ts, tag)。
    let mut bought: HashMap<String, Positions> = HashMap::new(); // asset -> Vec<(size, price, opened_ts, strategy)>
    // 单侧守卫:已有一笔活跃买入的 condition_id(up/down 两 asset 共享同一 condition_id)。
    // 策略要求一窗只买单侧 favorite;settle/退款从 `bought` 移除持仓时**不**清出该 condition
    // (窗口唯一,结算后不会再次交易),故仅在成功买入时 insert。
    let mut bought_conditions: HashSet<String> = HashSet::new();
    // P0-03: 重启恢复 —— 从 DB 恢复 OPEN 持仓 + risk 快照。任一不一致 → fail-closed:
    // 记录 ERROR 并禁止新买入(settle/roll 照常跑,可把旧持仓收尾),直到人工处理。
    let mut trading_enabled = true;
    let recover_now = now_ts();
    if let Err(e) = recover_session(
        &mut feed, &mut store, &mut pb, &mut risk_a, &mut risk_b, &cfg.strategy,
        &mut asset_to_ctx, &mut bought, &mut bought_conditions, recover_now,
    ).await {
        trading_enabled = false;
        tracing::error!(
            "P0-03 FAIL CLOSED: session recovery inconsistent ({e:#}); halting NEW trades until a human resolves it"
        );
    }
    // P1B-05/06 fail-closed:sidecar 模式启动对账。存在无法确认的仓位(unresolved>0)
    // 或对账请求失败 → 不开新仓(不可见仓位未澄清前绝不叠加风险,直到人工处理)。
    if pb.is_live() {
        match pb.reconcile().await {
            Ok(0) => tracing::info!("startup reconcile: clean (no unresolved positions)"),
            Ok(n) => {
                trading_enabled = false;
                tracing::error!(
                    "P1B FAIL CLOSED: startup reconcile found {n} unresolved position(s); halting NEW trades"
                );
            }
            Err(e) => {
                trading_enabled = false;
                tracing::error!(
                    "P1B FAIL CLOSED: startup reconcile failed ({e:#}); halting NEW trades"
                );
            }
        }
    }
    // --- comeback 双模块装配(扫尾策略停用时启用)---
    // cb_enabled=true 时主循环 Book 分支跳过扫尾信号链路(compute_signal/entry_gate/TWAP 门),
    // 只跑 comeback 路径(recorder 跟最低价 + trader 三档判定 + 幂等下单)。扫尾相关 use 语句
    // 保留(不删扫尾代码,YAGNI 重组大循环风险高),标 #[allow(unused)] 抑制 dead-code 警告。
    let cb_enabled = cfg.comeback.enabled;
    let cb_cfg = if cb_enabled {
        Some(comeback::ComebackCfg {
            tier1_max: cfg.comeback.tier1_max, tier1_size: cfg.comeback.tier1_size,
            tier2_max: cfg.comeback.tier2_max, tier2_size: cfg.comeback.tier2_size,
            tier3_size: cfg.comeback.tier3_size, window: cfg.comeback.window,
            min_entry_price: cfg.comeback.min_entry_price, revert: cfg.comeback.revert,
        })
    } else { None };
    let mut recorder = recorder::Recorder::new();
    // 6 路幂等触发状态:key = (window_end, underlying),value = TriggerState(6 位 marker)。
    // 一产品一周期内,每路 marker 各最多一单(mark_triggered 在成交后置位)。
    // 重启从 sim_fills 恢复:side 列前缀(如 CMA_T2 / CMCBS_T1)→ 对应 marker 位。
    let mut cb_trig: HashMap<(i64, String), matrix::TriggerState> = HashMap::new();
    // 每 asset 的中间价时序 ring buffer(订单流反转门用),cap = orderflow.mid_window。
    let mut mid_bufs: HashMap<String, orderflow::MidRingBuffer> = HashMap::new();
    // 拐点门(抓最低入场价):每 asset 跟踪当期 running_min(跌破阈值后更新),
    // ask 触底回升(>running_min+revert)才放行买入。窗口滚动时旧 asset 退订,
    // running_min 随之失效(下次该 asset 出现是新窗口,or_insert 重置)。
    let mut running_min: HashMap<String, f64> = HashMap::new();
    // 影子观测拥有独立的全路径最低价与采样时钟，不复用旧下单门的状态，
    // 以免“只有跌破赢家 P15 才开始追踪”再次造成选择偏差。
    let mut cb_shadow_low: HashMap<String, f64> = HashMap::new();
    let mut cb_shadow_last: HashMap<(i64, String, String), (i64, f64)> = HashMap::new();
    // (window_end, underlying, side) 双边完整 book，用于新版目标规模 VWAP 与平价质量评估。
    let mut cb_books: HashMap<(i64, String, String), hongmeng::BookSnapshot> = HashMap::new();
    // REV/REVM 的 down 触底跟踪:down token 盘中最低 best_ask。
    // 信号(up 跌破 p15)出现后,等 down 触底(不再创新低)才买,抓 down 最低入场价。
    let mut down_running_min: HashMap<String, f64> = HashMap::new();
    // 启动时从 sim_fills 恢复本期已触发的 marker(side 列前缀含 marker)。
    // DB 可能冷启动(空库 / sim_fills 表不存在)→ recent_comeback_fills_today 返回空 vec 安全跳过。
    match store.recent_comeback_fills_today() {
        Ok(rows) => {
            for fill in rows {
                // fill.2 = side marker(CMA_T* / CMCBS_T* 等);映射到 TriggerState 对应位。
                // 幂等 key = (window_end, underlying) —— 一产品一周期一单(6 路共享 key,各自位独立)。
                let trig = cb_trig.entry((fill.0, fill.1)).or_default();
                matrix::mark_triggered(trig, marker_prefix(&fill.2));
            }
            let restored = cb_trig.values().map(|t| {
                [t.a, t.as_, t.cb, t.ce, t.cbs, t.ces].iter().filter(|&&b| b).count()
            }).sum::<usize>();
            tracing::info!("comeback: restored {} triggered lane(s) across {} combo(s) from DB",
                           restored, cb_trig.len());
        }
        Err(e) => {
            // 恢复失败不应阻断启动:空集走冷启动(最坏情况:本期重复下单一次,
            // 由 cash 门兜底)。记 WARN 供人工排查。
            tracing::warn!("comeback: restore triggered set failed ({e}); starting cold");
        }
    }

    // 策略 D(动态反方向跟单,每路独立):6 路 comeback 各自 streak(基于该路实际成交 WON/LOST),
    // 某路连胜中断(LOST 且之前 streak>=1)→ 激活该路反向单(顺势追 down)。
    // won_streak[(underlying, marker)] = 该路当前连胜数;won_countdown[(underlying, marker)] = 该路剩余反向期数。
    // cmd_trig 幂等: (window_end, underlying, reverse_marker) 一产品一周期一路一单。
    let mut won_countdown: HashMap<(String, String), u8> = HashMap::new();
    let mut won_streak: HashMap<(String, String), u32> = HashMap::new();
    // down 顺势:down_streak[(underlying, marker)] = 该路连续 down 赢次数(>=2 时顺势买 down)。
    let mut down_streak: HashMap<(String, String), u32> = HashMap::new();
    let mut cmd_trig: HashSet<(i64, String, String)> = HashSet::new();
    // 信号日志节流(2026-08-10):每 (underlying, marker) 每窗口只记一条 SKIP/PEND,而非每 book 事件。
    // 原实现每 book 事件写一条信号日志 → ~10 条/秒 → 44h 攒 157 万行/626MB(几乎全是 *_SKIP),
    // 且看板 N+1 无 condition_id 索引 → comeback/stats、/gates 退化到 ~8s。看板 gates 面板
    // 只需计数 + 最近 20 条,窗口级一条足够;交易逻辑不受影响(仅抑制日志写,下单照常)。
    let mut sig_logged: HashMap<(String, String), i64> = HashMap::new(); // (underlying, marker) -> 已记录窗口 end_ts
    // 节流宏:同窗口同路只写一条信号日志。宏在调用点展开,借用短暂,不与 store 的可变借用冲突。
    // 宏卫生:book 事件分支内的 w/now/cond/asset_id 在定义处不可见,须作为参数传入。
    macro_rules! log_sig_once {
        ($w:expr, $now:expr, $cond:expr, $asset_id:expr, $marker:expr, $side:expr, $decision:expr,
         $reason:expr, $ask:expr, $bid:expr, $aask:expr) => {{
            let key = ($w.underlying.clone(), ($marker).to_string());
            let last = sig_logged.entry(key).or_insert(0);
            if *last != $w.end_ts {
                let _ = Store::record_signal_conn(
                    &store.conn, $now, &$cond, &$asset_id, $side,
                    $ask, $bid, $aask, $decision, $reason, &$w.underlying, $w.minutes,
                );
                *last = $w.end_ts;
            }
        }};
    }
    // 风控门宏:daily_stop 日停 / cooldown 冷却。返回 true=放行,false=跳过该买入。
    // 被拒且此前未阻塞 → info 记一次;恢复放行 → info 记一次(避免每 book 事件刷屏)。
    // 宏卫生同 log_sig_once:now 是循环局部变量,须作参数传入;risk_a/cfg/risk_blocked 定义处可见。
    macro_rules! risk_gate {
        ($now:expr) => {{
            let allow = matches!(risk_a.gate(&cfg.strategy, $now), GateResult::Allow);
            if !allow {
                if !risk_blocked {
                    tracing::info!("risk gate: BLOCKED (daily_stop/cooldown) — halting new buys");
                    risk_blocked = true;
                }
            } else {
                if risk_blocked {
                    tracing::info!("risk gate: re-opened — resuming buys");
                }
                risk_blocked = false;
            }
            allow
        }};
    }
    // 启动恢复:已有反向/顺势/REV fill 的 (window_end, underlying, marker) 标记已触发。
    if let Ok(rows) = store.recent_comeback_fills_today() {
        for fill in rows {
            let s = &fill.2;
            if REVERSE_MARKERS.contains(&s.as_str()) || DSD_MARKERS.contains(&s.as_str())
               || s.starts_with("CD") {
                cmd_trig.insert((fill.0, fill.1, s.clone()));
            }
        }
    }
    let sd_cfg = &cfg.strategy_d;
    tracing::info!("strategy_d: enabled={} reverse_enabled={} max_ask={} shares={} periods={}",
                   sd_cfg.enabled, sd_cfg.reverse_enabled, sd_cfg.max_ask, sd_cfg.shares, sd_cfg.periods);

    // ── 红盟量化(hongmeng)独立引擎:独立 PaperBroker + 独立记账(hongmeng_* 表)──
    // 3 策略 RLD(动态阈值)/ RLT(趋势追踪)/ RLM(动量均线),阈值 = 红盟 P15(floor 取整)。
    // in-loop 复用 5m book 事件(不重连 WSS),但下单走 hm_pb(own $10000),结算写 hongmeng_*。
    let hm_enabled = cfg.hongmeng.enabled;
    // 独立 broker 模式:只 hongmeng 走 sidecar(实盘),comeback/4h/扫尾仍用 [broker].mode=paper。
    let mut hm_pb = AnyBroker::from_mode(&cfg.hongmeng.mode, &cfg.broker.sidecar_url, &cfg.broker.live_tif, 10_000.0);
    // M2 对齐(comeback pb):实盘现金用 sidecar 真实 USDC 余额 seed,否则 F2 预检
    // (stake > cash*0.9)基于纸面 $10000,账户真实余额小时拦不住超买(executor 只卡 $25 上限,
    // 不查余额)。**live 取不到余额 → fail-closed:hongmeng 不下单,直到重启重试**。
    let mut hm_live_ready = true; // 仅 live 模式有意义;paper 恒 true
    if hm_pb.is_live() {
        match hm_pb.balance().await {
            Ok(b) => {
                hm_pb.set_cash(b);
                tracing::info!("hongmeng live cash seeded from sidecar balance=${b:.2}");
            }
            Err(e) => {
                hm_live_ready = false;
                tracing::error!("hongmeng live balance fetch failed ({e}); hongmeng FAIL-CLOSED (no live buys until restart)");
            }
        }
    }
    let mut hm_periods = hongmeng::PeriodTracker::new();
    let mut hm_trig: HashSet<(i64, String, String)> = HashSet::new(); // (window_end, underlying, marker)
    let mut hm_streak: HashMap<String, (String, u32)> = HashMap::new(); // underlying -> (last_winner, count)
    // 每窗口一次的上下文缓存:(window_end, underlying) -> (threshold, ma, momentum_yes)。
    // 阈值/均线仅在结算后变化,每窗口首个 book 事件算一次即可,避免高频 DB 查询。
    let mut hm_ctx: HashMap<(i64, String), Option<(f64, f64, bool)>> = HashMap::new();
    // 红盟 heartbeat 每分钟扫一次信号:记录每窗口最后评估的分钟,同分钟只评估一次。
    // 红盟 heartbeat 每分钟扫一次信号:记录每窗口每方向最后评估的分钟,同分钟同方向只评估一次。
    // 键含 side(2026-08-11 限价单改造):up/down 各自 book 事件独立评估,保证 Yes/No 方向都能
    // 在本侧事件用本侧 best_ask 下限价单(否则只评估先到的一侧,另一方向错失)。
    let mut hm_eval_min: HashMap<(i64, String, String), i64> = HashMap::new();
    // (window_end, underlying, side) -> 最近完整盘口。只有 Up/Down 均新鲜稳定时才可能形成可执行计划。
    let mut hm_books: HashMap<(i64, String, String), hongmeng::BookSnapshot> = HashMap::new();
    // 止盈独立采样器(2026-08-11):买入评估每分钟一次,止盈按 take_profit_sample_s 单独高频
    // 采样(抓赢家尾盘秒拉的 0.40 交叉)。key = (window_end, underlying, side) → 上次采样 ts。
    let mut hm_tp_last: HashMap<(i64, String, String), i64> = HashMap::new();
    if hm_enabled {
        tracing::info!("hongmeng engine enabled (RLD/RLT/RLM), paper cash seed $10000 (own ledger)");
    }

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
    // P0-04: kill-switch 轮询节奏(STOP 文件 / Ctrl-C)。与看门狗共用节奏即可;
    // 检测到停止文件才真正退出,平时只是每 tick 读一次文件是否存在。
    let mut kill_tick = tokio::time::interval(STALE_CHECK_INTERVAL);
    kill_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    kill_tick.tick().await;
    // hongmeng 孤儿结算周期 tick:每 5min 扫描过期 OPEN,补运行中断连/错过 resolved 的窗口
    // (孤儿结算不止启动时跑——引擎长时间运行时错过 MarketResolved 的成交会一直卡 OPEN)。
    let mut orphan_tick = tokio::time::interval(Duration::from_secs(300));
    orphan_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    orphan_tick.tick().await;

    // hongmeng 孤儿结算:引擎重启/断连错过 MarketResolved 的窗口,成交卡 OPEN 永不结算。
    // 启动时扫描过期窗口 → CLOB 解析真实方向补结算;解析失败 REFUND 退回成本。见 settle_hongmeng_orphans。
    if hm_enabled {
        if let Err(e) = settle_hongmeng_orphans(&mut store, &mut hm_pb, now_ts()).await {
            tracing::warn!("hongmeng orphan settle startup failed: {e}");
        }
    }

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
            // P0-04: kill switch。周期检查 CWD 下的 STOP 文件;存在即优雅停机:
            // 日志 + 最后保存 risk 快照 + 明确退出码。
            _ = kill_tick.tick() => {
                if stop_requested(STOP_FILE) {
                    tracing::error!("KILL SWITCH: STOP file detected; stopping gracefully");
                    if let Err(e) = store.save_risk(risk_a.day, risk_a.daily_pnl, risk_a.cooldown_until) {
                        tracing::warn!("final risk save failed: {e}");
                    }
                    // eprintln:stderr 无缓冲,exit(0) 前消息必达(piped stdout 不丢)。
                    eprintln!("KILL SWITCH: {STOP_FILE} file detected; sweep-core exiting gracefully");
                    std::process::exit(0);
                }
                continue;
            }
            // hongmeng 孤儿结算周期:补运行中断连/错过 MarketResolved 的过期 OPEN 成交。
            _ = orphan_tick.tick() => {
                if hm_enabled {
                    if let Err(e) = settle_hongmeng_orphans(&mut store, &mut hm_pb, now_ts()).await {
                        tracing::warn!("hongmeng orphan settle periodic failed: {e}");
                    }
                }
                continue;
            }
            // 优雅停机:Ctrl-C(SIGINT)。Windows 上无 SIGTERM,tokio ctrl_c 覆盖交互停止。
            _ = tokio::signal::ctrl_c() => {
                tracing::error!("SIGINT (Ctrl-C) received; stopping gracefully");
                if let Err(e) = store.save_risk(risk_a.day, risk_a.daily_pnl, risk_a.cooldown_until) {
                    tracing::warn!("final risk save failed: {e}");
                }
                eprintln!("SIGINT received; sweep-core exiting gracefully");
                std::process::exit(0);
            }
        };
        let now = now_ts();

        // 窗口滚动:跨入新 5-min bucket 时,增量订阅新窗口、退订旧窗口,继续交易。
        let next_bucket_start = engine::bucket_start(now);
        if next_bucket_start != current_bucket_start && now - last_roll_attempt_ts >= 5 {
            last_roll_attempt_ts = now;
            match roll_window(&mut feed, &cfg, &mut store, &mut risk_a, &mut risk_b, &mut pb, &mut asset_to_ctx, &mut ref_captured_at, &mut window_refs, &mut bought, next_bucket_start).await {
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

                // 每个策略在同一事件中复用这一份评估，保证标的级新鲜度、锚点时机、
                // 到期缓冲和价格死区的含义完全一致。该服务仅判定方向基线；
                // 各策略仍需执行自身的盘口、概率、规模与风险门控。
                let (shared_direction, shared_observed_price) = {
                    let ps = prices.lock().unwrap();
                    let (observed_price, observed_ts) = ps.observation(&symbol_for(&w.underlying));
                    let assessment = assess_direction(DirectionInput {
                        window_minutes: w.minutes,
                        now_ts: now,
                        start_ts: w.start_ts,
                        end_ts: w.end_ts,
                        anchor_price: w.reference_price,
                        anchor_ts: ref_captured_at.get(&asset_id).copied(),
                        observed_price,
                        observed_ts,
                    });
                    (assessment, observed_price)
                };

                // 空盘口(无 asks)→ 无流动性,不交易(绝不回退到合成价格)。盘口到了但无
                // 可买档位,等价于 favorite 从未到价 → 记"盘口未到0.99"。
                let Some(ask) = book.best_ask else {
                    tracing::debug!("{asset_id}: empty book, skipping");
                    set_miss_reason(&mut asset_to_ctx, &asset_id, MR_BOOK_FLOOR);
                    continue;
                };

                // ── 红盟量化(hongmeng)独立引擎:每 book 事件更新 yes 概率轨迹 + 3 策略检测 ──
                // 独立 PaperBroker(hm_pb)+ 独立 hongmeng_* 表;阈值 = 红盟 P15(floor 取整)。
                // 本块与 comeback 完全独立,不共享 pb/store 记账。
                if hm_enabled {
                    let hm_book_key = (w.end_ts, w.underlying.clone(), side.clone());
                    let updates = hm_books.get(&hm_book_key).map(|b| b.updates.saturating_add(1)).unwrap_or(1);
                    hm_books.insert(hm_book_key, hongmeng::BookSnapshot {
                        best_bid: book.best_bid, asks: book.ask_levels.clone(), observed_ts: now, updates,
                    });
                    hm_books.retain(|(window_end, _, _), _| *window_end >= now - 600);
                    let mid = (book.best_bid + ask) / 2.0;
                    let yes_prob = hm_books
                        .get(&(w.end_ts, w.underlying.clone(), "up".to_string()))
                        .and_then(hongmeng::BookSnapshot::midpoint)
                        .unwrap_or_else(|| if side == "up" { mid } else { 1.0 - mid });
                    // 每分钟采样轨迹(忠实红盟:同分钟瞬态深跌不计入 winnerMinProb)。
                    hm_periods.update(&w.underlying, w.end_ts, yes_prob, now);
                    let ctx_key = (w.end_ts, w.underlying.clone());
                    if !hm_ctx.contains_key(&ctx_key) {
                        let threshold = store.load_hongmeng_threshold(&w.underlying)
                            .ok().flatten().map(|(p, _)| p);
                        let open_probs = store.recent_yes_open_probs(&w.underlying, 15).unwrap_or_default();
                        let ctx = if open_probs.len() >= 15 {
                            // MA = 最近 10 期 yes_open 均值;动量 = 近 5 均值 vs 前 5 均值(正=YES 强)。
                            let ma: f64 = open_probs[5..].iter().sum::<f64>() / 10.0;
                            let recent5: f64 = open_probs[10..].iter().sum::<f64>() / 5.0;
                            let prev5: f64 = open_probs[5..10].iter().sum::<f64>() / 5.0;
                            threshold.map(|t| (t, ma, recent5 > prev5))
                        } else {
                            threshold.map(|t| (t, 0.0, true))
                        };
                        hm_ctx.insert(ctx_key.clone(), ctx);
                    }
                    // 红盟 heartbeat:每分钟只评估一次信号(非连续扫)。
                    let eval_key = (w.end_ts, w.underlying.clone(), side.clone());
                    let minute = now / 60;
                    let first_of_minute = hm_eval_min.get(&eval_key).copied().unwrap_or(-1) != minute;
                    if first_of_minute {
                        hm_eval_min.insert(eval_key, minute);
                    }
                    // 范围限制(2026-08-11):只评估配置的币种(空=全部)。
                    let hm_target_under = cfg.hongmeng.underlyings.is_empty()
                        || cfg.hongmeng.underlyings.iter().any(|u| *u == w.underlying);
                    if first_of_minute && hm_target_under {
                        if hm_ctx[&ctx_key].is_none() {
                            tracing::warn!(
                                "hongmeng eval {} end={}: hm_ctx None(threshold/ma 未就绪),跳过评估",
                                w.underlying, w.end_ts,
                            );
                        }
                        if let Some((threshold, ma, momentum_yes)) = hm_ctx[&ctx_key] {
                        let hm_shares = cfg.hongmeng.min_shares;
                        let hm_execution_cfg = hongmeng::ExecutionCfg {
                            min_shares: cfg.hongmeng.min_shares,
                            price_floor: cfg.hongmeng.price_floor,
                            price_cap: cfg.hongmeng.price_cap,
                            target_notional_usdc: cfg.hongmeng.target_notional_usdc,
                            max_order_notional_usdc: cfg.hongmeng.max_order_notional_usdc,
                            book_max_age_s: cfg.hongmeng.book_max_age_s,
                            book_parity_tolerance: cfg.hongmeng.book_parity_tolerance,
                            book_stability_updates: cfg.hongmeng.book_stability_updates,
                        };
                        let up_book = hm_books.get(&(w.end_ts, w.underlying.clone(), "up".to_string()));
                        let down_book = hm_books.get(&(w.end_ts, w.underlying.clone(), "down".to_string()));
                        // 范围限制:只跑配置的策略(空=RLD/RLT/RLM 全开)。
                        let mut hm_strats: Vec<&str> = if cfg.hongmeng.strategies.is_empty() {
                            vec!["RLD", "RLT", "RLM"]
                        } else {
                            cfg.hongmeng.strategies.iter().map(|s| s.as_str()).collect()
                        };
                        // 影子模式与 buy_enabled=false 均仍评估并记录候选；它们只禁止后续执行。
                        for marker in hm_strats {
                            let combo = (w.end_ts, w.underlying.clone(), marker.to_string());
                            if hm_trig.contains(&combo) { continue; }
                            let pref = hongmeng::time_pref(et_hour(now));
                            let decision = match marker {
                                "RLD" => hongmeng::decide_dynamic(yes_prob, threshold, &pref, false, hm_shares),
                                "RLT" => {
                                    let (trend_dir, streak) = hm_streak.get(&w.underlying)
                                        .cloned().unwrap_or(("Yes".to_string(), 0));
                                    if streak >= 2 {
                                        hongmeng::decide_trend(&trend_dir, yes_prob, threshold, &pref, false, hm_shares)
                                    } else {
                                        hongmeng::HmDecision::Skip { reason: "趋势未确认" }
                                    }
                                }
                                _ => hongmeng::decide_momentum(momentum_yes, ma, yes_prob, threshold, &pref, false, hm_shares),
                            };
                            if marker == "RLD" {
                                tracing::debug!("hongmeng eval {0} end={1} yes={yes_prob:.3} thr={threshold:.3} → {decision:?}",
                                    w.underlying, w.end_ts);
                            }
                            let (candidate_side, legacy_stake, legacy_reason) = match &decision {
                                hongmeng::HmDecision::Buy { direction, bet } => {
                                    (Some((*direction).to_string()), Some(*bet), "legacy_rule_candidate".to_string())
                                }
                                hongmeng::HmDecision::Skip { reason } => (None, None, (*reason).to_string()),
                            };
                            let execution = candidate_side.as_deref().map(|direction| {
                                hongmeng::assess_execution(direction, up_book, down_book, threshold, now, hm_execution_cfg)
                            });
                            let (intended_price, intended_usdc, eligible, decision_reason, price_bucket, planned_shares, parity_residual) = match execution.as_ref() {
                                Some(hongmeng::ExecutionDecision::Eligible { plan, price_bucket, parity_residual }) => (
                                    Some(plan.vwap), Some(plan.notional_usdc), true,
                                    "legacy_candidate;execution_eligible".to_string(), price_bucket.as_str().to_string(),
                                    Some(plan.shares), Some(*parity_residual),
                                ),
                                Some(hongmeng::ExecutionDecision::Skip { price_bucket, reason }) => (
                                    None, None, false, format!("{legacy_reason};{reason}"), price_bucket.as_str().to_string(), None, None,
                                ),
                                None => (None, None, false, legacy_reason, "unavailable".to_string(), None, None),
                            };
                            let quality = shared_direction.reason().to_string();
                            let observation = StrategyShadowObservation {
                                strategy: format!("hongmeng_{marker}"),
                                window_end_ts: w.end_ts,
                                underlying: w.underlying.clone(),
                                condition_id: cond.clone(),
                                observed_ts: now,
                                up_ask: up_book.and_then(|snapshot| snapshot.asks.first().map(|(price, _)| *price)),
                                down_ask: down_book.and_then(|snapshot| snapshot.asks.first().map(|(price, _)| *price)),
                                reference_price: w.reference_price,
                                observed_price: shared_observed_price,
                                data_quality: quality.clone(),
                                features_json: serde_json::json!({
                                    "yes_prob_single_side_mid": yes_prob,
                                    "threshold_p15_feature": threshold,
                                    "ma_yes_open": ma,
                                    "momentum_yes": momentum_yes,
                                    "time_preference_feature": format!("{pref:?}"),
                                    "trend": hm_streak.get(&w.underlying),
                                    "direction_quality": quality,
                                    "price_bucket": price_bucket,
                                    "legacy_stake_at_min_shares": legacy_stake,
                                    "planned_shares": planned_shares,
                                    "planned_vwap": intended_price,
                                    "planned_notional_usdc": intended_usdc,
                                    "parity_residual": parity_residual,
                                    "up_book_age_s": up_book.map(|snapshot| now.saturating_sub(snapshot.observed_ts)),
                                    "down_book_age_s": down_book.map(|snapshot| now.saturating_sub(snapshot.observed_ts)),
                                    "up_book_updates": up_book.map(|snapshot| snapshot.updates),
                                    "down_book_updates": down_book.map(|snapshot| snapshot.updates),
                                }).to_string(),
                            };
                            match store.insert_strategy_shadow_observation(&observation) {
                                Ok(observation_id) => {
                                    let shadow = StrategyShadowDecision {
                                        observation_id,
                                        strategy: format!("hongmeng_{marker}"),
                                        window_end_ts: w.end_ts,
                                        underlying: w.underlying.clone(),
                                        candidate: marker.to_string(),
                                        candidate_side,
                                        intended_price,
                                        intended_usdc,
                                        eligible,
                                        reason: decision_reason,
                                        decided_ts: now,
                                    };
                                    if let Err(e) = store.insert_strategy_shadow_decision(&shadow) {
                                        tracing::warn!("hongmeng shadow decision write failed: {e}");
                                    }
                                }
                                Err(e) => tracing::warn!("hongmeng shadow observation write failed: {e}"),
                            }
                            // 默认影子模式与显式禁买均不得下单；未来解除影子时也只能使用同一
                            // 条已写入影子表的新版执行计划，旧 P15/时段/连胜规则本身不能授权开仓。
                            if cfg.hongmeng.shadow_only || !cfg.hongmeng.buy_enabled { continue; }
                            let Some(hongmeng::ExecutionDecision::Eligible { plan, .. }) = execution else { continue; };
                            if let hongmeng::HmDecision::Buy { direction, .. } = decision {
                                // 风控门:日停/冷却触发时跳过 hongmeng 新开仓。
                                if !risk_gate!(now) { continue; }
                                let candidate_direction = match direction {
                                    "Yes" => Direction::Up,
                                    "No" => Direction::Down,
                                    _ => {
                                        tracing::warn!("hongmeng {marker}: invalid decision direction {direction}");
                                        continue;
                                    }
                                };
                                // 三个红盟子策略不得以固定时段偏好或单独的盘口模型绕过
                                // 标的级方向基线；缺价格、陈旧、平价或方向矛盾均保持 fail-closed。
                                if !shared_direction.allows(candidate_direction) {
                                    tracing::debug!(
                                        "hongmeng {marker}: skip candidate={} because shared direction gate={}",
                                        candidate_direction.as_str(), shared_direction.reason(),
                                    );
                                    continue;
                                }
                                // live 余额 seed 失败 → fail-closed 不下单(本地 F2 预检失效)。
                                if !hm_live_ready { continue; }
                                // 红盟方向("Yes"/"No") → 资产方向("up"/"down")。asset_to_ctx 的 side 存 up/down,
                                // 直接比较 "Yes"=="up" 恒 false → 买入资产永远找不到 → Buy 静默丢弃(hongmeng 0 成交根因)。
                                let asset_dir = if direction == "Yes" { "up" } else { "down" };
                                let buy_asset: Option<String> = if side == asset_dir {
                                    Some(asset_id.clone())
                                } else {
                                    asset_to_ctx.iter()
                                        .find(|(aid, entry)| {
                                            let (c, _w2, s) = entry;
                                            s.as_str() == asset_dir && aid.as_str() != asset_id.as_str() && c.as_str() == cond.as_str()
                                        })
                                        .map(|(aid, _)| aid.clone())
                                };
                                let Some(buy_asset) = buy_asset else { continue; };
                                // 限价单(2026-08-11,绕市价单 $1 下限):只买当前 book 事件的资产
                                // (side==asset_dir),才能用其 best_ask 作限价;反方向由另一侧 per-side
                                // 评估处理(hm_eval_min 含 side)。
                                if side != asset_dir { continue; }
                                let under_open = match store.open_hongmeng_notional_for_underlying(&w.underlying) {
                                    Ok(value) => value, Err(e) => { tracing::warn!("hongmeng open-underlying notional query failed: {e}"); continue; }
                                };
                                let total_open = match store.open_hongmeng_notional_total() {
                                    Ok(value) => value, Err(e) => { tracing::warn!("hongmeng total open notional query failed: {e}"); continue; }
                                };
                                if (cfg.hongmeng.max_open_notional_per_underlying > 0.0 && under_open + plan.notional_usdc > cfg.hongmeng.max_open_notional_per_underlying)
                                    || (cfg.hongmeng.max_total_open_notional > 0.0 && total_open + plan.notional_usdc > cfg.hongmeng.max_total_open_notional) {
                                    continue;
                                }
                                let sh = plan.shares;
                                let limit = plan.vwap;
                                if cfg.hongmeng.order_mode == "gtc" {
                                    match hm_pb.place_buy_gtc(&buy_asset, &cond, sh, limit).await {
                                        Ok(GtcResult::Filled(f)) => {
                                            let cost = f.size * f.price;
                                            let _ = store.insert_hongmeng_trade(now, &w.underlying, marker, direction,
                                                f.price, cost, f.size, w.end_ts, &cond, "");
                                            hm_trig.insert(combo);
                                            tracing::info!("hongmeng {marker} BUY {direction} {:.2}sh@{:.3} ${cost:.2} end={} (thr={threshold:.3} yes={yes_prob:.3})",
                                                f.size, f.price, w.end_ts);
                                        }
                                        Ok(GtcResult::Live { order_id, shares, price }) => {
                                            let bet = shares * price;
                                            let _ = store.insert_hongmeng_trade(now, &w.underlying, marker, direction,
                                                price, bet, shares, w.end_ts, &cond, &order_id);
                                            hm_trig.insert(combo);
                                            tracing::info!("hongmeng {marker} PENDING {direction} {:.2}sh@{:.3} (GTC resting) order={order_id} end={}",
                                                shares, price, w.end_ts);
                                        }
                                        Err(e) => {
                                            // 下单失败(CLOB 拒绝等):标记本窗口已尝试,避免每分钟重试刷屏
                                            // (executor tracker 对同 condition 已记 FAILED → 重试也 409)。
                                            hm_trig.insert(combo);
                                            tracing::warn!("hongmeng {marker} buy failed: {e}");
                                        }
                                    }
                                } else {
                                    // FOK 与 GTC 使用同一目标规模 VWAP 上限；不足深度已被上游拒绝。
                                    match hm_pb.place_buy_limit(&buy_asset, &cond, sh, limit).await {
                                        Ok(f) => {
                                            let cost = f.size * f.price;
                                            let _ = store.insert_hongmeng_trade(now, &w.underlying, marker, direction,
                                                f.price, cost, f.size, w.end_ts, &cond, "");
                                            hm_trig.insert(combo);
                                            tracing::info!("hongmeng {marker} BUY {direction} {:.2}sh@{:.3} ${cost:.2} end={} (thr={threshold:.3} yes={yes_prob:.3})",
                                                f.size, f.price, w.end_ts);
                                        }
                                        Err(e) => tracing::warn!("hongmeng {marker} buy failed: {e}"),
                                    }
                                }
                            }
                        }
                    }
                    // 中途止盈(2026-08-11):当前 side 的 OPEN 持仓,已成交(executor /positions 有)且
                    // 持有 token 的 bid ≥ take_profit_usdc(且不在窗口最后 take_profit_last_s 秒)
                    // → 按 bid 市价卖出锁利。方向动态:up 侧查 Yes、down 侧查 No(基于持仓 token
                    // 价格,不写死方向)。paper 无持仓 → no-op。所有 DB 错误仅告警(不退出引擎)。
                    let tp = cfg.hongmeng.take_profit_usdc;
                    // 止盈独立采样器:按 take_profit_sample_s 秒节流(买入评估仍每分钟一次,
                    // 止盈需要更高频抓尾盘 0.40 交叉)。key=(window_end,underlying,side)。
                    let tp_key = (w.end_ts, w.underlying.clone(), side.clone());
                    let last_tp = hm_tp_last.get(&tp_key).copied().unwrap_or(0);
                    if tp > 0.0 && hm_pb.is_live() && hm_target_under
                       && now - last_tp >= cfg.hongmeng.take_profit_sample_s
                       && w.end_ts - now > cfg.hongmeng.take_profit_last_s
                       && book.best_bid >= tp
                    {
                        hm_tp_last.insert(tp_key.clone(), now);
                        let held_dir = if side == "up" { "Yes" } else { "No" };
                        if let Ok(open_pos) = store.open_hongmeng_trades(w.end_ts, &w.underlying) {
                            let mine: Vec<(i64, f64, String)> = open_pos.into_iter()
                                .filter(|(_, _, d, _, _, _, _)| d == held_dir)
                                .map(|(id, _, _, _, _, shares, cond)| (id, shares, cond))
                                .collect();
                            if !mine.is_empty() {
                                if let Ok(positions) = hm_pb.get_positions().await {
                                    for (id, shares, cond) in mine {
                                        let Some(pos) = positions.iter().find(|p| p.condition_id == cond) else { continue };
                                        match hm_pb.place_sell(&pos.asset, &cond, pos.size.min(shares), book.best_bid).await {
                                            Ok(f) => {
                                                let proceeds = f.size * f.price;
                                                let cost = f.size * pos.avg_price;
                                                // 成本:resting 挂单成交(有 order_id)broker 未扣,补扣;
                                                // immediate 成交已扣,不再扣。
                                                if store.trade_order_id(id).ok().flatten().is_some() {
                                                    hm_pb.set_cash(hm_pb.cash() - cost);
                                                }
                                                let net = proceeds - cost;
                                                if store.sold_hongmeng_trade(id, net).is_err() {
                                                    tracing::warn!("hongmeng take-profit mark SOLD failed id={id}");
                                                }
                                                let (rday, rpnl, rcool) = risk_mirror(&risk_a, &cfg.strategy, now, net);
                                                if store.save_risk(rday, rpnl, rcool).is_ok() {
                                                    risk_a.day = rday; risk_a.daily_pnl = rpnl; risk_a.cooldown_until = rcool;
                                                }
                                                tracing::info!("hongmeng {held_dir} {} end={} TAKE-PROFIT {:.2}sh@{:.3} net=${net:.2} cost=${cost:.2}",
                                                    w.underlying, w.end_ts, f.size, f.price);
                                            }
                                            Err(e) => tracing::warn!("hongmeng {held_dir} take-profit sell failed: {e}"),
                                        }
                                    }
                                }
                            }
                        }
                    }
                    }
                }

                // --- comeback 6 路矩阵路径(cb_enabled=true 时走此分支,跳过扫尾信号链路)---
                // recorder 跟踪每期每方向盘中最低 best_ask(数据积累,无论是否交易都跑);
                // 6 路并行:CMA/CMAS(无门 baseline) + CMCB/CMCE/CMCBS/CMCES(订单流反转门,品种专属)。
                // 共享单 PaperBroker($10000 现金池),6 路按 marker 区分 + sim_pnl.strategy 列归因。
                // 止血:只买 up(down 只 update_lowest 跟阈值,不交易)。
                if let Some(ref cb) = cb_cfg {
                    // (1) 数据积累:recorder 跟踪每方向盘中最低 best_ask(up/down 都要,winner 视角)。
                    recorder.update_lowest(&w.underlying, w.end_ts, &side, Some(ask), now);
                    // (2) 维护中间价 ring buffer(订单流反转门的动量输入)。
                    let mid = (book.best_bid + ask) / 2.0;
                    mid_bufs.entry(asset_id.clone())
                        .or_insert_with(|| orderflow::MidRingBuffer::new(cfg.orderflow.mid_window))
                        .push(mid);

                    let cb_book_key = (w.end_ts, w.underlying.clone(), side.clone());
                    let cb_updates = cb_books.get(&cb_book_key).map(|b| b.updates.saturating_add(1)).unwrap_or(1);
                    cb_books.insert(cb_book_key, hongmeng::BookSnapshot {
                        best_bid: book.best_bid, asks: book.ask_levels.clone(), observed_ts: now, updates: cb_updates,
                    });
                    cb_books.retain(|(window_end, _, _), _| *window_end >= now - 600);
                    // P0:完整双边路径与旧规则影子评估。P15、回升与订单流均只作为
                    // 可回放特征，不能由此分支返回真实订单。即使没有赢家 P15(冷启动/缺失)，
                    // 也记录观测，避免再次把“触发样本”误当成完整训练集。
                    let shadow_threshold = match store.load_comeback_threshold(&w.underlying) {
                        Ok(value) => value.map(|(p, _)| p),
                        Err(e) => {
                            tracing::warn!("comeback shadow threshold load {} failed: {e}", w.underlying);
                            None
                        }
                    };
                    let shadow_low = cb_shadow_low.entry(asset_id.clone()).or_insert(ask);
                    if ask < *shadow_low {
                        *shadow_low = ask;
                    }
                    let shadow_orderflow = {
                        let mids = mid_bufs.get(&asset_id).expect("mid buffer just inserted");
                        cfg.orderflow.enabled && matches!(
                            orderflow::reversal_confirmed(
                                book.cum_bid_depth, book.cum_ask_depth, mids,
                                &orderflow::OrderFlowCfg {
                                    theta_depth: cfg.orderflow.theta_depth,
                                    n_levels: cfg.orderflow.n_levels,
                                    mid_window: cfg.orderflow.mid_window,
                                    mid_eps: cfg.orderflow.mid_eps,
                                },
                            ),
                            orderflow::ReversalDecision::Confirmed,
                        )
                    };
                    let shadow_assessment = comeback_shadow::assess(
                        ask, shadow_threshold, *shadow_low, cb.revert, shadow_orderflow,
                    );
                    let cb_execution_cfg = hongmeng::ExecutionCfg {
                        min_shares: cfg.comeback.min_shares,
                        price_floor: cfg.comeback.price_floor,
                        price_cap: cfg.comeback.price_cap,
                        target_notional_usdc: cfg.comeback.target_notional_usdc,
                        max_order_notional_usdc: cfg.comeback.max_order_notional_usdc,
                        book_max_age_s: cfg.comeback.book_max_age_s,
                        book_parity_tolerance: cfg.comeback.book_parity_tolerance,
                        book_stability_updates: cfg.comeback.book_stability_updates,
                    };
                    let up_book = cb_books.get(&(w.end_ts, w.underlying.clone(), "up".to_string()));
                    let down_book = cb_books.get(&(w.end_ts, w.underlying.clone(), "down".to_string()));
                    let candidate_side = if side == "up" { "Yes" } else { "No" };
                    let relative_rebound_bps = shadow_assessment.rebound_bps;
                    let relative_rebound_ok = relative_rebound_bps >= cfg.comeback.rebound_min_bps
                        && ask - *shadow_low >= cfg.comeback.rebound_min_absolute;
                    let v2_execution = hongmeng::assess_execution(
                        candidate_side, up_book, down_book,
                        shadow_threshold.unwrap_or(cfg.comeback.price_cap), now, cb_execution_cfg,
                    );
                    let shadow_key = (w.end_ts, w.underlying.clone(), side.clone());
                    let previous = cb_shadow_last.get(&shadow_key).copied();
                    if comeback_shadow::should_sample(
                        previous, now, ask, cfg.comeback.observation_interval_s,
                    ) {
                        let (oracle_price, oracle_ts) = {
                            let ps = prices.lock().unwrap();
                            ps.observation(&symbol_for(&w.underlying))
                        };
                        let direction = shared_direction.direction().map(|d| d.as_str().to_string());
                        let direction_aligned = shared_direction.direction().map(|d| d.as_str() == side);
                        let (v2_price, v2_notional, v2_shares, v2_bucket, v2_reason, v2_parity) = match &v2_execution {
                            hongmeng::ExecutionDecision::Eligible { plan, price_bucket, parity_residual } => (
                                Some(plan.vwap), Some(plan.notional_usdc), Some(plan.shares),
                                price_bucket.as_str(), "v2_execution_quality_pass", Some(*parity_residual),
                            ),
                            hongmeng::ExecutionDecision::Skip { price_bucket, reason } =>
                                (None, None, None, price_bucket.as_str(), *reason, None),
                        };
                        let v2_eligible = matches!(v2_execution, hongmeng::ExecutionDecision::Eligible { .. })
                            && relative_rebound_ok && shadow_orderflow && direction_aligned == Some(true);
                        let v2_observation = StrategyShadowObservation {
                            strategy: "comeback_v2".into(), window_end_ts: w.end_ts, underlying: w.underlying.clone(),
                            condition_id: cond.clone(), observed_ts: now,
                            up_ask: up_book.and_then(|snapshot| snapshot.asks.first().map(|(p, _)| *p)),
                            down_ask: down_book.and_then(|snapshot| snapshot.asks.first().map(|(p, _)| *p)),
                            reference_price: w.reference_price, observed_price: oracle_price,
                            data_quality: shared_direction.reason().to_string(),
                            features_json: serde_json::json!({
                                "price_bucket": v2_bucket, "planned_vwap": v2_price,
                                "planned_notional_usdc": v2_notional, "planned_shares": v2_shares,
                                "parity_residual": v2_parity, "running_low": *shadow_low,
                                "relative_rebound_bps": relative_rebound_bps,
                                "relative_rebound_ok": relative_rebound_ok,
                                "orderflow_confirmed": shadow_orderflow,
                                "direction_aligned": direction_aligned,
                                "legacy_p15_feature": shadow_threshold,
                                "v2_execution_reason": v2_reason,
                            }).to_string(),
                        };
                        if let Ok(v2_observation_id) = store.insert_strategy_shadow_observation(&v2_observation) {
                            let v2_decision = StrategyShadowDecision {
                                observation_id: v2_observation_id, strategy: "comeback_v2".into(),
                                window_end_ts: w.end_ts, underlying: w.underlying.clone(), candidate: "rebound_v2".into(),
                                candidate_side: Some(candidate_side.to_string()), intended_price: v2_price,
                                intended_usdc: v2_notional, eligible: v2_eligible,
                                reason: format!("{v2_reason};relative_rebound_ok={relative_rebound_ok};orderflow={shadow_orderflow};direction_aligned={:?}", direction_aligned),
                                decided_ts: now,
                            };
                            if let Err(e) = store.insert_strategy_shadow_decision(&v2_decision) {
                                tracing::warn!("comeback v2 shadow decision write failed: {e}");
                            }
                        } else {
                            tracing::warn!("comeback v2 shadow observation write failed");
                        }
                        let observation = ComebackObservation {
                            window_end_ts: w.end_ts,
                            underlying: w.underlying.clone(),
                            condition_id: cond.clone(),
                            side: side.clone(),
                            observed_ts: now,
                            best_bid: book.best_bid,
                            best_ask: ask,
                            cum_bid_depth: book.cum_bid_depth,
                            cum_ask_depth: book.cum_ask_depth,
                            anchor_price: w.reference_price,
                            anchor_ts: ref_captured_at.get(&asset_id).copied(),
                            oracle_price,
                            oracle_ts,
                            seconds_to_end: w.end_ts - now,
                            winner_p15_feature: shadow_threshold,
                            running_low: *shadow_low,
                            rebound_bps: shadow_assessment.rebound_bps,
                            direction,
                            data_quality: shared_direction.reason().to_string(),
                        };
                        match store.insert_comeback_observation(&observation) {
                            Ok(observation_id) => {
                                let decision = ComebackShadowDecision {
                                    observation_id,
                                    window_end_ts: w.end_ts,
                                    underlying: w.underlying.clone(),
                                    side: side.clone(),
                                    strategy_version: "comeback_legacy_shadow_v1".into(),
                                    price_extreme: shadow_assessment.price_extreme,
                                    rebound_confirmed: shadow_assessment.rebound_confirmed,
                                    orderflow_confirmed: shadow_assessment.orderflow_confirmed,
                                    direction_aligned,
                                    legacy_candidate: shadow_assessment.legacy_candidate,
                                    reason: format!(
                                        "{};direction_quality={}",
                                        shadow_assessment.reason,
                                        shared_direction.reason(),
                                    ),
                                    decided_ts: now,
                                };
                                if let Err(e) = store.insert_comeback_shadow_decision(&decision) {
                                    tracing::warn!("comeback shadow decision write failed: {e}");
                                } else {
                                    cb_shadow_last.insert(shadow_key, (now, ask));
                                }
                            }
                            Err(e) => tracing::warn!("comeback observation write failed: {e}"),
                        }
                    }

                    // 非影子兼容分支保留旧直接下单实现；配置默认与主配置均为 shadow_only，
                    // 因此赢家 P15 不再授权开仓，且本事件会继续流入 sweep。
                    if !cfg.comeback.shadow_only && v2_eligible {
                    // (3) 止血:只买 up。down 方向仅 update_lowest(阈值需 winner 视角)不交易,
                    //     但策略 D 例外(每路独立):某路连胜中断激活后,down 跌入深跌区(<=max_ask)
                    //     时该路买 down shares 股(顺势追反转)。每路各自 marker(CMDA/CMDAS/...)。
                    if side != "up" {
                        // 跟踪 down token 盘中最低价(REV/REVM 触底判断用)。
                        if sd_cfg.enabled {
                            let drmin = down_running_min.entry(asset_id.clone()).or_insert(ask);
                            if ask < *drmin {
                                *drmin = ask;
                            }
                        }
                        if sd_cfg.enabled {
                            let shares = sd_cfg.shares as f64;
                            // 遍历 6 路,各自检查 countdown + 幂等 + 买入(同 down token,不同 marker 归因)。
                            for marker in matrix::ALL_MARKERS {
                                let key = (w.underlying.clone(), marker.to_string());
                                let ds = down_streak.get(&key).copied().unwrap_or(0);
                                let active = won_countdown.get(&key).copied().unwrap_or(0);
                                // ── 顺势:该路 down 连胜>=2 → 买 DSD marker(持续到 down 输)──
                                if ds >= 2 {
                                    let dmarker = dsd_marker(marker);
                                    let combo_ds = (w.end_ts, w.underlying.clone(), dmarker.to_string());
                                    if ask > 0.0 && ask <= sd_cfg.max_ask
                                       && !cmd_trig.contains(&combo_ds) && trading_enabled
                                       && risk_gate!(now)
                                    {
                                        sd_buy_down(&mut pb, &mut store, now, &asset_id, &cond, &w.underlying,
                                                    w.minutes, ask, book.cum_bid_depth, book.cum_ask_depth,
                                                    book.best_ask_size, w.end_ts, dmarker, shares, &side,
                                                    &mut cmd_trig, &mut bought, ds).await;
                                    } else if ask > sd_cfg.max_ask {
                                        log_sig_once!(w, now, cond, asset_id, dmarker, dmarker, "DSD_SKIP",
                                            &format!("down ask={:.3}>max_ask(未深跌)", ask),
                                            ask, book.cum_bid_depth, book.cum_ask_depth);
                                    }
                                }
                                // ── 策略 D:连胜中断 countdown>0 → 买 reverse marker(reverse_enabled 关)──
                                if active > 0 && sd_cfg.reverse_enabled {
                                    let rmarker = reverse_marker(marker);
                                    let combo_d = (w.end_ts, w.underlying.clone(), rmarker.to_string());
                                    if ask > 0.0 && ask <= sd_cfg.max_ask
                                       && !cmd_trig.contains(&combo_d) && trading_enabled
                                       && risk_gate!(now)
                                    {
                                        sd_buy_down(&mut pb, &mut store, now, &asset_id, &cond, &w.underlying,
                                                    w.minutes, ask, book.cum_bid_depth, book.cum_ask_depth,
                                                    book.best_ask_size, w.end_ts, rmarker, shares, &side,
                                                    &mut cmd_trig, &mut bought, active as u32).await;
                                    } else if ask > sd_cfg.max_ask {
                                        // 窗口激活但 down 未跌入深跌区 → 记 skip(诊断用,窗口级节流)。
                                        log_sig_once!(w, now, cond, asset_id, rmarker, rmarker, "CMD_SKIP",
                                            &format!("down ask={:.3}>max_ask(未深跌)", ask),
                                            ask, book.cum_bid_depth, book.cum_ask_depth);
                                    }
                                }
                            }
                        }
                        // ── down comeback:仅午盘 12-18ET 买 down 深跌反弹(00-06ET 已证伪停掉)──
                        // 回测(08-10):CD* down 00-06ET 成交 -175 全红(红盟数据凌晨=YES,方向反了),
                        // 午盘 12-17ET 才打平 +15。up 仅 06-09ET(10-11ET up 亏 -62)。
                        if let Some(cb) = cb_cfg.as_ref() {
                            let eh = et_hour(now);
                            if (eh >= 12 && eh < 18) && trading_enabled {
                                // 公共方向门是对既有 P15 条件的额外约束，不改变其阈值、
                                // 拐点或订单流逻辑；不确定或与 down 候选矛盾即不进入 decide_buy。
                                if !shared_direction.allows(Direction::Down) {
                                    tracing::debug!(
                                        "down comeback: skip {} end={} because shared direction gate={}",
                                        w.underlying, w.end_ts, shared_direction.reason(),
                                    );
                                    continue;
                                }
                                let thr_d = match store.load_comeback_threshold(&w.underlying) {
                                    Ok(opt) => opt.map(|(p, _)| p),
                                    Err(e) => { tracing::warn!("down-comeback load threshold {e}"); None }
                                };
                                if let comeback::ComebackDecision::Buy { stake_usdc, tier: _ } =
                                    comeback::decide_buy(ask, thr_d, false, cb)
                                {
                                    let dm = down_marker(&w.underlying);
                                    let rmin = down_running_min.entry(asset_id.clone()).or_insert(ask);
                                    if ask < *rmin { *rmin = ask; }
                                    let combo_d = (w.end_ts, w.underlying.clone(), dm.to_string());
                                    if ask >= *rmin + cb.revert && !cmd_trig.contains(&combo_d) && risk_gate!(now) {
                                        if let Some(shares) = comeback::shares_for_usdc(stake_usdc, ask) {
                                            sd_buy_down(&mut pb, &mut store, now, &asset_id, &cond,
                                                &w.underlying, w.minutes, ask, book.cum_bid_depth,
                                                book.cum_ask_depth, book.best_ask_size, w.end_ts,
                                                dm, shares, &side, &mut cmd_trig, &mut bought, 1).await;
                                        }
                                    } else if ask < *rmin + cb.revert {
                                        log_sig_once!(w, now, cond, asset_id, dm, dm, "CD_SKIP",
                                            &format!("down拐点未确认 min={:.3}", rmin),
                                            ask, book.cum_bid_depth, book.cum_ask_depth);
                                    }
                                }
                            }
                        }
                        continue;
                    }
                    // ── up comeback 时段门:仅早盘 06-09ET(回测 10-11ET up 亏 -62,收紧到 09)──
                    if !(et_hour(now) >= 6 && et_hour(now) < 9) {
                        tracing::debug!("comeback up skip: 非早盘 et_hour={}", et_hour(now));
                        continue;
                    }
                    // 公共方向门是既有赢家条件化 P15、订单流和拐点门之前的额外约束。
                    // 数据缺失、陈旧、平价或与 up 候选矛盾时不运行策略矩阵，保持 fail-closed。
                    if !shared_direction.allows(Direction::Up) {
                        tracing::debug!(
                            "comeback up: skip {} end={} because shared direction gate={}",
                            w.underlying, w.end_ts, shared_direction.reason(),
                        );
                        continue;
                    }
                    // (4) 阈值读取(动态 p15)。
                    let threshold = match store.load_comeback_threshold(&w.underlying) {
                        Ok(opt) => opt.map(|(p, _)| p),
                        Err(e) => {
                            tracing::warn!("comeback: load threshold {} failed ({e}); skipping", w.underlying);
                            continue;
                        }
                    };
                    // (5) 幂等状态 + 订单流配置 + 6 路决策(纯函数 decide_matrix)。
                    let combo = (w.end_ts, w.underlying.clone());
                    let trig = cb_trig.entry(combo.clone()).or_default();
                    let of_cfg = orderflow::OrderFlowCfg {
                        theta_depth: cfg.orderflow.theta_depth,
                        n_levels: cfg.orderflow.n_levels,
                        mid_window: cfg.orderflow.mid_window,
                        mid_eps: cfg.orderflow.mid_eps,
                    };
                    let mids = mid_bufs.get(&asset_id).expect("mid_bufs just inserted");
                    let outcomes = matrix::decide_matrix(
                        ask, book.cum_bid_depth, book.cum_ask_depth, mids, threshold,
                        &w.underlying, trig, cb, &of_cfg, cfg.orderflow.enabled,
                    );
                    // (5.5) 拐点门(抓最低入场价):decide_matrix 给出 Trade(跌破阈值)后,
                    // 不立即买 —— 更新当期 running_min,等 ask 触底回升(>running_min+revert)才放行。
                    // 逻辑:跌破阈值那一刻 ask = 当前最低候选 → 更新 running_min;
                    //   若 ask > 之前的 running_min + revert → 已触底回升 → 确认拐点,放行买入;
                    //   否则(还在跌 / 回升不足)→ 记 CB_SKIP_PEND 等下一个 book 事件。
                    // 幂等保证:一旦某路成交(cb_trig),decide_matrix 返回 Skip,不重复进拐点门。
                    let has_trade = outcomes.iter().any(|o| matches!(o, matrix::MatrixOutcome::Trade(_)));
                    let bottom_confirmed = if has_trade {
                        // 跌破阈值 → 更新/比较 running_min
                        let rmin = running_min.entry(asset_id.clone()).or_insert(ask);
                        if ask < *rmin {
                            *rmin = ask; // 还在跌,刷新最低
                        }
                        // 拐点:当前 ask 回升超过 running_min + revert(触底反弹确认)
                        ask >= *rmin + cb.revert
                    } else {
                        // 无 Trade(未跌破/已触发/深跌)→ 不涉及拐点门,放行(让 Skip 记录)
                        true
                    };
                    // (5.6) Chainlink 方向门:已去掉(2026-08-08)。up 深跌时 Chainlink 几乎必然在跌
                    // (底层跌 → up 跌),方向门要求涨 = 矛盾 → 拦截 1523+ 次致 ETH/SOL/XRP 0 成交。
                    // 去掉后 comeback 三道门:阈值 p15 + 拐点 + 订单流。
                    let cl_dir_ok = true;
                    // (5.7) 尾盘时间门:已放开(2026-08-08)。数据证明 winner 深跌反弹多发生在
                    // 窗口早中期(前段/中段 >120s),尾盘门(60s)拦掉了早中期深跌确认的机会(693次)。
                    // 不再限制下单时间,让阈值/拐点/Chainlink 方向门决定入场。
                    // (6) 遍历 6 路结果:Skip 记信号;Trade 下单 + 成交后 mark_triggered。
                    for o in &outcomes {
                        let marker = matrix::outcome_marker(o);
                        match o {
                            matrix::MatrixOutcome::Skip { reason, .. } => {
                                let decision = format!("{}_SKIP", marker);
                                log_sig_once!(w, now, cond, asset_id, marker, &format!("{}_T?", marker),
                                    &decision, &reason, ask, book.cum_bid_depth, book.cum_ask_depth);
                            }
                            matrix::MatrixOutcome::Trade(act) => {
                                // 风控门:日停/冷却触发时跳过该路新开仓(继续评估其余路)。
                                if !risk_gate!(now) { continue; }
                                // Chainlink 方向门: comeback 买 up,Chainlink 也应涨。
                                // 方向矛盾或无数据 → 跳过(fail-closed)。
                                if !cl_dir_ok {
                                    log_sig_once!(w, now, cond, asset_id, act.marker,
                                        &format!("{}_T{}", act.marker, act.tier),
                                        &format!("{}_SKIP", act.marker), "chainlink方向矛盾/无数据",
                                        ask, book.cum_bid_depth, book.cum_ask_depth);
                                    continue;
                                }
                                // 拐点门:跌破阈值但未触底回升 → 不买,记 pending 等下个 book 事件。
                                if !bottom_confirmed {
                                    log_sig_once!(w, now, cond, asset_id, act.marker,
                                        &format!("{}_T{}", act.marker, act.tier),
                                        &format!("{}_PEND", act.marker),
                                        &format!("等触底回升(min={:.3} now={:.3})", running_min.get(&asset_id).copied().unwrap_or(ask), ask),
                                        ask, book.cum_bid_depth, book.cum_ask_depth);
                                    continue;
                                }
                                // fail-closed(P0-03): 会话恢复不一致时不开新仓。
                                if !trading_enabled {
                                    log_sig_once!(w, now, cond, asset_id, act.marker,
                                        &format!("{}_T{}", act.marker, act.tier),
                                        &format!("{}_SKIP", act.marker), "trading_disabled",
                                        ask, book.cum_bid_depth, book.cum_ask_depth);
                                    continue;
                                }
                                // 下单:Usdc → place_buy_stake(USDC 语义);Shares → place_buy(份数)。
                                let f = match act.kind {
                                    matrix::BuyKind::Usdc(stake) => {
                                        pb.place_buy_stake(&asset_id, &cond, stake, ask, book.best_ask_size).await
                                    }
                                    // C1 修复:股数档也走 place_buy_stake(stake=n*ask)。
                                    // 旧代码 pb.place_buy(n as f64) 在 sidecar 把 n 当 USDC 额
                                    // → 15股变 $15 单 → @0.10 买 150 股(超买 10 倍)。
                                    // place_buy_stake 统一语义:Paper 内部 shares=stake/price=n*ask/ask=n 股;
                                    // Sidecar 下 n*ask USDC 市价单(@0.10 → $1.50 → 15 股)。
                                    matrix::BuyKind::Shares(n) => {
                                        pb.place_buy_stake(&asset_id, &cond, n as f64 * ask, ask, book.best_ask_size).await
                                    }
                                };
                                let f = match f {
                                    Ok(f) => f,
                                    Err(e) => {
                                        tracing::warn!("comeback {} place_buy failed: {e}", act.marker);
                                        log_sig_once!(w, now, cond, asset_id, act.marker,
                                            &format!("{}_T{}", act.marker, act.tier),
                                            &format!("{}_SKIP", act.marker), "place_buy失败",
                                            ask, book.cum_bid_depth, book.cum_ask_depth);
                                        continue;
                                    }
                                };
                                // 下注下限撤单(对称旧逻辑):USDC 档 cost<$1 / 股数档 <5 股 → 回滚现金,
                                // 不计幂等(下个 book 事件重试)。paper 强制 ≥5 股与实盘一致(spec §7)。
                                let too_small = match act.kind {
                                    matrix::BuyKind::Usdc(_) => f.size * f.price < 1.0,
                                    matrix::BuyKind::Shares(_) => f.size < 5.0,
                                };
                                if too_small {
                                    pb.set_cash(pb.cash() + f.size * f.price);
                                    let why = match act.kind {
                                        matrix::BuyKind::Usdc(_) => format!("成交<${:.2}(深度不足)", f.size * f.price),
                                        matrix::BuyKind::Shares(_) => format!("成交{:.0}股<5(深度不足)", f.size),
                                    };
                                    tracing::debug!(
                                        "comeback {} 撤单 {u} {sh:.2}sh@{p:.3} ${c:.3} ({why})",
                                        act.marker, u = w.underlying, sh = f.size, p = f.price, c = f.size * f.price,
                                    );
                                    log_sig_once!(w, now, cond, asset_id, act.marker,
                                        &format!("{}_T{}", act.marker, act.tier),
                                        &format!("{}_SKIP", act.marker), &why,
                                        f.price, book.cum_bid_depth, book.cum_ask_depth);
                                    continue;
                                }
                                let marker_tier = format!("{}_T{}", act.marker, act.tier);
                                let fill = Fill {
                                    ts: f.ts, condition_id: cond.clone(), asset: asset_id.clone(),
                                    side: marker_tier.clone(), size: f.size, price: f.price,
                                    outcome: side.clone(), window_end_ts: w.end_ts,
                                    underlying: w.underlying.clone(), minutes: w.minutes,
                                };
                                // F4 修复:bought.push + mark_triggered 移入事务成功分支,
                                // 事务回滚时不写内存(避免 phantom insert 致审计断裂)。
                                match store.transaction(|conn| {
                                    Store::insert_fill_conn(conn, &fill)?;
                                    // sim_positions.side 写**裸 marker**(不带 _T{tier}):settle 也写
                                    // 裸 marker,复合 PK (condition_id, side) 下两者命中同一行 →
                                    // settle 原地更新为 WON/LOST。若此处写 marker_T{tier} 而 settle
                                    // 写裸 marker,会变成两行且 BUY 行永远停在 OPEN。tier 信息由
                                    // sim_fills.side(CMA_T2)保留,不丢。
                                    Store::upsert_position_conn(conn, &cond, &asset_id, act.marker,
                                                                f.size, f.price, "OPEN", f.ts, 0)?;
                                    Ok(())
                                }) {
                                    Ok(()) => {
                                        // 成交后置位该 marker 的幂等位(本期此路不再下单)。
                                        let trig = cb_trig.get_mut(&combo).expect("combo just inserted");
                                        matrix::mark_triggered(trig, act.marker);
                                        bought.entry(asset_id.clone())
                                            .or_insert_with(Vec::new)
                                            .push((f.size, f.price, f.ts, act.marker.to_string()));
                                        tracing::info!(
                                            "comeback {m} BUY {side} {:.2}sh@{:.3}=${:.0} tier{} {} end={} thresh={:?} cash={:.2}",
                                            f.size, f.price, f.size * f.price, act.tier, w.underlying, w.end_ts, threshold, pb.cash(),
                                            m = act.marker,
                                        );
                                    }
                                    // H3:事务失败 → 退回已扣现金(place_buy 已扣 cost,事务回滚无持仓)。
                                    Err(e) => {
                                        pb.set_cash(pb.cash() + f.size * f.price);
                                        tracing::warn!("comeback {} buy writes failed (rolled back, cash refunded): {e}", act.marker);
                                    }
                                }
                            }
                        }
                    }
                    // 仅旧非影子兼容分支在完成评估后跳过 sweep。
                    continue;
                    }
                }

                // --- sweep 路径：comeback 影子模式也会继续进入此处。---
                let entry_ok = (w.end_ts - now) <= cfg.strategy.entry_window_s
                    && (now - w.end_ts) <= SETTLE_LAG_S;

                // 追踪 favorite 峰值卖价与方向(未成交窗口分析用:离 0.99 多近)。
                // `w` 是克隆,峰值变化时必须写回 asset_to_ctx,否则退役时读到的是初始值。
                let peak_changed = ask > w.peak_ask;
                if peak_changed { w.peak_ask = ask; }
                if w.fav_side.as_deref() != Some(side.as_str()) {
                    w.fav_side = Some(side.clone());
                }
                if peak_changed {
                    asset_to_ctx.insert(asset_id.clone(), (cond.clone(), w.clone(), side.clone()));
                }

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

                let (ref_price, cl_now, observed_at) = {
                    let ps = prices.lock().unwrap();
                    let (price, updated_at) = ps.observation(&symbol_for(&w.underlying));
                    (w.reference_price, price, updated_at.unwrap_or(0))
                };

                // 入场窗:最后一小段结束前 + 结算滞后的结束后一小段(含"已过名义结束"的买入)。
                if !entry_ok { continue; }
                // 单侧守卫(per-condition):up/down 两个 asset 共享同一 condition_id,各自的
                // WindowState.bought 互相独立 —— 必须在此按 condition 拦住已买侧的另一侧
                // (历史实盘事故:pre-end 买 down 后 post-end 又买 up,双侧持仓必亏)。
                // 此守卫在 `w.bought` 之前,覆盖 pre-end 与 post-end(post-end 走同一
                // compute_signal match)两条买路径。
                if condition_already_bought(&bought_conditions, &cond) { continue; }
                if w.bought { continue; }

                let post_end = now > w.end_ts;
                // 双信号入参(pre/post-end 对缺失 Chainlink feed 的容错,见 signal::buy_signal_inputs):
                //   - pre-end:双信号确认必须同时有 Chainlink 实时价与基准价;任一缺失(RTDS
                //     crypto_prices_chainlink 未覆盖该 underlying)→ 跳过买入并记日志。
                //   - post-end:book-trust 路径不需要 Chainlink(盘口 0.99 favorite 即结果信号);
                //     缺失时用占位符(cl=0.0 / ref=1.0)交给 compute_signal 的 post-end 分支照买。
                // 这使 DOGE/BNB/HYPE 即使无 Chainlink feed 也能在结算滞后窗交易。
                let Some((cl_now, ref_price)) = buy_signal_inputs(post_end, ref_price, cl_now) else {
                    // pre-end 缺双信号入参:无参考价(从未捕获)→ "基准价未捕获"(更具体);
                    // 有参考价但实时 Chainlink 缺失 / 或 both 无 → "无行情源"(underlying 未覆盖)。
                    // 两个原因都 set,pick_miss_reason 只保留更具体的那个。
                    tracing::info!("no chainlink feed for {}; skipping pre-end buy", w.underlying);
                    if ref_price.is_none() {
                        set_miss_reason(&mut asset_to_ctx, &asset_id, MR_REF_NOT_CAPTURED);
                    }
                    set_miss_reason(&mut asset_to_ctx, &asset_id, MR_NO_FEED);
                    continue;
                };

                // 行情新鲜度门控(RTDS 侧,audit P1 "data freshness 门控"):Chainlink 价格
                // 超过 STALE_PRICE_TIMEOUT 未更新时,pre-end 双信号确认依赖 stale 行情(方向
                // 可能已反)→ 整窗跳过 pre-end 买入;post-end(now > end_ts)盘口信任买不依赖
                // Chainlink,照常放行。行情恢复新鲜后自动重新启用。
                if !post_end && prices_stale(now, observed_at, STALE_PRICE_TIMEOUT) {
                    tracing::warn!(
                        "stale chainlink price for {} (updated {}s ago); skipping pre-end buys",
                        w.underlying, now.saturating_sub(observed_at),
                    );
                    continue;
                }

                // 只买盘口 favorite(~price_min 的高价边,唯一可被此区间命中的一侧);低价边(败者,~0.01)
                // 即使 chainlink 误判也绝不买。同时要求基准价足够早捕获(见 signal::entry_gate)。
                // 参考价从未捕获(无 Chainlink feed)且 post-end → book-trust,无基准可校验,放行;
                // pre-end 无参考价由 buy_signal_inputs 拦截,此处防御保留。
                match ref_captured_at.get(&asset_id).copied() {
                    Some(rc) => {
                        if !entry_gate(ask, cfg.strategy.price_min, rc, w.start_ts, w.end_ts) {
                            // 分诊入场门失败:ask 低于 price_min 下界(或 1.0 上界)→ 盘口未到0.99;
                            // 其余为基准价开盘捕获(REF_MAX_LAG_S)或前置(REF_MIN_LEAD_S)失败 → 基准价未捕获。
                            if ask < cfg.strategy.price_min || ask >= 1.0 {
                                set_miss_reason(&mut asset_to_ctx, &asset_id, MR_BOOK_FLOOR);
                            } else {
                                set_miss_reason(&mut asset_to_ctx, &asset_id, MR_REF_NOT_CAPTURED);
                            }
                            continue;
                        }
                    }
                    None if post_end => {
                        tracing::info!("post-end buy without chainlink feed for {} (book-trust)", w.underlying);
                    }
                    None => {
                        // 防御分支(buy_signal_inputs 已拦 pre-end 无参考价;此处双保险)。
                        tracing::info!("no chainlink feed for {}; skipping pre-end buy", w.underlying);
                        set_miss_reason(&mut asset_to_ctx, &asset_id, MR_REF_NOT_CAPTURED);
                        set_miss_reason(&mut asset_to_ctx, &asset_id, MR_NO_FEED);
                        continue;
                    }
                }

                // 对 pre-end 尾盘信号，盘口候选侧必须与统一方向服务一致；
                // post-end 仍保留原有 book-trust 路径，不以缺失/陈旧的外部行情阻断结算窗口。
                if !post_end {
                    let Some(candidate_direction) = Direction::from_str(&side) else {
                        tracing::warn!("sweep: invalid market side {side}");
                        continue;
                    };
                    if !shared_direction.allows(candidate_direction) {
                        tracing::debug!(
                            "sweep: skip {} {} end={} because shared direction gate={}",
                            w.underlying, side, w.end_ts, shared_direction.reason(),
                        );
                        continue;
                    }
                }

                match compute_signal(ask, cl_now, ref_price, cfg.strategy.price_min, &side, now, w.end_ts) {
                    SignalDecision::Buy { side } => {
                        if !trading_enabled {
                            // fail-closed(P0-03): 会话恢复不一致时不开新仓,直到人工处理。
                            continue;
                        }
                        match risk_a.check(&cfg.strategy, now, cfg.strategy.max_size_per_window) {
                            GateResult::Allow => {
                                // TWAP 翻转预警门已退役:6 路矩阵用订单流反转门替代(spec §4 删 B)。
                                // 扫尾路径(cb_enabled=false 时不可达)保留此处的下单逻辑,但移除 twap 依赖。
                                // 实际成交受盘口最优卖价档深度封顶(book.best_ask_size);
                                // 空盘口(ask_size <= 0)→ place_buy 返回 Err,不成交。
                                let f = match pb.place_buy(&asset_id, &cond, cfg.strategy.max_size_per_window, ask, book.best_ask_size).await {
                                    Ok(f) => f,
                                    Err(e) => { tracing::warn!("place_buy failed: {e}"); continue; }
                                };
                                // 原子写:BUY 信号 + fill 一次提交(失败整体回滚,不留半写状态)。
                                let fill = Fill {
                                    ts: f.ts, condition_id: cond.clone(), asset: asset_id.clone(),
                                    side: "BUY".into(), size: f.size, price: f.price,
                                    outcome: side.clone(), window_end_ts: w.end_ts,
                                    underlying: w.underlying.clone(), minutes: w.minutes,
                                };
                                if let Err(e) = store.transaction(|conn| {
                                    Store::record_signal_conn(conn, now, &cond, &asset_id, &side, ask, cl_now, ref_price,
                                                              "BUY", "dual-confirm", &w.underlying, w.minutes)?;
                                    Store::insert_fill_conn(conn, &fill)?;
                                    // P0-02: 记录买入后的现金(equity 曲线在此真实下跌,realized=0)。
                                    // P0-03: 写 OPEN 持仓行(重启恢复的持久化来源,含打开时刻)。
                                    Store::record_pnl_conn(conn, f.ts, 0.0, pb.cash(), "A")?;
                                    Store::upsert_position_conn(conn, &cond, &asset_id, &side, f.size, f.price, "OPEN", f.ts, 0)?;
                                    Ok(())
                                }) {
                                    tracing::warn!("buy writes failed (rolled back): {e}");
                                }
                                // sweep 路径:tag "A"(单策略时 A 即代表该路径,非 CM marker)。
                                bought.entry(asset_id.clone())
                                    .or_insert_with(Vec::new)
                                    .push((f.size, f.price, f.ts, "A".to_string()));
                                bought_conditions.insert(cond.clone());
                                w.bought = true;
                                w.buy_side = Some(side.clone());
                                w.miss_reason = None; // 已成交窗口不记漏单原因(清掉中途累计的拦截原因)
                                asset_to_ctx.insert(asset_id.clone(), (cond.clone(), w.clone(), side.clone()));
                                tracing::info!(
                                    "sim BUY {asset_id} size={:.0} @ {:.3} side={side} (ref={ref_price:.1}, cl={cl_now:.1}) cash={:.2}",
                                    f.size, f.price, pb.cash(),
                                );
                            }
                            GateResult::Reject { reason } => {
                                // 风控门拒绝(日停 / 冷却):盘口与信号都过了,是风控拦下买入 → 最具体原因。
                                set_miss_reason(&mut asset_to_ctx, &asset_id, MR_RISK_BLOCKED);
                                tracing::warn!("reject {cond}: {reason}");
                            }
                        }
                    }
                    SignalDecision::Skip { reason } => {
                        // 把 compute_signal 的 Skip 细分原因映射为漏单原因:
                        //   chainlink contradicts book (pre-end) → 链上方向不符;
                        //   book not at threshold → 盘口未到0.99;其余(no reference 等)→ 基准价未捕获。
                        let mr = match reason.as_str() {
                            "chainlink contradicts book (pre-end)" => MR_CHAINLINK_CONTRADICT,
                            "book not at threshold" => MR_BOOK_FLOOR,
                            _ => MR_REF_NOT_CAPTURED,
                        };
                        set_miss_reason(&mut asset_to_ctx, &asset_id, mr);
                        tracing::info!("skip {cond}: {reason}");
                    }
                }
            }
            MarketEvent::MarketResolved { assets_ids, winning_asset_id } => {
                resolutions += 1;
                tracing::info!(
                    "resolved #{resolutions}: winning {winning_asset_id} assets={}",
                    assets_ids.join(","),
                );
                // --- comeback 结算(cb_enabled=true 时:写 comeback_dist + 更新动态阈值)---
                // 找到 winning_asset_id 对应的 ctx(asset_to_ctx 的 side 字段即 winner 方向:
                // up token 赢 = "up" 方向赢;down token 赢 = "down" 方向赢)。recorder 用 winner_side
                // 取该方向盘中最低 best_ask,写入 comeback_dist;update_threshold 重算 p15。
                if let Some(ref cb) = cb_cfg {
                    if let Some((_cond, w, side)) = asset_to_ctx.get(&winning_asset_id) {
                        let winner_side = side.clone();
                        let yes_final = if winner_side == "up" { 1.0 } else { 0.0 };
                        if let Err(e) = recorder.settle(
                            &store, &w.underlying, w.end_ts, &winner_side, yes_final, now, cb.window,
                        ) {
                            tracing::warn!(
                                "comeback settle failed {} end={}: {e}", w.underlying, w.end_ts,
                            );
                        } else {
                            match store.label_comeback_shadow_window(
                                &w.underlying, w.end_ts, &winner_side, now,
                            ) {
                                Ok(rows) => tracing::info!(
                                    "comeback settle {} end={} winner={} labeled_shadow_observations={rows}",
                                    w.underlying, w.end_ts, winner_side,
                                ),
                                                            Err(e) => tracing::warn!(
                                "comeback shadow label failed {} end={}: {e}",
                                w.underlying, w.end_ts,
                            ),
                        }
                        if let Err(e) = store.label_strategy_shadow_window(
                            "comeback_v2", &w.underlying, w.end_ts, &winner_side, now,
                        ) {
                            tracing::warn!("comeback v2 shadow label failed {} end={}: {e}", w.underlying, w.end_ts);
                        }

                        }
                        // 结算后退役旧窗口 tracker(释放内存:该期已结算,tracker 不再需要)。
                        recorder.evict(w.end_ts);
                    }
                }
                // ── 红盟量化(hongmeng)结算:记录期轨迹(winnerMinProb)+ 结算成交 + 更新 streak/阈值 ──
                if hm_enabled {
                    if let Some((_cond, w, side)) = asset_to_ctx.get(&winning_asset_id) {
                        let winner_side = if side == "up" { "Yes" } else { "No" };
                        let period = hm_periods.take(&w.underlying, w.end_ts);
                        let (yes_open, yes_min, yes_max) = match period {
                            Some(p) => (p.yes_open, Some(p.yes_min), Some(p.yes_max)),
                            None => (None, None, None),
                        };
                        // winnerMinProb 口径 = 红盟:winner=Yes → yes_min;winner=No → 1-yes_max。
                        let winner_min_prob = match (winner_side, yes_min, yes_max) {
                            ("Yes", Some(m), _) => m,
                            ("No", _, Some(mx)) => 1.0 - mx,
                            _ => 0.0,
                        };
                        if let Err(e) = store.insert_hongmeng_period(
                            w.end_ts, &w.underlying, winner_side, yes_open, yes_min, yes_max,
                            winner_min_prob, now,
                        ) {
                            tracing::warn!("hongmeng period insert failed {} end={}: {e}", w.underlying, w.end_ts);
                        } else {
                            if let Err(e) = store.label_strategy_shadow_window(
                                "hongmeng_", &w.underlying, w.end_ts, winner_side, now,
                            ) {
                                tracing::warn!(
                                    "hongmeng shadow label failed {} end={}: {e}",
                                    w.underlying, w.end_ts,
                                );
                            }
                            // 结算前核对 GTC 挂单:未成交 → 取消 + CANCELLED,防幻影结算。
                            if let Err(e) = reconcile_hongmeng_pending(&mut store, &mut hm_pb, w.end_ts, &w.underlying).await {
                                tracing::warn!("hongmeng reconcile pending {} end={} failed: {e}", w.underlying, w.end_ts);
                            }
                            match store.settle_hongmeng_window(w.end_ts, &w.underlying, winner_side) {
                                Ok((n, realized)) => {
                                    // CRITICAL-FIX:赢单必须回补 hm_pb.cash(否则只扣不增,资金单调枯竭)。
                                    hm_pb.set_cash(hm_pb.cash() + realized);
                                    if n > 0 {
                                        // live-only 记账(与 comeback settle 同口径):paper 不记 risk_a,
                                        // 只实盘 hongmeng 的 realized 合并进日停。先算后写,写库成功才 mutate。
                                        if hm_pb.is_live() {
                                            let (rday, rpnl, rcool) = risk_mirror(&risk_a, &cfg.strategy, now, realized);
                                            if store.save_risk(rday, rpnl, rcool).is_ok() {
                                                risk_a.day = rday;
                                                risk_a.daily_pnl = rpnl;
                                                risk_a.cooldown_until = rcool;
                                            } else {
                                                tracing::warn!("hongmeng risk save failed; memory not mutated");
                                            }
                                        }
                                        tracing::info!(
                                            "hongmeng settle {} end={} winner={} settled={n} realized={realized:.2} cash={:.2} daily_pnl={:.2}",
                                            w.underlying, w.end_ts, winner_side, hm_pb.cash(), risk_a.daily_pnl,
                                        );
                                    }
                                }
                                Err(e) => tracing::warn!("hongmeng settle failed {} end={}: {e}", w.underlying, w.end_ts),
                            }
                        }
                        // 趋势策略 streak:最近连续同方向 winner 数(≥2 确认趋势)。
                        let dir = winner_side.to_string();
                        let (last, count) = hm_streak.get(&w.underlying).cloned().unwrap_or(("Yes".to_string(), 0));
                        let new_count = if last == dir { count + 1 } else { 1 };
                        hm_streak.insert(w.underlying.clone(), (dir, new_count));
                        // 更新红盟阈值(P15 of winnerMinProb,50 期)。
                        if let Err(e) = hongmeng::update_threshold(&store, &w.underlying, 50, now) {
                            tracing::warn!("hongmeng threshold update failed {}: {e}", w.underlying);
                        }
                        hm_ctx.remove(&(w.end_ts, w.underlying.clone()));
                        // eval 键含 side:窗口结算时清掉 up/down 两个方向。
                        hm_eval_min.remove(&(w.end_ts, w.underlying.clone(), "up".into()));
                        hm_eval_min.remove(&(w.end_ts, w.underlying.clone(), "down".into()));
                        tracing::info!("hongmeng settle {} end={} winner={} wmp={:.3} streak={}",
                            w.underlying, w.end_ts, winner_side, winner_min_prob, new_count);
                    }
                }
                // 策略 D 每路独立 streak/countdown 维护 —— 在下方 per-position 结算循环里,
                // 按各 marker 实际成交的 WON/LOST 更新(未成交的路不计入,体现各路真实表现)。
                // 一个 market_resolved 覆盖窗口内全部 token(up/down);逐个结算 bought 中命中的
                // 持仓。双策略:bought[asset] 是 Vec<(size,price,ts,tag)>,每个持仓独立结算
                // (各自 risk_a/risk_b + strategy 列)。历史 bug:旧解析读单个 `asset_id`
                // (事件里无该字段 → 空串),bought.remove 永不命中 → 现已改用 `assets_ids` 数组。
                for asset_id in &assets_ids {
                    let Some(positions) = bought.remove(asset_id) else { continue };
                    // 同一 asset 可能有多笔持仓(6 路各一),逐笔结算。
                    for (size, price, opened_ts, tag) in positions {
                        // 我们持有该 asset 的 shares:赢 = 每 share 返 $1;输 = 全损。
                        let won = winning_asset_id == *asset_id;
                        let pnl = if won {
                            size * (1.0 - price)
                        } else {
                            -size * price
                        };
                        // H2 修复:写库-first(对齐 settle_orphan_commit)。先纯计算 cash/risk 镜像,
                        // 事务成功后才 mutate pb.cash / risk_a,事务回滚则现金与风控都不动。
                        let equity_after = settle_cash(pb.cash() + size * price, size, price, won);
                        let cond_for_redeem = asset_to_ctx.get(asset_id).map(|(cond, _, _)| cond.clone());
                        // strategy 列值:marker(CMA/CMAS/CMCB/CMCE/CMCBS/CMCES/CMD + 反向 marker);恢复兜底/非 CM → "A"。
                        let strat = if matrix::ALL_MARKERS.contains(&tag.as_str())
                            || REVERSE_MARKERS.contains(&tag.as_str())
                            || DSD_MARKERS.contains(&tag.as_str())
                            || tag.starts_with("CD") {
                            tag.as_str()
                        } else { "A" };
                        // 策略 D 每路独立 streak/countdown:只对 6 路 comeback(非反向)的仓位更新。
                        // 该路 WON → streak++;LOST → 若 streak>=1 激活该路反向(countdown=2→本期-1=1),streak 归零。
                        // 反向单(CMDA 等)本身不更新 streak(它是 countdown 的产物)。
                        if sd_cfg.enabled && matrix::ALL_MARKERS.contains(&tag.as_str()) {
                            if let Some((_, w, _)) = asset_to_ctx.get(asset_id) {
                                let key = (w.underlying.clone(), tag.clone());
                                if won {
                                    *won_streak.entry(key.clone()).or_insert(0) += 1;
                                } else {
                                    let s = won_streak.get(&key).copied().unwrap_or(0);
                                    won_streak.insert(key.clone(), 0);
                                    if s >= 1 && sd_cfg.reverse_enabled {
                                        won_countdown.insert(key.clone(), 2);
                                        tracing::info!(
                                            "strategy_d: {} {} 连胜{}中断 → 激活反向{}",
                                            w.underlying, tag, s, reverse_marker(&tag),
                                        );
                                    }
                                }
                                // 统一递减该路 countdown(激活当期 2→1,之后每期 -1 到 0)
                                if let Some(c) = won_countdown.get_mut(&key) {
                                    if *c > 0 { *c -= 1; }
                                }
                                // down 顺势 streak:该路 up 输(=down 赢)→ down_streak++;
                                // up 赢(=down 输)→ down_streak=0(down 连胜断)。>=2 时 Book 顺势买 down。
                                if won {
                                    down_streak.insert(key.clone(), 0);
                                } else {
                                    *down_streak.entry(key.clone()).or_insert(0) += 1;
                                }
                            }
                        }
                        // risk 镜像(纯计算,对齐 settle_orphan_commit:day 跨日重置/daily_pnl 累加/亏损冷却)。
                        // live-only:paper 引擎(pb 非 sidecar)不记 risk_a,避免污染实盘日停门。
                        let live = pb.is_live();
                        let (rday, rpnl, rcool) = risk_mirror(&risk_a, &cfg.strategy, now, pnl);
                        let write_res = store.transaction(|conn| {
                            Store::record_pnl_conn(conn, now, pnl, equity_after, strat)?;
                            if live { Store::save_risk_conn(conn, rday, rpnl, rcool)?; }
                            let (cond, w, _side) = asset_to_ctx.get(asset_id).ok_or_else(|| {
                                anyhow::anyhow!("settle {asset_id} [{tag}]: no ctx")
                            })?;
                            let status = if pnl >= 0.0 { "WON" } else { "LOST" };
                            Store::record_signal_conn(conn, now, cond, asset_id, strat,
                                                      price, 0.0, 0.0, status,
                                                      &format!("pnl={pnl:.2}"), &w.underlying, w.minutes)?;
                            Store::upsert_position_conn(conn, cond, asset_id, strat, size, price,
                                                        status, opened_ts, now)?;
                            tracing::info!("settle {cond} [{tag}] status={status} pnl={pnl:.2} cash={equity_after:.2}");
                            Ok(())
                        });
                        if write_res.is_ok() {
                            // 事务提交成功 → 现在 mutate 内存(现金 + risk),与持久化快照一致。
                            pb.set_cash(equity_after);
                            if live {
                                risk_a.day = rday;
                                risk_a.daily_pnl = rpnl;
                                risk_a.cooldown_until = rcool;
                            }
                            let _ = risk_b;
                            if let Some(cond) = cond_for_redeem {
                                if pb.is_live() {
                                    if let Err(e) = pb.trigger_redeem(&cond, &winning_asset_id).await {
                                        tracing::warn!("redeem trigger for {cond} failed (sidecar will reconcile): {e}");
                                    }
                                }
                            }
                        } else if let Err(e) = write_res {
                            // 事务回滚:现金/risk 不动(写库-first 保证);持仓行保持 OPEN,重启走孤儿结算。
                            tracing::warn!("settle writes failed (rolled back, cash/risk untouched): {e}");
                        }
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
            miss_reason: None,
            peak_ask: 0.0,
            fav_side: None,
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
        let mut bought: HashMap<String, Positions> = HashMap::from([
            ("retained".into(), vec![(250.0, 0.99, 470, "A".to_string())]),
            ("orphan".into(), vec![(100.0, 0.90, 430, "A".to_string())]),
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
        let mut bought: HashMap<String, Positions> = HashMap::new();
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
        let mut bought: HashMap<String, Positions> = HashMap::from([
            ("bought_fav".into(), vec![(250.0, 0.99, 280, "A".to_string())]),
        ]);
        let cls = classify_stale(&stale, &old, &mut bought, 350, 95);
        let mut retained = cls.retained.clone();
        retained.sort();
        assert_eq!(retained, vec!["bought_fav", "not_bought_fav", "not_bought_stale"]);
        assert!(cls.to_unsub.is_empty());
        assert_eq!(cls.refund, 0.0);
        assert!(bought.contains_key("bought_fav"));

        // 同一批资产,now=396 已过窗(> 395)→ 未买入的退订,已买入的孤儿退款 size*price。
        let mut bought2: HashMap<String, Positions> = HashMap::from([
            ("bought_fav".into(), vec![(250.0, 0.99, 280, "A".to_string())]),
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

    #[test]
    fn settle_cash_comeback_buy_low_price_win() {
        // comeback 低价买入场景(spec §6):5 股 @0.10 → 赢 +0.90/股 = 4.5 净利。
        // settle_cash 以买入前现金(此处 10000)为输入,胜者入账赎回值 size(=5)。
        // 结算后现金 = 10000 + 5 = 10005;净利 = size*(1-price) = 5*0.9 = 4.5。
        let cash_before = 10000.0;
        let size = 5.0;
        let price = 0.10;
        // 模拟 place_buy 已扣成本:cash_after_buy = cash_before - size*price。
        let cash_after_buy = cash_before - size * price;
        // settle_cash 入参 = cash_after_buy + size*price(加回成本,以买入前余额为基准)。
        let won_cash = settle_cash(cash_after_buy + size * price, size, price, true);
        assert!((won_cash - (cash_before + size * (1.0 - price))).abs() < 1e-6); // 10004.5
        assert!((won_cash - cash_after_buy).abs() - size < 1e-6); // 增量 = size = 5
    }

    #[test]
    fn settle_cash_comeback_buy_low_price_loss() {
        // comeback 低价买入败者:5 股 @0.10 → 全损 -0.10/股 = -0.5 净损。
        // 败者赎回 0,结算后现金 = 买入后现金(已扣成本)= 9999.5。
        let cash_before = 10000.0;
        let size = 5.0;
        let price = 0.10;
        let cash_after_buy = cash_before - size * price;
        let lost_cash = settle_cash(cash_after_buy + size * price, size, price, false);
        assert!((lost_cash - cash_after_buy).abs() < 1e-6); // 9999.5
        assert!((lost_cash - (cash_before - size * price)).abs() < 1e-6);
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

    // --- P0-01: resolution_winner 解析 CLOB /markets/{condition_id} 响应 ---

    #[test]
    fn resolution_winner_finds_explicit_winner_flag() {
        // CLOB 结算后形态:token.winner 布尔标出胜者。
        let json = r#"{"closed":true,"tokens":[
            {"token_id":"A","outcome":"Up","price":0,"winner":false},
            {"token_id":"B","outcome":"Down","price":1,"winner":true}
        ]}"#;
        assert_eq!(resolution_winner(json, &["Up".into(), "Down".into()]), Some("B".into()));
    }

    #[test]
    fn resolution_winner_finds_scalar_outcome_prices() {
        // 每 token 标量 outcomePrices:"1" 为胜者。
        let json = r#"{"tokens":[
            {"token_id":"A","outcome":"Up","outcomePrices":"0"},
            {"token_id":"B","outcome":"Down","outcomePrices":"1"}
        ]}"#;
        assert_eq!(resolution_winner(json, &[]), Some("B".into()));
    }

    #[test]
    fn resolution_winner_gamma_aligned_arrays() {
        // gamma 形态:市场级 clobTokenIds + outcomePrices(JSON 数组字符串,索引对齐 outcomes)。
        let json = r#"{"conditionId":"c","clobTokenIds":"[\"A\",\"B\"]","outcomes":"[\"Up\",\"Down\"]","outcomePrices":"[\"0\",\"1\"]"}"#;
        assert_eq!(resolution_winner(json, &["Up".into(), "Down".into()]), Some("B".into()));
    }

    #[test]
    fn resolution_winner_outcome_name_cross_ref() {
        // token 带 outcome 名 + 市场级 prices 数组与 outcomes 对齐 → 按获胜名回查 token_id。
        let json = r#"{"outcomePrices":"[\"0\",\"1\"]","tokens":[
            {"token_id":"A","outcome":"Up"},
            {"token_id":"B","outcome":"Down"}
        ]}"#;
        assert_eq!(resolution_winner(json, &["Up".into(), "Down".into()]), Some("B".into()));
    }

    #[test]
    fn resolution_winner_none_when_unresolved() {
        // 未结算(0.5/0.5)或无 winner 标记 → None(调用方回退退款)。
        let flat = r#"{"tokens":[
            {"token_id":"A","outcomePrices":"0.5"},
            {"token_id":"B","outcomePrices":"0.5"}
        ]}"#;
        assert_eq!(resolution_winner(flat, &[]), None);
        let no_winner = r#"{"closed":true,"tokens":[
            {"token_id":"A","outcome":"Up","winner":false},
            {"token_id":"B","outcome":"Down","winner":false}
        ]}"#;
        assert_eq!(resolution_winner(no_winner, &["Up".into(), "Down".into()]), None);
    }

    #[test]
    fn resolution_winner_malformed_returns_none() {
        assert_eq!(resolution_winner("not json", &[]), None);
        assert_eq!(resolution_winner("{}", &[]), None);
        assert_eq!(resolution_winner(r#"{"tokens":"nope"}"#, &[]), None);
    }

    // --- P0-01: classify_stale 产出孤儿明细 ---

    #[test]
    fn classify_stale_emits_orphan_details_for_recovery() {
        // orphan(end_ts=400,买过)结算窗过 → 进入 orphans 明细(携带 condition/side/end_ts),
        // 供 roll_window 经 CLOB 解析真实结果;retained 仍在窗内不进 orphans。
        let old = HashMap::from([
            ("retained".into(), ("c1".to_string(), ws(200, Some(0.5), true), "up".to_string())),
            ("orphan".into(), ("c2".to_string(), ws(100, Some(0.5), true), "up".to_string())),
        ]);
        let mut bought: HashMap<String, Positions> = HashMap::from([
            ("retained".into(), vec![(250.0, 0.99, 470, "A".to_string())]),
            ("orphan".into(), vec![(100.0, 0.90, 430, "A".to_string())]),
        ]);
        let stale: Vec<String> = vec!["retained".into(), "orphan".into()];
        let cls = classify_stale(&stale, &old, &mut bought, 500, 60);
        // retained: end_ts=500, 结算窗到 560(未过)→ 保留;orphan: end_ts=400 → 孤儿。
        assert_eq!(cls.orphans.len(), 1);
        let op = &cls.orphans[0];
        assert_eq!(op.asset, "orphan");
        assert_eq!(op.condition_id, "c2");
        assert_eq!(op.size, 100.0);
        assert_eq!(op.price, 0.90);
        assert_eq!(op.opened_ts, 430);
        assert_eq!(op.end_ts, 400);
        // 回退口径仍按 size*price 给出(供测试/日志)。
        assert!((cls.refund - 90.0).abs() < 1e-6);
        assert!(!bought.contains_key("orphan"));
        assert!(bought.contains_key("retained"));
    }

    // --- P0-03: 恢复的 OPEN 持仓是否仍可结算 ---

    #[test]
    fn position_still_settleable_within_window() {
        assert!(position_still_settleable(154, 60, 95));  // 窗内
        assert!(position_still_settleable(155, 60, 95));  // 边界 == end+lag
    }

    #[test]
    fn position_still_settleable_past_or_unknown() {
        assert!(!position_still_settleable(156, 60, 95)); // 窗已过
        assert!(!position_still_settleable(1000, 0, 95)); // end_ts 未知(0)→ 保守不可结算
    }

    // --- P0-04: kill-switch 停止文件检测 ---

    #[test]
    fn stop_requested_detects_file_creation_and_removal() {
        // 纯文件存在判定:不存在 → false;创建 → true;删除 → false。
        let mut path = std::env::temp_dir();
        path.push(format!("sweep-stop-test-{}.stp", std::process::id()));
        let p = path.to_string_lossy().to_string();
        let _ = std::fs::remove_file(&p); // 清理上次残留
        assert!(!stop_requested(&p));
        std::fs::write(&p, "stop").unwrap();
        assert!(stop_requested(&p));
        std::fs::remove_file(&p).unwrap();
        assert!(!stop_requested(&p));
    }

    // --- Phase 0 fix round 1 ---

    fn test_strategy() -> Strategy {
        Strategy { price_min: 0.99, entry_window_s: 10, max_size_per_window: 100.0,
                   daily_stop: 200.0, cooldown_after_loss: 1, only_5m: true }
    }

    fn test_orphan() -> OrphanPosition {
        OrphanPosition { asset: "tokA".into(), condition_id: "condA".into(), side: "up".into(),
                         size: 100.0, price: 0.90, opened_ts: 400, end_ts: 700,
                         underlying: "btc".into(), minutes: 5, strategy: "A".to_string() }
    }

    // P0-04 (Minor 2): 无 OPEN 持仓时也要恢复 risk 快照。recover_session 现无条件调用
    // restore_risk_snapshot(先于 OPEN 持仓早退)—— 否则 kill-switch 的 save_risk 不被读回,
    // daily_pnl / cooldown 重置为 0,daily_stop 静默重新武装。
    #[test]
    fn recover_restores_risk_snapshot_even_without_open_positions() {
        let store = Store::open(":memory:").unwrap();
        store.save_risk(12345, -50.0, 1300).unwrap();
        let mut risk = RiskState::new();
        restore_risk_snapshot(&store, &mut risk).unwrap();
        assert_eq!(risk.day, 12345);
        assert_eq!(risk.daily_pnl, -50.0);
        assert_eq!(risk.cooldown_until, 1300);
        // 快照缺失(全新会话)→ Ok(()) 且不动 risk。
        let store2 = Store::open(":memory:").unwrap();
        let mut risk2 = RiskState::new();
        restore_risk_snapshot(&store2, &mut risk2).unwrap();
        assert_eq!(risk2.day, 0);
        assert_eq!(risk2.daily_pnl, 0.0);
        assert_eq!(risk2.cooldown_until, 0);
    }

    // Minor 3: 写库成功后才提交现金/risk 内存状态;位置被关掉(OPEN 行消失),
    // 重启恢复不会把已结算孤儿当 OPEN 重复结算。
    #[test]
    fn settle_orphan_commit_credits_cash_and_closes_position_on_success() {
        let mut store = Store::open(":memory:").unwrap();
        store.create_python_tables().unwrap();
        let mut risk_a = RiskState::new();
        let mut risk_b = RiskState::new();
        // live-only 记账:用 sidecar broker(is_live=true)才能触发 risk_a 记录。
        let mut pb = AnyBroker::from_mode("sidecar", "http://127.0.0.1:1", "FOK", 10_000.0);
        let op = test_orphan();
        // WON:现金 credit = size(赎回价值),realized = size*(1-price) = 10。
        let res = settle_orphan_commit(&mut store, &mut risk_a, &mut risk_b, &mut pb, &test_strategy(), 800,
                                       &op, "WON", "orphan-recovered", 100.0, 10.0);
        assert!(res.is_ok());
        assert!((pb.cash() - 10100.0).abs() < 1e-9, "cash credited after successful write");
        assert!((risk_a.daily_pnl - 10.0).abs() < 1e-9, "risk_a daily_pnl applied after write");
        // 位置已关掉(无 OPEN 行)→ 重启恢复不重复入账(无双记)。
        assert!(store.load_open_positions().unwrap().is_empty());
    }

    #[test]
    fn settle_orphan_commit_paper_does_not_record_risk() {
        // live-only(2026-08-11):paper 引擎结算不记 risk_a,避免 paper 盈亏污染实盘日停门。
        let mut store = Store::open(":memory:").unwrap();
        store.create_python_tables().unwrap();
        let mut risk_a = RiskState::new();
        let mut risk_b = RiskState::new();
        let mut pb = AnyBroker::from_mode("paper", "http://127.0.0.1:1", "FOK", 10_000.0);
        let op = test_orphan();
        let res = settle_orphan_commit(&mut store, &mut risk_a, &mut risk_b, &mut pb, &test_strategy(), 800,
                                       &op, "WON", "orphan-recovered", 100.0, 10.0);
        assert!(res.is_ok());
        assert!((pb.cash() - 10100.0).abs() < 1e-9, "cash credited regardless of mode");
        assert_eq!(risk_a.daily_pnl, 0.0, "paper must NOT record into risk_a");
    }

    // Minor 3: 写库失败(缺失表 → 事务首写报错整体回滚)→ 现金不记、risk 不动,
    // 位置保持 OPEN,重启会重新按孤儿结算(重试一次,绝不双记)。
    #[test]
    fn settle_orphan_commit_failure_leaves_cash_and_risk_uncredited() {
        // Store::open 只自动创建 risk_state;sim_pnl 等四表缺失 → 事务内首写失败回滚。
        let mut store = Store::open(":memory:").unwrap();
        let mut risk_a = RiskState::new();
        let mut risk_b = RiskState::new();
        let mut pb = AnyBroker::Paper(PaperBroker { cash: 10000.0 });
        let op = test_orphan();
        let res = settle_orphan_commit(&mut store, &mut risk_a, &mut risk_b, &mut pb, &test_strategy(), 800,
                                       &op, "WON", "orphan-recovered", 100.0, 10.0);
        assert!(res.is_err(), "missing tables must fail the tx and roll back");
        assert_eq!(pb.cash(), 10000.0, "cash must NOT be credited on failed write");
        assert_eq!(risk_a.daily_pnl, 0.0, "risk_a must not be mutated on failed write");
        assert_eq!(risk_a.cooldown_until, 0);
    }

    #[test]
    fn risk_mirror_accumulates_losses_and_resets_on_day_boundary() {
        let cfg = test_strategy();
        let mut rs = RiskState::new();
        // 同日内累计
        let (d1, p1, _) = risk_mirror(&rs, &cfg, 1000, 5.0);
        assert_eq!(d1, 0); assert_eq!(p1, 5.0);
        rs.day = d1; rs.daily_pnl = p1;
        let (_, p2, _) = risk_mirror(&rs, &cfg, 2000, -3.0);
        assert_eq!(p2, 2.0);
        rs.daily_pnl = p2;
        // 亏损触发冷却(cooldown_after_loss=1 → +300s)
        let (_, p3, c3) = risk_mirror(&rs, &cfg, 2000, -8.0);
        assert_eq!(p3, -6.0);
        assert_eq!(c3, 2300);
        rs.daily_pnl = p3; rs.cooldown_until = c3;
        // 跨日:daily_pnl 重置为 realized
        let (d4, p4, _) = risk_mirror(&rs, &cfg, 86_401, -50.0);
        assert_eq!(d4, 1);
        assert_eq!(p4, -50.0);
    }

    #[test]
    fn risk_mirror_win_does_not_trigger_cooldown() {
        let cfg = test_strategy();
        let rs = RiskState::new();
        let (_, p, c) = risk_mirror(&rs, &cfg, 100, 10.0);
        assert_eq!(p, 10.0);
        assert_eq!(c, 0, "赢单不应触发冷却");
    }

    // 回归:CD(down comeback)持仓走 settle_orphan_commit 必须关闭 side=CDXR 的 OPEN 行,
    // 而非新建 side=down 幻影 REFUND 行(历史 bug:upsert 用了 op.side=方向"down",
    // 真实买仓 side=CDXR 卡 OPEN、重启重复结算)。验证 signals.side/sim_pnl.strategy=CDXR。
    // 覆盖两来源:(a) roll 路径 op.side="down"(ctx 方向);(b) 恢复路径 op.side="CDXR"(marker)。
    #[test]
    fn settle_orphan_commit_closes_cd_position_via_marker_not_direction() {
        let mk_op = |op_side: &str| OrphanPosition {
            asset: "tokCD".into(), condition_id: "condCD".into(), side: op_side.into(),
            size: 16.72, price: 0.11, opened_ts: 1000, end_ts: 1300,
            underlying: "xrp".into(), minutes: 5, strategy: "CDXR".to_string(),
        };
        for (label, op_side) in [("roll-path", "down"), ("recover-path", "CDXR")] {
            let mut store = Store::open(":memory:").unwrap();
            store.create_python_tables().unwrap();
            // 模拟 comeback down BUY:side=CDXR 的 OPEN 持仓(与生产 BUY 一致)。
            store.upsert_position("condCD", "tokCD", "CDXR", 16.72, 0.11, "OPEN", 1000, 0).unwrap();
            let mut risk_a = RiskState::new();
            let mut risk_b = RiskState::new();
            let mut pb = AnyBroker::Paper(PaperBroker { cash: 10000.0 });
            let op = mk_op(op_side);
            let res = settle_orphan_commit(&mut store, &mut risk_a, &mut risk_b, &mut pb,
                                           &test_strategy(), 1400, &op, "REFUND", "orphan-refund",
                                           16.72 * 0.11, 0.0);
            assert!(res.is_ok(), "{label}: settle should succeed");

            // (1) side=CDXR 行已关闭,无 OPEN。
            assert!(store.load_open_positions().unwrap().is_empty(),
                    "{label}: CDXR position must be closed");
            // (2) 仅 side=CDXR 一行,无 side=down 幻影行。
            let rows: Vec<(String, String)> = store.conn
                .prepare("SELECT side, status FROM sim_positions WHERE condition_id='condCD'").unwrap()
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))).unwrap()
                .map(|r| r.unwrap()).collect();
            assert_eq!(rows.len(), 1, "{label}: expected 1 row, got {rows:?}");
            assert_eq!(rows[0], ("CDXR".to_string(), "REFUND".to_string()),
                       "{label}: row must be (CDXR, REFUND), got {rows:?}");
            // (3) signals.side=CDXR(非 fallback CMA)。
            let sig_side: String = store.conn.query_row(
                "SELECT side FROM signals WHERE condition_id='condCD' AND decision='REFUND'", [], |r| r.get(0)).unwrap();
            assert_eq!(sig_side, "CDXR", "{label}: signals.side={sig_side}");
            // (4) sim_pnl.strategy=CDXR。
            let pnl_strat: String = store.conn.query_row(
                "SELECT strategy FROM sim_pnl WHERE strategy='CDXR'", [], |r| r.get(0)).unwrap();
            assert_eq!(pnl_strat, "CDXR", "{label}: sim_pnl.strategy={pnl_strat}");
        }
    }

    // 回归:marker_prefix 必须识别 CD*(down comeback)前缀。历史 bug:列表缺 CD* → 恢复路径
    // `op.side.starts_with("CD")` 命中后调 marker_prefix 返回兜底 "CMCB" → CD 持仓 orphan
    // settle 写 side=CMCB 行,真实买仓 side=CDB/CDXR 仍卡 OPEN(double-row 复现)。
    #[test]
    fn marker_prefix_recognizes_cd_down_comeback_markers() {
        assert_eq!(marker_prefix("CDB"), "CDB");
        assert_eq!(marker_prefix("CDE"), "CDE");
        assert_eq!(marker_prefix("CDSO"), "CDSO");
        assert_eq!(marker_prefix("CDXR"), "CDXR");
        // 非 CD 前缀行为不变(sweep 方向 → 兜底)。
        assert_eq!(marker_prefix("up"), "CMCB");
        assert_eq!(marker_prefix("down"), "CMCB");
        // 原 CM 前缀仍正确。
        assert_eq!(marker_prefix("CMCB"), "CMCB");
        assert_eq!(marker_prefix("CMSO"), "CMSO");
    }

    // Minor 4: 第一枚 token 缺 token_id(畸形)→ 不得整场中止;继续扫描直到拿到
    // 携带 winner:true 的 token。全畸形 / 无胜者 → None(不 panic)。
    #[test]
    fn resolution_winner_skips_malformed_token_without_aborting() {
        let json = r#"{"tokens":[
            {"outcome":"Up","winner":false},
            {"token_id":"B","outcome":"Down","winner":true},
            {"token_id":"C"}
        ]}"#;
        assert_eq!(resolution_winner(json, &["Up".into(), "Down".into()]), Some("B".into()));
        // 畸形 token 无 winner 标记 + 另一枚无 token_id 可返回 → None。
        let json2 = r#"{"tokens":[
            {"outcome":"Up","winner":false},
            {"token_id":"B","winner":false}
        ]}"#;
        assert_eq!(resolution_winner(json2, &["Up".into(), "Down".into()]), None);
    }

    // --- 多产品 ledger:未成交窗口(missed_windows) ---

    #[test]
    fn classify_stale_marks_never_traded_windows_as_missed() {
        // "never":未买入且 w.bought=false → missed;"settled":w.bought=true(曾成交,已结算)
        // 但无在持 bought 条目 → 退役但不记 missed。两者均过结算窗(end_ts=300, now=500, lag=60)。
        let old = HashMap::from([
            ("never".into(), ("c1".to_string(), ws(100, Some(0.5), false), "up".to_string())),
            ("settled".into(), ("c2".to_string(), ws(100, Some(0.5), true), "down".to_string())),
        ]);
        let mut bought: HashMap<String, Positions> = HashMap::new();
        let stale: Vec<String> = vec!["never".into(), "settled".into()];
        let cls = classify_stale(&stale, &old, &mut bought, 500, 60);
        assert_eq!(cls.to_unsub.len(), 2);
        // 未写任何原因(无盘口事件)→ 默认"无盘口数据(可能断连)"。
        assert_eq!(cls.missed, vec![(100, "btc".to_string(), 5, MR_NO_BOOK.to_string(), 0.0, "".to_string(), true)]);
    }

    #[test]
    fn classify_stale_dedups_missed_by_window_underlying() {
        // up/down 两 asset 共享同一窗口且都未买入 → missed 只记一行(一窗+underlying 一条)。
        let old = HashMap::from([
            ("up".into(), ("c1".to_string(), ws(100, Some(0.5), false), "up".to_string())),
            ("down".into(), ("c2".to_string(), ws(100, Some(0.5), false), "down".to_string())),
        ]);
        let mut bought: HashMap<String, Positions> = HashMap::new();
        let stale: Vec<String> = vec!["up".into(), "down".into()];
        let cls = classify_stale(&stale, &old, &mut bought, 500, 60);
        assert_eq!(cls.missed.len(), 1);
        assert_eq!(cls.missed[0], (100, "btc".to_string(), 5, MR_NO_BOOK.to_string(), 0.0, "".to_string(), true));
    }

    #[test]
    fn record_missed_writes_missed_rows() {
        // record_missed(roll_window 的落库接线)把 classify_stale 产出的 missed 逐条写入,
        // 每窗带具体原因(第 4 元)。
        let mut store = Store::open(":memory:").unwrap();
        let missed = vec![
            (1000, "doge".to_string(), 5, MR_NO_BOOK.to_string(), 0.95, "down".to_string(), true),
            (1100, "hype".to_string(), 5, MR_CHAINLINK_CONTRADICT.to_string(), 0.0, "".to_string(), true),
        ];
        record_missed(&mut store, &missed, 1200);
        let rows = store.missed_windows().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0], (1000, "doge".to_string(), 5, MR_NO_BOOK.to_string(), 1200));
        assert_eq!(rows[1], (1100, "hype".to_string(), 5, MR_CHAINLINK_CONTRADICT.to_string(), 1200));
    }

    // --- 漏单原因(pick_miss_reason / set_miss_reason / classify_stale 透传) ---

    #[test]
    fn pick_miss_reason_first_sets_and_only_more_specific_overrides() {
        // 首次赋值(None)→ 必设。
        assert_eq!(pick_miss_reason(None, MR_NO_BOOK), Some(MR_NO_BOOK.to_string()));
        // 更具体的覆盖(风控拦截 > 盘口未到0.99)。
        assert_eq!(pick_miss_reason(Some(MR_BOOK_FLOOR), MR_RISK_BLOCKED), Some(MR_RISK_BLOCKED.to_string()));
        // 较笼统的不降级:已有更具体原因 → 返回 None(调用方保留原值)。
        assert_eq!(pick_miss_reason(Some(MR_CHAINLINK_CONTRADICT), MR_NO_FEED), None);
        // 同级不覆盖 → None。
        assert_eq!(pick_miss_reason(Some(MR_BOOK_FLOOR), MR_BOOK_FLOOR), None);
    }

    #[test]
    fn pick_miss_reason_full_precedence_order() {
        // 特定性排序(高 → 低):风控拦截 > 链上方向不符 > 盘口未到0.99 > 基准价未捕获 >
        // 无行情源 > 无盘口数据(默认)。索引 i 越小 = 越具体。对任意有序对 (a@i, b@j):
        // 更具体的一方覆盖另一方;同级不覆盖。
        let order = [MR_RISK_BLOCKED, MR_CHAINLINK_CONTRADICT, MR_BOOK_FLOOR,
                     MR_REF_NOT_CAPTURED, MR_NO_FEED, MR_NO_BOOK];
        for (i, a) in order.iter().enumerate() {
            for (j, b) in order.iter().enumerate() {
                if i == j {
                    continue;
                }
                let a_more_specific = i < j;
                assert_eq!(pick_miss_reason(Some(b), a).is_some(), a_more_specific,
                           "overriding {b} with {a} should be {a_more_specific}");
                assert_eq!(pick_miss_reason(Some(a), b).is_some(), !a_more_specific,
                           "overriding {a} with {b} should be {}", !a_more_specific);
            }
        }
        // 同级不覆盖。
        assert_eq!(pick_miss_reason(Some(MR_NO_FEED), MR_NO_FEED), None);
    }

    #[test]
    fn set_miss_reason_writes_window_reason_and_does_not_downgrade() {
        // set_miss_reason(买路径接线)把原因写进 map 里的 WindowState;更具体的覆盖,
        // 较笼统的不降级。
        let mut ctx: HashMap<String, (String, WindowState, String)> = HashMap::new();
        ctx.insert("up".into(), ("c1".into(), ws(100, None, false), "up".into()));
        set_miss_reason(&mut ctx, "up", MR_NO_FEED);
        assert_eq!(ctx["up"].1.miss_reason.as_deref(), Some(MR_NO_FEED));
        set_miss_reason(&mut ctx, "up", MR_RISK_BLOCKED); // 更具体 → 覆盖
        assert_eq!(ctx["up"].1.miss_reason.as_deref(), Some(MR_RISK_BLOCKED));
        set_miss_reason(&mut ctx, "up", MR_NO_BOOK); // 更笼统 → 保留原值
        assert_eq!(ctx["up"].1.miss_reason.as_deref(), Some(MR_RISK_BLOCKED));
        // 不存在的 asset 安全 no-op。
        set_miss_reason(&mut ctx, "ghost", MR_NO_FEED);
    }

    #[test]
    fn classify_stale_bought_window_never_missed() {
        // 已买入的窗口(w.bought=true,即使已结算无在持 bought 条目)→ 退役不记漏单(有成交)。
        let old = HashMap::from([
            ("up".into(), ("c1".to_string(), ws(100, Some(0.5), true), "up".to_string())),
        ]);
        let mut bought: HashMap<String, Positions> = HashMap::new();
        let stale: Vec<String> = vec!["up".into()];
        let cls = classify_stale(&stale, &old, &mut bought, 500, 60);
        assert_eq!(cls.to_unsub, vec!["up"]);
        assert!(cls.missed.is_empty());
    }

    #[test]
    fn classify_stale_defaults_miss_reason_when_no_book_seen() {
        // 窗口从未收到盘口(买路径未写入任何原因)→ 退役默认"无盘口数据(可能断连)"。
        let old = HashMap::from([
            ("up".into(), ("c1".to_string(), ws(100, None, false), "up".to_string())),
        ]);
        let mut bought: HashMap<String, Positions> = HashMap::new();
        let stale: Vec<String> = vec!["up".into()];
        let cls = classify_stale(&stale, &old, &mut bought, 500, 60);
        assert_eq!(cls.missed, vec![(100, "btc".to_string(), 5, MR_NO_BOOK.to_string(), 0.0, "".to_string(), true)]);
    }

    #[test]
    fn classify_stale_carries_specific_miss_reason() {
        // 买路径写入的具体原因(如"链上方向不符")在退役时原样透传到 missed 记录。
        let mut w = ws(100, Some(0.5), false);
        w.miss_reason = Some(MR_CHAINLINK_CONTRADICT.to_string());
        let old = HashMap::from([("up".into(), ("c1".to_string(), w, "up".to_string()))]);
        let mut bought: HashMap<String, Positions> = HashMap::new();
        let stale: Vec<String> = vec!["up".into()];
        let cls = classify_stale(&stale, &old, &mut bought, 500, 60);
        assert_eq!(cls.missed, vec![(100, "btc".to_string(), 5, MR_CHAINLINK_CONTRADICT.to_string(), 0.0, "".to_string(), true)]);
    }

    #[test]
    fn classify_stale_dedup_keeps_more_specific_reason() {
        // 同窗口 up/down 两侧都漏单:一窗一行,保留更具体的原因(链上方向不符 > 盘口未到0.99)。
        let mut up_w = ws(100, Some(0.5), false);
        up_w.miss_reason = Some(MR_CHAINLINK_CONTRADICT.to_string());
        let mut down_w = ws(100, Some(0.5), false);
        down_w.miss_reason = Some(MR_BOOK_FLOOR.to_string());
        let old = HashMap::from([
            ("up".into(), ("c1".to_string(), up_w, "up".to_string())),
            ("down".into(), ("c2".to_string(), down_w, "down".to_string())),
        ]);
        let mut bought: HashMap<String, Positions> = HashMap::new();
        let stale: Vec<String> = vec!["up".into(), "down".into()];
        let cls = classify_stale(&stale, &old, &mut bought, 500, 60);
        assert_eq!(cls.missed.len(), 1);
        assert_eq!(cls.missed[0].3, MR_CHAINLINK_CONTRADICT);
        assert_eq!(cls.missed[0], (100, "btc".to_string(), 5, MR_CHAINLINK_CONTRADICT.to_string(), 0.0, "".to_string(), true));
    }

    // --- Task 6 装配 smoke:comeback 配置加载 + decide_buy 实盘阈值判定 ---

    #[test]
    fn comeback_config_loads_and_decides() {
        // 装配 smoke:config [comeback] 加载 + decide_buy 在实盘阈值下产生 Buy
        let cfg_path = concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml");
        let cfg = Config::load(cfg_path).expect("load config");
        assert!(cfg.comeback.enabled);
        assert!(cfg.comeback.shadow_only, "主配置必须将 comeback 保持在影子模式");
        assert_eq!(cfg.comeback.observation_interval_s, 5);
        let cb_cfg = comeback::ComebackCfg {
            tier1_max: cfg.comeback.tier1_max, tier1_size: cfg.comeback.tier1_size,
            tier2_max: cfg.comeback.tier2_max, tier2_size: cfg.comeback.tier2_size,
            tier3_size: cfg.comeback.tier3_size, window: cfg.comeback.window,
            min_entry_price: cfg.comeback.min_entry_price, revert: cfg.comeback.revert,
        };
        // 旧函数仍可生成研究特征；主循环在 shadow_only=true 时不会使用它创建订单。
        // best_ask=0.10 < 0.15 -> tier1 $5
        // 0.20 在 tier2 区(>= min_entry_price 0.15;止血砍掉 <0.15 深跌死区)
        let d = comeback::decide_buy(0.20, Some(0.345), false, &cb_cfg);
        assert_eq!(d, comeback::ComebackDecision::Buy { stake_usdc: 3.0, tier: 2 });
        // best_ask=0.40 > 阈值 -> Skip
        let d2 = comeback::decide_buy(0.40, Some(0.345), false, &cb_cfg);
        assert!(matches!(d2, comeback::ComebackDecision::Skip{..}));
    }

    #[test]
    fn et_hour_edt_conversion() {
        // EDT = UTC-4(8 月夏令时简化)。now/3600 的 UTC 整点 -> ET = (UTC-4) mod 24。
        assert_eq!(et_hour(10 * 3600), 6);   // UTC 10 -> ET 06(早盘 up 起)
        assert_eq!(et_hour(16 * 3600), 12);  // UTC 16 -> ET 12(午盘 down 起)
        assert_eq!(et_hour(3 * 3600), 23);   // UTC 03 -> ET 23(跨日 -4)
        assert_eq!(et_hour(0), 20);          // UTC 00 -> ET 20
    }

    #[test]
    fn down_marker_by_underlying() {
        assert_eq!(down_marker("btc"), "CDB");
        assert_eq!(down_marker("eth"), "CDE");
        assert_eq!(down_marker("sol"), "CDSO");
        assert_eq!(down_marker("xrp"), "CDXR");
        assert_eq!(down_marker("???"), "CDB");  // 兜底
    }
}

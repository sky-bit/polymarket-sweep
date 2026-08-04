// Task 13: 双信号(盘口 favorite × Chainlink 方向)+ 窗口状态。
//
// 模块声明说明: `market_state` 定义在 crate 根 (src/market_state.rs),
// 因此在 main.rs 声明为根模块,本文件用 `crate::market_state` 引用
// (与 brief 一致)。brief 的测试还引用了 `parse_window`,故 use 语句补上该符号。

// 三个符号统一在此导入并重导出(brief 里 `use` + `pub use` 同时导入 symbol_for
// 会触发 E0252 duplicate import,故合并为单个 pub use)。
pub use crate::market_state::{WindowState, symbol_for, parse_window};

#[derive(Debug, PartialEq)]
pub enum SignalDecision {
    Buy { side: String },
    Skip { reason: String },
}

/// 双信号:盘口 favorite(best_ask ∈ [price_min, 1.0)) × Chainlink 方向一致。
/// favorite_side:盘口低价边("up"/"down")。Chainlink 方向:now < ref => down 赢;now > ref => up 赢。
/// 盘口 favorite 判定:只买 ~price_min 的高价边(胜者),绝不买 ~0.01 的低价边(败者)。
/// price_min 是回测口径的下界(floor):ask >= price_min 即价内,含 0.999 —— 回测成交集中在
/// 0.99 与 0.999,旧逻辑把 price_min 当上界导致 0.999 被漏买;上界取 < 1.0:1.0 买入零边际,永不买。
/// 基准价须在窗口结束前至少提前这么多秒捕获,方向信号才可信。
/// 启动过晚(在最后 60s 内才首次见到窗口)时只看不买,避免 ref≈cl 的抛硬币方向。
pub const REF_MIN_LEAD_S: i64 = 60;
/// 基准价须在窗口开盘后这么短时间内捕获,方向信号才可信。
/// 设计要求基准价在窗口开盘时刻采集;首包迟到 > REF_MAX_LAG_S 即视为错过开盘,
/// 整窗跳过不买(基准可能已滞后数分钟)。
pub const REF_MAX_LAG_S: i64 = 30;

/// 纯函数入场门:盘口 favorite 在价内 `[price_min, 1.0)`(price_min 是回测口径下界,含 0.999)×
/// 基准价在开盘后 `REF_MAX_LAG_S` 内捕获(`ref_captured_at <= start_ts + REF_MAX_LAG_S`)×
/// 基准价离窗口结束足够早(`ref_captured_at <= end_ts - REF_MIN_LEAD_S`)。
/// 三条同时满足才放行;错过开盘捕获(启动过晚/首包过晚)则整窗跳过。
///
/// 注意:门控的是基准价相对 `start_ts`/`end_ts` 的前置,而非相对 `now`;入场窗的结算滞后跨骑
/// (`end_ts - now <= entry_window_s && now - end_ts <= SETTLE_LAG_S`)由主循环保留。
pub fn entry_gate(best_ask: f64, price_min: f64, ref_captured_at: i64, start_ts: i64, end_ts: i64) -> bool {
    let in_range = best_ask >= price_min && best_ask < 1.0;
    let ref_within_max_lag = ref_captured_at <= start_ts + REF_MAX_LAG_S;
    let ref_early_enough = ref_captured_at <= end_ts - REF_MIN_LEAD_S;
    in_range && ref_within_max_lag && ref_early_enough
}

pub fn compute_signal(best_ask_favorite: f64, chainlink_now: f64, reference: f64,
                      price_min: f64, favorite_side: &str, now: i64, end_ts: i64) -> SignalDecision {
    if best_ask_favorite < price_min {
        return SignalDecision::Skip { reason: "book not at threshold".into() };
    }
    if reference <= 0.0 {
        return SignalDecision::Skip { reason: "no reference price".into() };
    }
    // 结算滞后(post-end):盘口 favorite 已到价(>= price_min,含 0.999)本身就是结果信号 —— 成交价已确定,
    // 不再依赖脆弱的实时 Chainlink 方向(RTDS 会把小价格四舍五入到 2 位小数,ref==cl 恒判为 up,
    // 导致下行 favorite 被误杀)。这就是本 bot 在主机会中交易结束后 0.99 favorite 的修复。
    if now > end_ts {
        return SignalDecision::Buy { side: favorite_side.to_string() };
    }
    // 结束前(pre-end):保持双信号确认 —— 盘口 favorite × Chainlink 方向一致才买。
    let chainlink_winner = if chainlink_now >= reference { "up" } else { "down" };
    if chainlink_winner == favorite_side {
        SignalDecision::Buy { side: favorite_side.to_string() }
    } else {
        SignalDecision::Skip { reason: "chainlink contradicts book (pre-end)".into() }
    }
}

/// 计算信号入参(纯函数):给定是否在结算滞后窗(post-end)与 Chainlink 可用性,返回
/// `compute_signal` 所需的 `(chainlink_now, reference)`:
///   - pre-end:双信号确认必须同时有 reference 与实时 Chainlink 价;任一缺失 → None
///     (调用方跳过买入并记 "no chainlink feed for {underlying}")。
///   - post-end:book-trust 路径不需要 Chainlink(盘口 0.99 favorite 即结果信号);缺失时用
///     占位符(chainlink_now=0.0, reference=1.0)。reference 仅用于 `reference <= 0` 的早退
///     判定,取正占位即可放行;chainlink_now 在 post-end 分支完全不被读取。
/// 这是 DOGE/BNB/HYPE 在 RTDS `crypto_prices_chainlink` 未覆盖时仍可交易的关键:pre-end 照常
/// 需要 feed,post-end 则无需 feed 即可买入盘口 favorite。
pub fn buy_signal_inputs(post_end: bool, reference: Option<f64>, chainlink_now: Option<f64>) -> Option<(f64, f64)> {
    if post_end {
        Some((chainlink_now.unwrap_or(0.0), reference.unwrap_or(1.0)))
    } else {
        Some((chainlink_now?, reference?))
    }
}

pub fn window_favorite(window: &WindowState, book: &crate::ws::market::OrderBook) -> Option<String> {
    // 用外部传入的 up/down 两个 asset 的 best_ask 判定(up/down asset id 由上游解析提供)
    let _ = window;
    let _ = book;
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buy_when_book_and_chainlink_agree() {
        // 结束前(pre-end):Down 是 favorite(best_ask 0.99),行情下行(now < ref) -> Buy Down
        let d = compute_signal(0.99, 64000.0, 64010.0, 0.99, "down", 100, 200);
        assert!(matches!(d, SignalDecision::Buy { side } if side == "down"));
    }

    #[test]
    fn skip_when_chainlink_contradicts() {
        // 结束前(pre-end):favorite=Down 但行情上行 -> 跳过
        let d = compute_signal(0.99, 64020.0, 64010.0, 0.99, "down", 100, 200);
        assert!(matches!(d, SignalDecision::Skip{..}));
    }

    #[test]
    fn post_end_buys_book_favorite_even_when_chainlink_flat() {
        // 结算滞后(post-end):XRP 场景 —— RTDS 把价格四舍五入到 2 位小数,ref==cl=1.08,
        // 旧逻辑恒判 up 从而误杀 down favorite。新逻辑:now > end_ts 直接信盘口 → Buy Down。
        let d = compute_signal(0.99, 1.08, 1.08, 0.99, "down", 250, 200);
        assert!(matches!(d, SignalDecision::Buy { side } if side == "down"));
    }

    #[test]
    fn post_end_buys_book_favorite_regardless_of_direction() {
        // 结算滞后(post-end):即使 chainlink 明确反对(up),盘口 down favorite 依然照买。
        let d = compute_signal(0.99, 64020.0, 64010.0, 0.99, "down", 250, 200);
        assert!(matches!(d, SignalDecision::Buy { side } if side == "down"));
    }

    #[test]
    fn parse_window_ok() {
        let w = parse_window("btc-updown-5m-1785762900").unwrap();
        assert_eq!(w.underlying, "btc");
        assert_eq!(w.end_ts - w.start_ts, 300);
    }

    // --- edge cases (self-review) ---

    #[test]
    fn buy_favorite_at_0_999() {
        // 0.999 ∈ [price_min, 1.0):回测成交集中在 0.99 与 0.999,这是旧逻辑(best_ask <= price_min)
        // 漏掉的最常见成交价。price_min=0.99 是下界(floor),0.999 在价内 → Buy + entry_gate 放行。
        let d = compute_signal(0.999, 64000.0, 64010.0, 0.99, "down", 100, 200);
        assert!(matches!(d, SignalDecision::Buy { side } if side == "down"));
        assert!(entry_gate(0.999, 0.99, 1010, 1000, 1300));
    }

    #[test]
    fn reject_ask_below_price_min_floor() {
        // 0.98 < price_min(0.99):低于回测下界,compute_signal Skip、entry_gate 拒绝。
        // 旧逻辑允许 [0.98, 0.99],现改为 [price_min, 1.0) 后 0.98 不再价内。
        assert!(matches!(
            compute_signal(0.98, 64000.0, 64010.0, 0.99, "down", 100, 200),
            SignalDecision::Skip { .. }
        ));
        assert!(!entry_gate(0.98, 0.99, 1010, 1000, 1300));
    }

    #[test]
    fn skip_when_reference_missing() {
        // reference <= 0 -> 无基准价,跳过(即便盘口已到价)
        assert!(matches!(
            compute_signal(0.99, 64000.0, 0.0, 0.99, "down", 100, 200),
            SignalDecision::Skip { .. }
        ));
    }

    // --- buy_signal_inputs: pre/post-end 对缺失 Chainlink feed 的容错 ---

    #[test]
    fn buy_signal_inputs_pre_end_requires_chainlink() {
        // pre-end:reference / chainlink 任一缺失 → None(调用方跳过买入)。
        assert_eq!(buy_signal_inputs(false, Some(64010.0), None), None);
        assert_eq!(buy_signal_inputs(false, None, Some(64000.0)), None);
        assert_eq!(buy_signal_inputs(false, None, None), None);
        // 双全 → 原样透传 (cl, ref)。
        assert_eq!(buy_signal_inputs(false, Some(64010.0), Some(64000.0)), Some((64000.0, 64010.0)));
    }

    #[test]
    fn buy_signal_inputs_post_end_uses_placeholders_when_chainlink_missing() {
        // post-end 且无任何 Chainlink(DOGE/BNB/HYPE 无 feed)→ 占位(cl=0.0, ref=1.0)。
        assert_eq!(buy_signal_inputs(true, None, None), Some((0.0, 1.0)));
        // post-end 仅缺 chainlink_now → cl 占位 0.0,ref 透传。
        assert_eq!(buy_signal_inputs(true, Some(64010.0), None), Some((0.0, 64010.0)));
        // post-end 有 Chainlink → 原样透传。
        assert_eq!(buy_signal_inputs(true, Some(64010.0), Some(64000.0)), Some((64000.0, 64010.0)));
    }

    #[test]
    fn post_end_buys_book_favorite_with_zero_chainlink_sentinel() {
        // 占位 cl=0.0 进入 compute_signal 的 post-end 分支:now > end_ts 直接信盘口 → Buy。
        let d = compute_signal(0.99, 0.0, 1.0, 0.99, "up", 250, 200);
        assert!(matches!(d, SignalDecision::Buy { side } if side == "up"));
        let d = compute_signal(0.99, 0.0, 1.0, 0.99, "down", 250, 200);
        assert!(matches!(d, SignalDecision::Buy { side } if side == "down"));
    }

    #[test]
    fn buy_at_equal_price_flat_market() {
        // best_ask == price_min 视为到价;now == ref 时上边赢(>= 语义)。pre-end 双信号确认。
        let d = compute_signal(0.99, 64010.0, 64010.0, 0.99, "up", 100, 200);
        assert!(matches!(d, SignalDecision::Buy { side } if side == "up"));
    }

    #[test]
    fn parse_window_malformed_slugs() {
        assert!(parse_window("bogus").is_none());
        assert!(parse_window("btc-updown").is_none());
        assert!(parse_window("btc-updown-5m").is_none()); // 缺 start ts
        assert!(parse_window("btc-updown-5m-abc").is_none()); // start 非数字
        assert!(parse_window("btc-updown-xm-123").is_none()); // 时长非数字
    }

    // --- entry_gate (final review): 盘口 favorite 价内 × 基准价开盘捕获 × 基准价提前量 ---
    // 测试窗口:start_ts=1000, end_ts=1300(5 分钟);price_min=0.99 作为价内下界。

    #[test]
    fn entry_gate_rejects_loser_ask() {
        // 败者边 ~0.01,低于 price_min(0.99)下界,绝不买
        assert!(!entry_gate(0.01, 0.99, 1010, 1000, 1300));
    }

    #[test]
    fn entry_gate_accepts_favorite_in_range() {
        // favorite 0.99 ∈ [0.99, 1.0),ref 开盘后 10s 捕获(< REF_MAX_LAG_S=30)-> 接受
        assert!(entry_gate(0.99, 0.99, 1010, 1000, 1300));
    }

    #[test]
    fn entry_gate_rejects_literal_one_no_edge() {
        // 1.0 买入零边际(胜者只返 $1),上界 < 1.0 → 拒绝;0.995 已属价内(>= price_min)。
        assert!(!entry_gate(1.0, 0.99, 1010, 1000, 1300));
        assert!(entry_gate(0.995, 0.99, 1010, 1000, 1300));
    }

    #[test]
    fn entry_gate_rejects_favorite_below_price_min_floor() {
        // 0.95 < price_min(0.99):低于回测下界 → 拒绝,成交价贴近回测口径(>= 0.99,含 0.999)。
        assert!(!entry_gate(0.95, 0.99, 1010, 1000, 1300));
    }

    #[test]
    fn entry_gate_rejects_ref_too_late() {
        // ref 捕获于结束前 59s(< REF_MIN_LEAD_S=60)-> 拒绝(ref≈cl 抛硬币方向)
        assert!(!entry_gate(0.99, 0.99, 1300 - 59, 1000, 1300));
    }

    #[test]
    fn entry_gate_rejects_ref_too_stale_from_open() {
        // ref 捕获于开盘后 60s(> REF_MAX_LAG_S=30),即便离结束还有 240s(lead 满足)
        // 也拒绝 —— 基准已滞后,方向信号不可信。
        assert!(!entry_gate(0.99, 0.99, 1060, 1000, 1300));
    }

    #[test]
    fn entry_gate_accepts_ref_at_max_lag_boundary() {
        // 边界:恰好开盘后 30s 捕获(ref_captured_at == start_ts + REF_MAX_LAG_S)-> 接受
        assert!(entry_gate(0.99, 0.99, 1030, 1000, 1300));
    }

    #[test]
    fn entry_gate_rejects_ref_not_early_enough_lead() {
        // 短窗口(50s):start_ts=1150, end_ts=1200。ref 开盘后 20s(<=30 满足 max-lag)
        // 但离结束仅 30s(< REF_MIN_LEAD_S=60)-> 拒绝 —— lead 约束仍独立生效。
        assert!(!entry_gate(0.99, 0.99, 1170, 1150, 1200));
    }
}

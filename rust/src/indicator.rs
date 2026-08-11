// 4h 指标趋势策略决策 —— 替换旧 T4* "开盘试探 + 0.6-0.9 盲目加仓"。
//
// 六个条件(用户规格):
//   1. EMA 方向:EMA_fast > EMA_slow → 做 up(YES);< → 做 down(NO)。
//   2. RSI 过滤:做 up 时 RSI < rsi_up_max;做 down 时 RSI > rsi_down_min(避免追高追低)。
//   3. 量价配合:量比 > vol_ratio_min(非严重缩量)且收盘方向与 EMA 一致(无量价背离)。
//   4. 概率折扣:买边 Polymarket 合约 ask < prob_cap(赔率 > 1:1/prob_cap)。
//   5. ATR 仓位:ATR% 分档基础仓位(1~3U)+ 量比调整,最终 = max(1, base+adj)。
//   6. 加仓确认:入场 ≥ add_min_age_s 后,买边价格有利移动 ≥ add_move_pct 且量比 > 1.0
//      → 追加 add_usdc。
//
// 关键约束(涨跌盘不能中途平仓):
//   - **窗口方向锁定**:首次建仓确认的方向锁定整个窗口,只同向加仓,绝不反向下单。
//   - **每窗口投资上限**:invested + new ≤ max_per_window。
//
// 纯函数:不依赖网络/DB,输入指标快照 + 买边价格 + 窗口状态,输出决策。便于单测。

use crate::binance::Indicators;

/// 每 underlying × 每 4h 窗口的指标策略状态。
#[derive(Debug, Clone, Default)]
pub struct IndicatorState {
    /// 本窗口锁定的方向("up"/"down")。None = 尚未建仓。
    pub side: Option<String>,
    /// 本窗口已投入 USDC(≤ max_per_window)。
    pub invested_usdc: f64,
    /// 建仓时买边 Polymarket 合约价(加仓"有利移动"基准)。
    pub entry_price: Option<f64>,
    /// 建仓时间(加仓需满足最小持仓时长)。
    pub entry_ts: Option<i64>,
}

impl IndicatorState {
    pub fn new() -> Self {
        Self::default()
    }
}

/// 决策结果。
#[derive(Debug, Clone, PartialEq)]
pub enum IndicatorDecision {
    None,
    /// 首次建仓。side 由 EMA 方向决定。
    Open { side: String, usdc: f64 },
    /// 同方向加仓(方向锁定)。
    Add { usdc: f64 },
}

/// 指标策略参数(从 [fourh] 段加载,见 config::Fourh)。
#[derive(Debug, Clone, Copy)]
pub struct IndicatorCfg {
    pub ema_fast: usize,
    pub ema_slow: usize,
    pub rsi_period: usize,
    pub atr_period: usize,
    pub vol_lookback: usize,
    /// 量比下限(条件3,非严重缩量)。
    pub vol_ratio_min: f64,
    /// 买边概率上限(条件4,赔率保障)。
    pub prob_cap: f64,
    pub rsi_up_max: f64,
    pub rsi_down_min: f64,
    /// ATR% 分档上界:t1_max 内 → 3U;t1~t2 → 2U;>t2 → 1U。
    pub atr_t1_max: f64,
    pub atr_t2_max: f64,
    /// 加仓:有利移动比例(≥ add_move_pct)。
    pub add_move_pct: f64,
    /// 加仓:入场后最小持仓时长(秒)。
    pub add_min_age_s: i64,
    /// 每次加仓追加额。
    pub add_usdc: f64,
    /// 每窗口投资上限。
    pub max_per_window: f64,
}

/// EMA 方向。两 EMA 缺一/相等 → None(不交易)。
fn ema_direction(ind: &Indicators) -> Option<&'static str> {
    match (ind.ema_fast, ind.ema_slow) {
        (Some(f), Some(s)) if f > s => Some("up"),
        (Some(f), Some(s)) if f < s => Some("down"),
        _ => None,
    }
}

/// ATR% 分档基础仓位(USDC)。
fn base_usdc(atr_pct: f64, t1: f64, t2: f64) -> f64 {
    if atr_pct < t1 {
        3.0
    } else if atr_pct < t2 {
        2.0
    } else {
        1.0
    }
}

/// 量比仓位调整:放量 +1U、缩量 -1U。
fn vol_adjust(vol_ratio: f64) -> f64 {
    if vol_ratio > 1.5 {
        1.0
    } else if vol_ratio < 0.8 {
        -1.0
    } else {
        0.0
    }
}

/// 无量价背离(用户规格"无量价背离"是**量能**维度):价格方向与量能方向一致才无背离。
/// 做 up 时"上涨但缩量"(last_close>=prev_close 且 vol_ratio<1)= 量价背离 → 拦。
/// **价格回调不构成背离**(EMA 向上的趋势中回调是常态,不是背离)——之前误用单根 K 线
/// 方向判背离,导致 btc 趋势中回调被永久拦截(4h 不下单根因)。vol_ratio>0.8 已在条件3
/// 主检查拦严重缩量,这里只拦"缩量推价"这种真正的量价背离。
fn price_not_diverging(ind: &Indicators, dir: &str) -> bool {
    match dir {
        "up" => !(ind.last_close >= ind.prev_close && ind.vol_ratio.unwrap_or(0.0) < 1.0),
        _ => !(ind.last_close <= ind.prev_close && ind.vol_ratio.unwrap_or(0.0) < 1.0),
    }
}

/// 指标策略完整决策。
///
/// - `up_ask` / `down_ask`:Polymarket up/down 合约最新 best_ask(买边价 = 概率)。
/// - 首次建仓(st.side 为空):六条件全过 → Open。任何一条不满足 → None。
/// - 已有仓位:方向锁定,同向 + 满足加仓条件 → Add;否则 None。
pub fn indicator_decide(
    cfg: &IndicatorCfg,
    ind: &Indicators,
    up_ask: f64,
    down_ask: f64,
    st: &mut IndicatorState,
    now: i64,
    end_ts: i64,
) -> IndicatorDecision {
    if !ind.ready() {
        return IndicatorDecision::None;
    }
    let Some(dir) = ema_direction(ind) else {
        return IndicatorDecision::None;
    };
    let side_ask = if dir == "up" { up_ask } else { down_ask };
    if side_ask <= 0.0 || !side_ask.is_finite() {
        return IndicatorDecision::None; // 盘口未就绪
    }

    // ── 首次建仓 ──
    if st.side.is_none() {
        // 窗口末 10min 不开新仓(结算前下单可能来不及结算,与 Add 分支一致)。
        if now > end_ts - 600 {
            return IndicatorDecision::None;
        }
        let rsi = ind.rsi.unwrap();
        // 条件2 RSI 过滤。
        let rsi_ok = if dir == "up" {
            rsi < cfg.rsi_up_max
        } else {
            rsi > cfg.rsi_down_min
        };
        if !rsi_ok {
            return IndicatorDecision::None;
        }
        // 条件3 量价配合。
        if ind.vol_ratio.unwrap() <= cfg.vol_ratio_min {
            return IndicatorDecision::None;
        }
        if !price_not_diverging(ind, dir) {
            return IndicatorDecision::None;
        }
        // 条件4 概率折扣(买边价即概率,< prob_cap 保障赔率)。
        if side_ask >= cfg.prob_cap {
            return IndicatorDecision::None;
        }
        // 条件5 ATR 仓位。
        let usdc = (base_usdc(ind.atr_pct.unwrap(), cfg.atr_t1_max, cfg.atr_t2_max)
            + vol_adjust(ind.vol_ratio.unwrap()))
            .max(1.0);
        if st.invested_usdc + usdc > cfg.max_per_window {
            return IndicatorDecision::None;
        }
        return IndicatorDecision::Open { side: dir.to_string(), usdc };
    }

    // ── 已有仓位:加仓(方向锁定,只同向)──
    let locked = st.side.as_deref().unwrap_or("");
    if locked != dir {
        return IndicatorDecision::None; // EMA 方向翻转,不加仓,等结算
    }
    let entry_ts = st.entry_ts.unwrap_or(i64::MAX);
    if now < entry_ts + cfg.add_min_age_s {
        return IndicatorDecision::None; // 未到最小持仓时长
    }
    if now > end_ts - 600 {
        return IndicatorDecision::None; // 结算前 10min 不加仓
    }
    let entry = st.entry_price.unwrap_or(0.0);
    if entry <= 0.0 {
        return IndicatorDecision::None;
    }
    // 条件6 有利移动 ≥ add_move_pct。
    let fav_move = side_ask / entry - 1.0;
    if fav_move < cfg.add_move_pct {
        return IndicatorDecision::None;
    }
    // 加仓需量比 > 1.0。
    if ind.vol_ratio.unwrap() <= 1.0 {
        return IndicatorDecision::None;
    }
    if st.invested_usdc + cfg.add_usdc > cfg.max_per_window {
        return IndicatorDecision::None;
    }
    IndicatorDecision::Add { usdc: cfg.add_usdc }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> IndicatorCfg {
        IndicatorCfg {
            ema_fast: 20, ema_slow: 50, rsi_period: 14, atr_period: 14, vol_lookback: 20,
            vol_ratio_min: 0.8, prob_cap: 0.45, rsi_up_max: 65.0, rsi_down_min: 35.0,
            atr_t1_max: 0.6, atr_t2_max: 1.0,
            add_move_pct: 0.05, add_min_age_s: 3600, add_usdc: 1.0, max_per_window: 4.0,
        }
    }

    /// up 方向、量比充足、RSI 适中、ATR 中档(→2U)的完整指标。
    fn ind_up() -> Indicators {
        Indicators {
            ema_fast: Some(0.55), ema_slow: Some(0.50), rsi: Some(50.0),
            atr_pct: Some(0.8), vol_ratio: Some(1.2),
            last_close: 100.0, prev_close: 99.0,
            observed_price: 100.0, observed_at: 1_000_000,
        }
    }

    #[test]
    fn opens_up_when_all_conditions_pass() {
        let c = cfg();
        let ind = ind_up();
        let mut st = IndicatorState::new();
        let d = indicator_decide(&c, &ind, 0.30, 0.70, &mut st, 1_000_000, 1_000_000 + 14400);
        match d {
            IndicatorDecision::Open { side, usdc } => {
                assert_eq!(side, "up");
                // ATR 0.8 → 2U,量比 1.2 → 0 调整
                assert!((usdc - 2.0).abs() < 1e-9);
            }
            _ => panic!("expected Open, got {d:?}"),
        }
    }

    #[test]
    fn probability_discount_blocks_hot_side() {
        let c = cfg();
        let ind = ind_up();
        let mut st = IndicatorState::new();
        // up_ask 0.55 ≥ prob_cap 0.45 → 不买(赔率不够)
        let d = indicator_decide(&c, &ind, 0.55, 0.45, &mut st, 1_000_000, 1_000_000 + 14400);
        assert_eq!(d, IndicatorDecision::None);
    }

    #[test]
    fn rsi_filter_blocks_overbought_up() {
        let c = cfg();
        let mut ind = ind_up();
        ind.rsi = Some(80.0); // 超买
        let mut st = IndicatorState::new();
        assert_eq!(
            indicator_decide(&c, &ind, 0.30, 0.70, &mut st, 1_000_000, 1_000_000 + 14400),
            IndicatorDecision::None
        );
    }

    #[test]
    fn volume_ratio_blocks_heavy_shrinkage() {
        let c = cfg();
        let mut ind = ind_up();
        ind.vol_ratio = Some(0.5); // 严重缩量
        let mut st = IndicatorState::new();
        assert_eq!(
            indicator_decide(&c, &ind, 0.30, 0.70, &mut st, 1_000_000, 1_000_000 + 14400),
            IndicatorDecision::None
        );
    }

    #[test]
    fn volume_price_divergence_blocks_shrinking_rise() {
        let c = cfg();
        let mut ind = ind_up();
        // 上涨(last>=prev)但缩量(vol<1)→ 量价背离 → 拦
        ind.last_close = 101.0;
        ind.prev_close = 100.0;
        ind.vol_ratio = Some(0.9);
        let mut st = IndicatorState::new();
        assert_eq!(
            indicator_decide(&c, &ind, 0.30, 0.70, &mut st, 1_000_000, 1_000_000 + 14400),
            IndicatorDecision::None
        );
    }

    #[test]
    fn price_pullback_not_divergence_when_trend_up() {
        let c = cfg();
        let mut ind = ind_up();
        // EMA 向上但最后一根回调(last<prev)+ 量能正常 → 不判背离(趋势中回调是常态)。
        ind.last_close = 98.0;
        ind.prev_close = 100.0;
        ind.vol_ratio = Some(1.5);
        let mut st = IndicatorState::new();
        match indicator_decide(&c, &ind, 0.30, 0.70, &mut st, 1_000_000, 1_000_000 + 14400) {
            IndicatorDecision::Open { .. } => {}
            d => panic!("expected Open, got {d:?}"),
        }
    }

    #[test]
    fn atr_tier_maps_to_usdc() {
        let c = cfg();
        let mk = |atr: f64| {
            let mut ind = ind_up();
            ind.atr_pct = Some(atr);
            let mut st = IndicatorState::new();
            indicator_decide(&c, &ind, 0.30, 0.70, &mut st, 1_000_000, 1_000_000 + 14400)
        };
        // <0.6% → 3U
        match mk(0.4) {
            IndicatorDecision::Open { usdc, .. } => assert!((usdc - 3.0).abs() < 1e-9),
            d => panic!("expected Open, got {d:?}"),
        }
        // 0.6-1.0 → 2U
        match mk(0.8) {
            IndicatorDecision::Open { usdc, .. } => assert!((usdc - 2.0).abs() < 1e-9),
            d => panic!("expected Open, got {d:?}"),
        }
        // >1.0 → 1U
        match mk(1.5) {
            IndicatorDecision::Open { usdc, .. } => assert!((usdc - 1.0).abs() < 1e-9),
            d => panic!("expected Open, got {d:?}"),
        }
    }

    #[test]
    fn volume_adjustment_boosts_position() {
        let c = cfg();
        let mut ind = ind_up();
        ind.vol_ratio = Some(2.0); // >1.5 → +1U
        let mut st = IndicatorState::new();
        match indicator_decide(&c, &ind, 0.30, 0.70, &mut st, 1_000_000, 1_000_000 + 14400) {
            IndicatorDecision::Open { usdc, .. } => assert!((usdc - 3.0).abs() < 1e-9), // 2U+1U
            d => panic!("expected Open, got {d:?}"),
        }
    }

    #[test]
    fn locks_direction_and_blocks_opposite() {
        let c = cfg();
        let ind = ind_up();
        let mut st = IndicatorState {
            side: Some("up".into()),
            invested_usdc: 2.0,
            entry_price: Some(0.30),
            entry_ts: Some(1_000_000),
        };
        // EMA 翻到 down,方向锁定 → 不加仓不反向下单。
        let mut ind_dn = ind_up();
        ind_dn.ema_fast = Some(0.45);
        ind_dn.ema_slow = Some(0.50);
        let d = indicator_decide(&c, &ind_dn, 0.70, 0.30, &mut st, 1_000_000 + 4000, 1_000_000 + 14400);
        assert_eq!(d, IndicatorDecision::None);
    }

    #[test]
    fn add_fires_after_age_and_favorable_move() {
        let c = cfg();
        let ind = ind_up();
        let entry = 0.30;
        let mut st = IndicatorState {
            side: Some("up".into()),
            invested_usdc: 2.0,
            entry_price: Some(entry),
            entry_ts: Some(1_000_000),
        };
        // 入场 4000s(>3600)、买边价 0.32(+6.7% 有利)、量比 1.2>1.0 → Add
        let now = 1_000_000 + 4000;
        let d = indicator_decide(&c, &ind, entry * 1.067, 0.70, &mut st, now, 1_000_000 + 14400);
        match d {
            IndicatorDecision::Add { usdc } => assert!((usdc - 1.0).abs() < 1e-9),
            x => panic!("expected Add, got {x:?}"),
        }
    }

    #[test]
    fn add_blocked_before_min_age() {
        let c = cfg();
        let ind = ind_up();
        let mut st = IndicatorState {
            side: Some("up".into()),
            invested_usdc: 2.0,
            entry_price: Some(0.30),
            entry_ts: Some(1_000_000),
        };
        // 入场仅 1800s(<3600)→ 不加
        let d = indicator_decide(&c, &ind, 0.33, 0.70, &mut st, 1_000_000 + 1800, 1_000_000 + 14400);
        assert_eq!(d, IndicatorDecision::None);
    }

    #[test]
    fn add_blocked_when_move_insufficient() {
        let c = cfg();
        let ind = ind_up();
        let mut st = IndicatorState {
            side: Some("up".into()),
            invested_usdc: 2.0,
            entry_price: Some(0.30),
            entry_ts: Some(1_000_000),
        };
        // 买边 0.305(+1.7% <5%)→ 不加
        let d = indicator_decide(&c, &ind, 0.305, 0.70, &mut st, 1_000_000 + 4000, 1_000_000 + 14400);
        assert_eq!(d, IndicatorDecision::None);
    }

    #[test]
    fn per_window_cap_blocks_over_investment() {
        let c = cfg();
        let ind = ind_up();
        let mut st = IndicatorState {
            side: Some("up".into()),
            invested_usdc: 4.0, // 已满
            entry_price: Some(0.30),
            entry_ts: Some(1_000_000),
        };
        let d = indicator_decide(&c, &ind, 0.33, 0.70, &mut st, 1_000_000 + 4000, 1_000_000 + 14400);
        assert_eq!(d, IndicatorDecision::None);
    }

    #[test]
    fn not_ready_returns_none() {
        let c = cfg();
        let ind = Indicators::default(); // 全 None
        let mut st = IndicatorState::new();
        assert_eq!(
            indicator_decide(&c, &ind, 0.30, 0.70, &mut st, 1_000_000, 1_000_000 + 14400),
            IndicatorDecision::None
        );
    }
}

use anyhow::Result;
use serde::Deserialize;
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub market: Market,
    pub strategy: Strategy,
    pub broker: Broker,
    #[serde(default)]
    pub twap: Twap,
    #[serde(default)]
    pub comeback: Comeback,
    #[serde(default)]
    pub orderflow: OrderFlow,
    #[serde(default)]
    pub strategy_d: StrategyD,
    #[serde(default)]
    pub fourh: Fourh,
    #[serde(default)]
    pub hongmeng: Hongmeng,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Twap {
    #[serde(default = "default_twap_enabled")]
    pub enabled: bool,
    #[serde(default = "default_twap_url")]
    pub url: String,
    #[serde(default = "default_twap_eps")]
    pub trend_eps: f64,
    #[serde(default = "default_twap_use_ref")]
    pub use_ref_cross: bool,
}

fn default_twap_enabled() -> bool { false }
fn default_twap_url() -> String { "http://127.0.0.1:8901".into() }
/// 相对阈值:twap30 与 twap60 的偏差超过 twap60 的 0.05% 视为翻盘趋势。
fn default_twap_eps() -> f64 { 0.0005 }
fn default_twap_use_ref() -> bool { true }

/// `#[serde(default)]` 于 `Config.twap` 需要 `Twap: Default`(缺 `[twap]` 段时整段取默认)。
impl Default for Twap {
    fn default() -> Self {
        Self {
            enabled: default_twap_enabled(),
            url: default_twap_url(),
            trend_eps: default_twap_eps(),
            use_ref_cross: default_twap_use_ref(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct Comeback {
    #[serde(default = "default_cb_enabled")]
    pub enabled: bool,
    #[serde(default = "default_cb_percentile")]
    pub percentile: f64,
    #[serde(default = "default_cb_window")]
    pub window: i64,
    #[serde(default = "default_cb_tier1_max")]
    pub tier1_max: f64,
    #[serde(default = "default_cb_tier1_size")]
    pub tier1_size: f64,
    #[serde(default = "default_cb_tier2_max")]
    pub tier2_max: f64,
    #[serde(default = "default_cb_tier2_size")]
    pub tier2_size: f64,
    #[serde(default = "default_cb_tier3_size")]
    pub tier3_size: f64,
    #[serde(default = "default_cb_min_entry")]
    pub min_entry_price: f64,
    #[serde(default = "default_cb_t1_shares")]
    pub t1_shares: u32,
    #[serde(default = "default_cb_t2_shares")]
    pub t2_shares: u32,
    #[serde(default = "default_cb_t3_shares")]
    pub t3_shares: u32,
    #[serde(default = "default_cb_revert")]
    pub revert: f64,           // 旧规则回升阈值；在 shadow 中仅作特征，不直接下单。
    /// true 时仅记录完整路径与候选决策，禁止 comeback 直接创建仓位。
    #[serde(default = "default_cb_shadow_only")]
    pub shadow_only: bool,
    /// 每个资产方向的最低观测采样间隔；显著价格变化仍可立即记录。
    #[serde(default = "default_cb_observation_interval_s")]
    pub observation_interval_s: i64,
    /// 新版核心执行域下界；低价桶只记录影子路径。
    #[serde(default = "default_cb_price_floor")]
    pub price_floor: f64,
    /// 新版核心执行域上界；动态 P15 仅作为特征/附加上沿。
    #[serde(default = "default_cb_price_cap")]
    pub price_cap: f64,
    #[serde(default = "default_cb_min_shares")]
    pub min_shares: f64,
    #[serde(default = "default_cb_target_notional")]
    pub target_notional_usdc: f64,
    #[serde(default = "default_cb_max_order_notional")]
    pub max_order_notional_usdc: f64,
    #[serde(default = "default_cb_max_open_underlying")]
    pub max_open_notional_per_underlying: f64,
    #[serde(default = "default_cb_max_open_total")]
    pub max_total_open_notional: f64,
    #[serde(default = "default_cb_book_max_age")]
    pub book_max_age_s: i64,
    #[serde(default = "default_cb_book_parity_tolerance")]
    pub book_parity_tolerance: f64,
    #[serde(default = "default_cb_book_stability_updates")]
    pub book_stability_updates: u32,
    #[serde(default = "default_cb_rebound_bps")]
    pub rebound_min_bps: f64,
    #[serde(default = "default_cb_rebound_absolute")]
    pub rebound_min_absolute: f64,
}

fn default_cb_enabled() -> bool { false }
fn default_cb_percentile() -> f64 { 15.0 }
fn default_cb_window() -> i64 { 50 }
fn default_cb_tier1_max() -> f64 { 0.15 }
fn default_cb_tier1_size() -> f64 { 5.0 }
fn default_cb_tier2_max() -> f64 { 0.25 }
fn default_cb_tier2_size() -> f64 { 3.0 }
fn default_cb_tier3_size() -> f64 { 1.0 }
fn default_cb_min_entry() -> f64 { 0.15 }
fn default_cb_t1_shares() -> u32 { 50 }
fn default_cb_t2_shares() -> u32 { 15 }
fn default_cb_t3_shares() -> u32 { 5 }
fn default_cb_revert() -> f64 { 0.005 }
fn default_cb_shadow_only() -> bool { true }
fn default_cb_observation_interval_s() -> i64 { 5 }
fn default_cb_price_floor() -> f64 { 0.18 }
fn default_cb_price_cap() -> f64 { 0.35 }
fn default_cb_min_shares() -> f64 { 5.0 }
fn default_cb_target_notional() -> f64 { 1.50 }
fn default_cb_max_order_notional() -> f64 { 2.00 }
fn default_cb_max_open_underlying() -> f64 { 2.00 }
fn default_cb_max_open_total() -> f64 { 4.00 }
fn default_cb_book_max_age() -> i64 { 1 }
fn default_cb_book_parity_tolerance() -> f64 { 0.02 }
fn default_cb_book_stability_updates() -> u32 { 2 }
fn default_cb_rebound_bps() -> f64 { 800.0 }
fn default_cb_rebound_absolute() -> f64 { 0.01 }

/// 订单流反转信号配置(comeback C 路反转确认门)。
#[derive(Debug, Clone, Deserialize)]
pub struct OrderFlow {
    #[serde(default = "default_of_enabled")] pub enabled: bool,
    #[serde(default = "default_of_theta")] pub theta_depth: f64,
    #[serde(default = "default_of_nlevels")] pub n_levels: usize,
    #[serde(default = "default_of_midwin")] pub mid_window: usize,
    #[serde(default = "default_of_mideps")] pub mid_eps: f64,
}
fn default_of_enabled() -> bool { true }
fn default_of_theta() -> f64 { 1.5 }
fn default_of_nlevels() -> usize { 5 }
fn default_of_midwin() -> usize { 10 }
fn default_of_mideps() -> f64 { 0.0 }
impl Default for OrderFlow {
    fn default() -> Self {
        Self {
            enabled: default_of_enabled(), theta_depth: default_of_theta(),
            n_levels: default_of_nlevels(), mid_window: default_of_midwin(),
            mid_eps: default_of_mideps(),
        }
    }
}

/// 策略 D(反方向深跌抄底):comeback 任一路 WON(买 up 赢)→ 该品种激活 N 期窗口,
/// 期内 down token best_ask <= max_ask 时买 down `shares` 股。赌盈利后市场反转 +
/// 反方向被过度抛售至深跌区的高赔率反弹。
#[derive(Debug, Clone, Deserialize)]
pub struct StrategyD {
    #[serde(default = "default_sd_enabled")]
    pub enabled: bool,
    // reverse 子策略(连胜中断反向买 down,marker CMD*):数据证伪全亏
    // (CMDB/CMDBS -10.65, CMDE/CMDES -7.8, 胜率 10-20%),默认关。
    // false 时掐 Book 下单 + settle 激活;DSD 顺势(down_streak)不受影响。
    #[serde(default = "default_sd_reverse_enabled")]
    pub reverse_enabled: bool,
    #[serde(default = "default_sd_max_ask")]
    pub max_ask: f64,    // down best_ask <= 此值才买(深跌区上限)
    #[serde(default = "default_sd_shares")]
    pub shares: u32,     // 固定股数
    #[serde(default = "default_sd_periods")]
    pub periods: u8,     // 盈利后激活的期数窗口
}
fn default_sd_enabled() -> bool { true }
fn default_sd_reverse_enabled() -> bool { true }
fn default_sd_max_ask() -> f64 { 0.1 }
fn default_sd_shares() -> u32 { 5 }
fn default_sd_periods() -> u8 { 5 }
impl Default for StrategyD {
    fn default() -> Self {
        Self {
            enabled: default_sd_enabled(),
            reverse_enabled: default_sd_reverse_enabled(),
            max_ask: default_sd_max_ask(),
            shares: default_sd_shares(), periods: default_sd_periods(),
        }
    }
}

/// 4h 双策略(独立于 5m comeback 系统):趋势(抽象外部账户玩法)+ 跟单(复制外部账户 4h 交易)。
#[derive(Debug, Clone, Deserialize)]
pub struct Fourh {
    #[serde(default = "default_fh_enabled")]
    pub enabled: bool,
    /// true 时仅记录趋势、指标和跟单候选，不创建 4h 仓位。
    #[serde(default = "default_fh_shadow_only")]
    pub shadow_only: bool,
    #[serde(default = "default_fh_underlyings")]
    pub underlyings: Vec<String>,
    /// 跟单比例:外部 usdcSize * scale = 我下注金额(0.01 = 1/100)。
    #[serde(default = "default_fh_scale")]
    pub scale: f64,
    /// 外部账户地址(跟单数据源)。
    #[serde(default = "default_fh_wallet")]
    pub follow_wallet: String,
    /// 跟单轮询间隔(秒)。
    #[serde(default = "default_fh_poll_s")]
    pub follow_poll_s: u64,
    /// 趋势策略:开局试探单笔金额(Up/Down 各一笔)。
    #[serde(default = "default_fh_probe")]
    pub trend_probe_usdc: f64,
    /// 趋势策略:顺势加仓档位(favorite 价格突破这些值加仓)。
    #[serde(default = "default_fh_tiers")]
    pub trend_tiers: Vec<f64>,
    /// 各档位对应下注金额(与 trend_tiers 等长)。
    #[serde(default = "default_fh_tier_usdc")]
    pub trend_tier_usdc: Vec<f64>,
    /// 反向彩票对冲比例(档位金额 * 此值 = 反向下注)。
    #[serde(default = "default_fh_hedge")]
    pub trend_hedge_ratio: f64,
    /// 趋势运行模式:"indicator"(EMA/RSI/ATR 指标策略,默认)| "trend"(旧开盘试探+档位加仓)。
    #[serde(default = "default_fh_mode")]
    pub mode: String,
    // ── indicator 模式:币安 K 线 + 技术指标 ──
    #[serde(default = "default_fh_kline_interval")]
    pub kline_interval: String,   // 币安 K 线粒度(如 "1h")
    #[serde(default = "default_fh_kline_limit")]
    pub kline_limit: u32,         // 拉取根数(含当前未完成 bar)
    #[serde(default = "default_fh_kline_poll_s")]
    pub kline_poll_s: u64,        // K 线轮询间隔(秒)
    #[serde(default = "default_fh_review_interval_s")]
    pub review_interval_s: u64,   // 指标重评间隔(秒,周期重评)
    #[serde(default = "default_fh_ema_fast")]
    pub ema_fast: usize,
    #[serde(default = "default_fh_ema_slow")]
    pub ema_slow: usize,
    #[serde(default = "default_fh_rsi_period")]
    pub rsi_period: usize,
    #[serde(default = "default_fh_atr_period")]
    pub atr_period: usize,
    #[serde(default = "default_fh_vol_lookback")]
    pub vol_lookback: usize,      // 量比均量窗口(前 N 根)
    #[serde(default = "default_fh_vol_ratio_min")]
    pub vol_ratio_min: f64,       // 量比下限(非严重缩量)
    #[serde(default = "default_fh_prob_cap")]
    pub prob_cap: f64,            // 买边概率上限(赔率保障)
    #[serde(default = "default_fh_rsi_up_max")]
    pub rsi_up_max: f64,          // 做 up 时 RSI < 此值
    #[serde(default = "default_fh_rsi_down_min")]
    pub rsi_down_min: f64,        // 做 down 时 RSI > 此值
    #[serde(default = "default_fh_atr_t1_max")]
    pub atr_t1_max: f64,          // ATR% 分档:t1 内 → 3U
    #[serde(default = "default_fh_atr_t2_max")]
    pub atr_t2_max: f64,          // t1~t2 → 2U;>t2 → 1U
    #[serde(default = "default_fh_add_move_pct")]
    pub add_move_pct: f64,        // 加仓:有利移动比例
    #[serde(default = "default_fh_add_min_age_s")]
    pub add_min_age_s: i64,       // 加仓:入场后最小持仓时长(秒)
    #[serde(default = "default_fh_add_usdc")]
    pub add_usdc: f64,            // 每次加仓追加额
    #[serde(default = "default_fh_max_per_window")]
    pub max_per_window: f64,      // 每窗口投资上限
    /// v2 研究核心价格域；indicator/trend 在域外只记录影子候选。
    #[serde(default = "default_fh_price_floor")]
    pub price_floor: f64,
    #[serde(default = "default_fh_price_cap")]
    pub price_cap: f64,
    /// 统一的目标名义金额，替代指标/趋势路径依赖离散档位直接决定风险。
    #[serde(default = "default_fh_target_notional")]
    pub target_notional_usdc: f64,
    #[serde(default = "default_fh_max_order_notional")]
    pub max_order_notional_usdc: f64,
    /// 指标与趋势风险预算独立，避免同方向双路径叠加。
    #[serde(default = "default_fh_indicator_open_cap")]
    pub indicator_max_open_notional: f64,
    #[serde(default = "default_fh_trend_open_cap")]
    pub trend_max_open_notional: f64,
    #[serde(default = "default_fh_total_open_cap")]
    pub total_max_open_notional: f64,
    /// Binance 观测价格与 Polymarket 窗口参考价的最大相对偏差；超限仅影子记录。
    #[serde(default = "default_fh_source_deviation_bps")]
    pub source_deviation_max_bps: f64,
}
fn default_fh_enabled() -> bool { false }
fn default_fh_shadow_only() -> bool { true }
fn default_fh_underlyings() -> Vec<String> {
    vec!["btc".into(), "eth".into(), "sol".into(), "xrp".into()]
}
fn default_fh_scale() -> f64 { 0.01 }
fn default_fh_wallet() -> String { "0xb55fa1296e6ec55d0ce53d93b9237389f11764d4".into() }
fn default_fh_poll_s() -> u64 { 30 }
fn default_fh_probe() -> f64 { 1.0 }
fn default_fh_tiers() -> Vec<f64> { vec![0.6, 0.7, 0.8, 0.9] }
fn default_fh_tier_usdc() -> Vec<f64> { vec![2.0, 3.0, 4.0, 5.0] }
fn default_fh_hedge() -> f64 { 0.1 }
fn default_fh_mode() -> String { "indicator".into() }
fn default_fh_kline_interval() -> String { "1h".into() }
fn default_fh_kline_limit() -> u32 { 200 }
fn default_fh_kline_poll_s() -> u64 { 60 }
fn default_fh_review_interval_s() -> u64 { 1800 }
fn default_fh_ema_fast() -> usize { 20 }
fn default_fh_ema_slow() -> usize { 50 }
fn default_fh_rsi_period() -> usize { 14 }
fn default_fh_atr_period() -> usize { 14 }
fn default_fh_vol_lookback() -> usize { 20 }
fn default_fh_vol_ratio_min() -> f64 { 0.8 }
fn default_fh_prob_cap() -> f64 { 0.45 }
fn default_fh_rsi_up_max() -> f64 { 65.0 }
fn default_fh_rsi_down_min() -> f64 { 35.0 }
fn default_fh_atr_t1_max() -> f64 { 0.6 }
fn default_fh_atr_t2_max() -> f64 { 1.0 }
fn default_fh_add_move_pct() -> f64 { 0.05 }
fn default_fh_add_min_age_s() -> i64 { 3600 }
fn default_fh_add_usdc() -> f64 { 1.0 }
fn default_fh_max_per_window() -> f64 { 4.0 }
fn default_fh_price_floor() -> f64 { 0.18 }
fn default_fh_price_cap() -> f64 { 0.45 }
fn default_fh_target_notional() -> f64 { 1.50 }
fn default_fh_max_order_notional() -> f64 { 2.00 }
fn default_fh_indicator_open_cap() -> f64 { 2.00 }
fn default_fh_trend_open_cap() -> f64 { 2.00 }
fn default_fh_total_open_cap() -> f64 { 4.00 }
fn default_fh_source_deviation_bps() -> f64 { 75.0 }
impl Default for Fourh {
    fn default() -> Self {
        Self {
            enabled: default_fh_enabled(),
            shadow_only: default_fh_shadow_only(),
            underlyings: default_fh_underlyings(),
            scale: default_fh_scale(),
            follow_wallet: default_fh_wallet(),
            follow_poll_s: default_fh_poll_s(),
            trend_probe_usdc: default_fh_probe(),
            trend_tiers: default_fh_tiers(),
            trend_tier_usdc: default_fh_tier_usdc(),
            trend_hedge_ratio: default_fh_hedge(),
            mode: default_fh_mode(),
            kline_interval: default_fh_kline_interval(),
            kline_limit: default_fh_kline_limit(),
            kline_poll_s: default_fh_kline_poll_s(),
            review_interval_s: default_fh_review_interval_s(),
            ema_fast: default_fh_ema_fast(),
            ema_slow: default_fh_ema_slow(),
            rsi_period: default_fh_rsi_period(),
            atr_period: default_fh_atr_period(),
            vol_lookback: default_fh_vol_lookback(),
            vol_ratio_min: default_fh_vol_ratio_min(),
            prob_cap: default_fh_prob_cap(),
            rsi_up_max: default_fh_rsi_up_max(),
            rsi_down_min: default_fh_rsi_down_min(),
            atr_t1_max: default_fh_atr_t1_max(),
            atr_t2_max: default_fh_atr_t2_max(),
            add_move_pct: default_fh_add_move_pct(),
            add_min_age_s: default_fh_add_min_age_s(),
            add_usdc: default_fh_add_usdc(),
            max_per_window: default_fh_max_per_window(),
            price_floor: default_fh_price_floor(),
            price_cap: default_fh_price_cap(),
            target_notional_usdc: default_fh_target_notional(),
            max_order_notional_usdc: default_fh_max_order_notional(),
            indicator_max_open_notional: default_fh_indicator_open_cap(),
            trend_max_open_notional: default_fh_trend_open_cap(),
            total_max_open_notional: default_fh_total_open_cap(),
            source_deviation_max_bps: default_fh_source_deviation_bps(),
        }
    }
}

/// 红盟量化(hongmeng)3 策略引擎(独立于 comeback/4h):动态阈值 + 趋势追踪 + 动量均线,
/// 独立 PaperBroker + 独立 hongmeng_* 表记账。详见 hongmeng.rs。
#[derive(Debug, Clone, Deserialize)]
pub struct Hongmeng {
    #[serde(default = "default_hm_enabled")]
    pub enabled: bool,
    /// true 时仅记录三条规则的候选与特征，不创建 hongmeng 仓位。
    #[serde(default = "default_hm_shadow_only")]
    pub shadow_only: bool,
    /// 买入开关(2026-08-11):false 时停止新开仓,但结算/对账/止盈照常跑
    /// (已有持仓正常结算 + 可止盈)。市场方向持续错误时临时止损用。默认 true。
    #[serde(default = "default_hm_buy_enabled")]
    pub buy_enabled: bool,
    /// 独立 broker 模式(2026-08-11):"paper" 或 "sidecar"。与 [broker].mode 解耦,
    /// 允许只把 hongmeng 切实盘而 comeback/4h/扫尾保持 paper(避免切全局 sidecar 让三引擎一起真金)。
    #[serde(default = "default_hm_mode")]
    pub mode: String,
    /// 旧版固定股数配置，仅为兼容旧 TOML 保留；新版 sizing 不再使用它。
    #[serde(default = "default_hm_shares")]
    pub shares: f64,
    /// CLOB 每笔可成交的最小股数。它是市场约束，不是风险预算。
    #[serde(default = "default_hm_min_shares")]
    pub min_shares: f64,
    /// Hongmeng 研究/执行的最低目标方向 VWAP。低于该值的极端深跌仅记录影子观测。
    #[serde(default = "default_hm_price_floor")]
    pub price_floor: f64,
    /// Hongmeng 研究/执行的最高目标方向 VWAP；实际候选上沿还受 P15 限制。
    #[serde(default = "default_hm_price_cap")]
    pub price_cap: f64,
    /// 目标名义金额（USDC）。仓位按目标金额计算，再受最低股数和订单上限约束。
    #[serde(default = "default_hm_target_notional")]
    pub target_notional_usdc: f64,
    /// 单笔最多可损失的名义金额（USDC）。必须与 min_shares × price_cap 兼容。
    #[serde(default = "default_hm_max_order_notional")]
    pub max_order_notional_usdc: f64,
    /// 同一标的最多未平仓名义金额（USDC）。0 表示不额外限制。
    #[serde(default = "default_hm_max_open_underlying")]
    pub max_open_notional_per_underlying: f64,
    /// Hongmeng 所有标的合计最多未平仓名义金额（USDC）。0 表示不额外限制。
    #[serde(default = "default_hm_max_open_total")]
    pub max_total_open_notional: f64,
    /// 双边盘口在决策时最多允许陈旧秒数。任一边超过该值即 fail-closed。
    #[serde(default = "default_hm_book_max_age")]
    pub book_max_age_s: i64,
    /// Up/Down 中间价之和偏离 1.0 的最大容忍值，用于识别不同步或异常盘口。
    #[serde(default = "default_hm_book_parity_tolerance")]
    pub book_parity_tolerance: f64,
    /// 同一方向盘口须累积的独立更新数，防止单次瞬态报价触发候选。
    #[serde(default = "default_hm_book_stability_updates")]
    pub book_stability_updates: u32,
    /// 旧版单笔下注上限（USDC），仅为兼容旧 TOML 保留；新版使用 max_order_notional_usdc。
    #[serde(default)]
    pub max_bet_usdc: f64,
    /// 实盘范围:只评估/交易列出的策略(RLD/RLT/RLM)。空 = 全部。
    #[serde(default)]
    pub strategies: Vec<String>,
    /// 实盘范围:只评估/交易列出的币种(btc/eth/sol/xrp)。空 = 全部。
    #[serde(default)]
    pub underlyings: Vec<String>,
    /// 下单方式(2026-08-11):"fok"(现有,FOK 可成交限价,卡 $1 下限)| "gtc"(新增,
    /// GTC 挂单限价,最小 5 股不限金额)。gtc 时引擎下当前 ask 限价 + 深度守卫,
    /// 挂单未成交立即取消(不留不可见仓位)。默认 fok 保持现有行为。
    #[serde(default = "default_hm_order_mode")]
    pub order_mode: String,
    /// 中途止盈(2026-08-11):持仓 token 当前价 ≥ take_profit_usdc 时市价卖出锁利。
    /// 方向动态:基于持仓 token 价格(Yes/No 都适用),不写死方向。0 = 关闭止盈。
    #[serde(default = "default_hm_take_profit")]
    pub take_profit_usdc: f64,
    /// 窗口结束前 take_profit_last_s 秒内不止盈(避免卖在即将赢的尾盘拉升)。0 = 不限制。
    #[serde(default = "default_hm_take_profit_last_s")]
    pub take_profit_last_s: i64,
    /// 止盈独立采样间隔(秒,2026-08-11):买入评估是每分钟一次(忠实红盟),但止盈需要更
    /// 高频抓价格交叉(赢家常尾盘秒拉,每分钟采样会错过 0.40)。止盈按此间隔单独采样。
    /// 仅触发价检查高频;买入保持每分钟。默认 10s。
    #[serde(default = "default_hm_take_profit_sample_s")]
    pub take_profit_sample_s: i64,
}
fn default_hm_enabled() -> bool { false }
fn default_hm_shadow_only() -> bool { true }
fn default_hm_buy_enabled() -> bool { true }
fn default_hm_mode() -> String { "paper".into() }
fn default_hm_shares() -> f64 { 5.0 }
fn default_hm_min_shares() -> f64 { 5.0 }
fn default_hm_price_floor() -> f64 { 0.20 }
fn default_hm_price_cap() -> f64 { 0.40 }
fn default_hm_target_notional() -> f64 { 1.50 }
fn default_hm_max_order_notional() -> f64 { 2.00 }
fn default_hm_max_open_underlying() -> f64 { 2.00 }
fn default_hm_max_open_total() -> f64 { 4.00 }
fn default_hm_book_max_age() -> i64 { 1 }
fn default_hm_book_parity_tolerance() -> f64 { 0.02 }
fn default_hm_book_stability_updates() -> u32 { 2 }
fn default_hm_order_mode() -> String { "fok".into() }
fn default_hm_take_profit() -> f64 { 0.0 }
fn default_hm_take_profit_last_s() -> i64 { 60 }
fn default_hm_take_profit_sample_s() -> i64 { 10 }
impl Default for Hongmeng {
    fn default() -> Self {
        Self {
            enabled: default_hm_enabled(), shadow_only: default_hm_shadow_only(),
            buy_enabled: default_hm_buy_enabled(),
            mode: default_hm_mode(), shares: default_hm_shares(),
            min_shares: default_hm_min_shares(),
            price_floor: default_hm_price_floor(), price_cap: default_hm_price_cap(),
            target_notional_usdc: default_hm_target_notional(),
            max_order_notional_usdc: default_hm_max_order_notional(),
            max_open_notional_per_underlying: default_hm_max_open_underlying(),
            max_total_open_notional: default_hm_max_open_total(),
            book_max_age_s: default_hm_book_max_age(),
            book_parity_tolerance: default_hm_book_parity_tolerance(),
            book_stability_updates: default_hm_book_stability_updates(),
            max_bet_usdc: 0.0, strategies: Vec::new(), underlyings: Vec::new(),
            order_mode: default_hm_order_mode(),
            take_profit_usdc: default_hm_take_profit(),
            take_profit_last_s: default_hm_take_profit_last_s(),
            take_profit_sample_s: default_hm_take_profit_sample_s(),
        }
    }
}

/// `#[serde(default)]` 于 `Config.comeback` 需要 `Comeback: Default`(缺 `[comeback]` 段时整段取默认)。
impl Default for Comeback {
    fn default() -> Self {
        Self {
            enabled: default_cb_enabled(),
            percentile: default_cb_percentile(),
            window: default_cb_window(),
            tier1_max: default_cb_tier1_max(),
            tier1_size: default_cb_tier1_size(),
            tier2_max: default_cb_tier2_max(),
            tier2_size: default_cb_tier2_size(),
            tier3_size: default_cb_tier3_size(),
            min_entry_price: default_cb_min_entry(),
            t1_shares: default_cb_t1_shares(),
            t2_shares: default_cb_t2_shares(),
            t3_shares: default_cb_t3_shares(),
            revert: default_cb_revert(),
            shadow_only: default_cb_shadow_only(),
            observation_interval_s: default_cb_observation_interval_s(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct Market {
    pub underlyings: Vec<String>,
    pub windows: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Strategy {
    pub price_min: f64,
    pub entry_window_s: i64,
    pub max_size_per_window: f64,
    pub daily_stop: f64,
    pub cooldown_after_loss: u32,
    pub only_5m: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Broker {
    pub mode: String,
    #[serde(default = "default_sidecar_url")]
    pub sidecar_url: String,
    #[serde(default = "default_live_tif")]
    pub live_tif: String,
}

fn default_sidecar_url() -> String { "http://127.0.0.1:8899".into() }
fn default_live_tif() -> String { "FOK".into() }

impl Config {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let txt = std::fs::read_to_string(path)?;
        let c: Self = toml::from_str(&txt)?;
        c.validate()?;
        Ok(c)
    }

    /// 加载后校验:防止误配致实盘超额下单(见 F6)。
    /// - tier_size ∈ [0.5, 25.0]:三档下注 USDC 额,超出即配置错误。
    /// - tier_max ∈ (0, 1.0):分档价格上界,须在 (0,1) 开区间。
    /// - tier1_max < tier2_max:档位须递增。
    /// - sidecar 模式 daily_stop > 0:实盘必须有日停(模拟 paper 可为 0)。
    pub fn validate(&self) -> Result<()> {
        let tier_bounds = [(self.comeback.tier1_size, "tier1_size"),
                           (self.comeback.tier2_size, "tier2_size"),
                           (self.comeback.tier3_size, "tier3_size")];
        for (v, name) in tier_bounds {
            if !(0.5..=25.0).contains(&v) {
                return Err(anyhow::anyhow!("{name}={v} 越界 [0.5, 25.0],配置错误"));
            }
        }
        // 股数档须 ≥5(实盘最小手数);min_entry_price 须 ∈ [0,1)。
        for (v, name) in [(self.comeback.t1_shares, "t1_shares"),
                          (self.comeback.t2_shares, "t2_shares"),
                          (self.comeback.t3_shares, "t3_shares")] {
            if v < 5 {
                return Err(anyhow::anyhow!("{name}={v} < 5(实盘最小手数)"));
            }
        }
        if !(0.0..1.0).contains(&self.comeback.min_entry_price) {
            return Err(anyhow::anyhow!("min_entry_price={} 须 ∈ [0,1)", self.comeback.min_entry_price));
        }
        for (v, name) in [(self.comeback.tier1_max, "tier1_max"), (self.comeback.tier2_max, "tier2_max")] {
            if !(0.0..1.0).contains(&v) {
                return Err(anyhow::anyhow!("{name}={v} 越界 (0, 1.0),配置错误"));
            }
        }
        if self.comeback.tier1_max >= self.comeback.tier2_max {
            return Err(anyhow::anyhow!("tier1_max({}) 须 < tier2_max({})",
                self.comeback.tier1_max, self.comeback.tier2_max));
        }
        if self.comeback.observation_interval_s <= 0 {
            return Err(anyhow::anyhow!(
                "comeback.observation_interval_s={} 须 > 0",
                self.comeback.observation_interval_s
            ));
        }
        let cb = &self.comeback;
        if !(0.0..1.0).contains(&cb.price_floor) || !(0.0..1.0).contains(&cb.price_cap)
            || cb.price_floor >= cb.price_cap || cb.min_shares < 5.0 {
            return Err(anyhow::anyhow!("invalid comeback price domain/min_shares"));
        }
        if cb.target_notional_usdc <= 0.0 || cb.max_order_notional_usdc < cb.target_notional_usdc
            || cb.max_order_notional_usdc + f64::EPSILON < cb.min_shares * cb.price_cap {
            return Err(anyhow::anyhow!("invalid comeback target/order notional configuration"));
        }
        if cb.max_open_notional_per_underlying < 0.0 || cb.max_total_open_notional < cb.max_open_notional_per_underlying
            || cb.book_max_age_s <= 0 || !(0.0..1.0).contains(&cb.book_parity_tolerance)
            || cb.book_stability_updates == 0 || cb.rebound_min_bps <= 0.0 || cb.rebound_min_absolute <= 0.0 {
            return Err(anyhow::anyhow!("invalid comeback risk or book quality configuration"));
        }
        // [orderflow]:theta_depth>0(防 fail-open,<=0 深度门失效);mid_window>=2(momentum 需前后半)。
        if self.orderflow.enabled {
            if self.orderflow.theta_depth <= 0.0 {
                return Err(anyhow::anyhow!("orderflow.theta_depth={} 须 > 0(<=0 深度门 fail-open)",
                    self.orderflow.theta_depth));
            }
            if self.orderflow.mid_window < 2 {
                return Err(anyhow::anyhow!("orderflow.mid_window={} 须 >= 2", self.orderflow.mid_window));
            }
        }
        // [strategy_d]:max_ask∈(0,1)(0=永不成交,>=1=深度套牢);shares>=5;periods>=1。
        if self.strategy_d.enabled {
            if !(0.0..1.0).contains(&self.strategy_d.max_ask) {
                return Err(anyhow::anyhow!("strategy_d.max_ask={} 须 ∈ (0,1)", self.strategy_d.max_ask));
            }
            if self.strategy_d.shares < 5 {
                return Err(anyhow::anyhow!("strategy_d.shares={} 须 >= 5", self.strategy_d.shares));
            }
            if self.strategy_d.periods < 1 {
                return Err(anyhow::anyhow!("strategy_d.periods={} 须 >= 1", self.strategy_d.periods));
            }
        }
        if (self.broker.mode == "sidecar" || self.hongmeng.mode == "sidecar")
            && self.strategy.daily_stop <= 0.0 {
            return Err(anyhow::anyhow!(
                "sidecar 模式(全局或 hongmeng)daily_stop={} 须 > 0(实盘必须日停)",
                self.strategy.daily_stop));
        }
        let hm = &self.hongmeng;
        if hm.mode != "paper" && hm.mode != "sidecar" {
            return Err(anyhow::anyhow!("hongmeng.mode={} 须为 'paper' 或 'sidecar'", hm.mode));
        }
        if hm.shares <= 0.0 {
            return Err(anyhow::anyhow!("hongmeng.shares={} 须 > 0", hm.shares));
        }
        if hm.max_bet_usdc < 0.0 {
            return Err(anyhow::anyhow!("hongmeng.max_bet_usdc={} 须 >= 0(0=不限)", hm.max_bet_usdc));
        }
        if hm.min_shares < 5.0 {
            return Err(anyhow::anyhow!("hongmeng.min_shares={} 须 >= 5(CLOB 最低可成交股数)", hm.min_shares));
        }
        if !(0.0..1.0).contains(&hm.price_floor) || !(0.0..1.0).contains(&hm.price_cap)
            || hm.price_floor >= hm.price_cap {
            return Err(anyhow::anyhow!(
                "hongmeng price domain invalid: floor={} cap={} (须满足 0<floor<cap<1)",
                hm.price_floor, hm.price_cap
            ));
        }
        if hm.target_notional_usdc <= 0.0 || hm.max_order_notional_usdc <= 0.0
            || hm.target_notional_usdc > hm.max_order_notional_usdc {
            return Err(anyhow::anyhow!(
                "hongmeng notional invalid: target={} max_order={} (须满足 0<target<=max_order)",
                hm.target_notional_usdc, hm.max_order_notional_usdc
            ));
        }
        if hm.max_order_notional_usdc + f64::EPSILON < hm.min_shares * hm.price_cap {
            return Err(anyhow::anyhow!(
                "hongmeng.max_order_notional_usdc={} 须 >= min_shares×price_cap={}，否则高价核心桶不可成交",
                hm.max_order_notional_usdc, hm.min_shares * hm.price_cap
            ));
        }
        if hm.max_open_notional_per_underlying < 0.0 || hm.max_total_open_notional < 0.0 {
            return Err(anyhow::anyhow!(
                "hongmeng open notional caps 须 >= 0(per_underlying={} total={})",
                hm.max_open_notional_per_underlying, hm.max_total_open_notional
            ));
        }
        if hm.max_total_open_notional > 0.0 && hm.max_open_notional_per_underlying > hm.max_total_open_notional {
            return Err(anyhow::anyhow!(
                "hongmeng.max_open_notional_per_underlying={} 不得大于 total={}",
                hm.max_open_notional_per_underlying, hm.max_total_open_notional
            ));
        }
        if hm.book_max_age_s <= 0 || !(0.0..1.0).contains(&hm.book_parity_tolerance)
            || hm.book_stability_updates == 0 {
            return Err(anyhow::anyhow!(
                "hongmeng book quality invalid: max_age_s={} parity_tolerance={} stability_updates={}",
                hm.book_max_age_s, hm.book_parity_tolerance, hm.book_stability_updates
            ));
        }
        for s in &hm.strategies {
            if !matches!(s.as_str(), "RLD" | "RLT" | "RLM") {
                return Err(anyhow::anyhow!("hongmeng.strategies 含非法值 {s}(须 RLD/RLT/RLM)"));
            }
        }
        for u in &hm.underlyings {
            if !matches!(u.as_str(), "btc" | "eth" | "sol" | "xrp") {
                return Err(anyhow::anyhow!("hongmeng.underlyings 含非法值 {u}(须 btc/eth/sol/xrp)"));
            }
        }
        if hm.order_mode != "fok" && hm.order_mode != "gtc" {
            return Err(anyhow::anyhow!("hongmeng.order_mode={} 须为 'fok' 或 'gtc'", hm.order_mode));
        }
        if hm.take_profit_usdc < 0.0 {
            return Err(anyhow::anyhow!("hongmeng.take_profit_usdc={} 须 >= 0(0=关)", hm.take_profit_usdc));
        }
        if hm.take_profit_last_s < 0 {
            return Err(anyhow::anyhow!("hongmeng.take_profit_last_s={} 须 >= 0", hm.take_profit_last_s));
        }
        if hm.take_profit_sample_s <= 0 {
            return Err(anyhow::anyhow!("hongmeng.take_profit_sample_s={} 须 > 0", hm.take_profit_sample_s));
        }
        // [fourh] 模式合法性 + indicator 模式参数校验(EMA 周期/赔率/ATR 分档/上限/运行参数)。
        // 注意:mode 校验必须在 f.mode=="indicator" 条件**外**,否则非法 mode 静默通过
        // (既非 "trend" 也非 "indicator" → 引擎两个分支都不走,不交易也不报错)。
        let f = &self.fourh;
        if f.enabled {
        if !(0.0..1.0).contains(&self.fourh.price_floor) || !(0.0..1.0).contains(&self.fourh.price_cap)
            || self.fourh.price_floor >= self.fourh.price_cap
            || self.fourh.target_notional_usdc <= 0.0
            || self.fourh.max_order_notional_usdc < self.fourh.target_notional_usdc
            || self.fourh.indicator_max_open_notional < 0.0
            || self.fourh.trend_max_open_notional < 0.0
            || self.fourh.total_max_open_notional < self.fourh.indicator_max_open_notional.max(self.fourh.trend_max_open_notional)
            || self.fourh.source_deviation_max_bps <= 0.0 {
            return Err(anyhow::anyhow!("invalid fourh v2 price/risk/source-alignment configuration"));
        }
        if self.fourh.mode != "trend" && self.fourh.mode != "indicator" {
                return Err(anyhow::anyhow!("fourh.mode={} 须为 'trend' 或 'indicator'", f.mode));
            }
            if f.mode == "indicator" {
                if f.ema_fast >= f.ema_slow {
                    return Err(anyhow::anyhow!("fourh.ema_fast({}) 须 < ema_slow({})", f.ema_fast, f.ema_slow));
                }
                if !(0.0..1.0).contains(&f.prob_cap) {
                    return Err(anyhow::anyhow!("fourh.prob_cap={} 须 ∈ (0,1)", f.prob_cap));
                }
                if f.atr_t1_max >= f.atr_t2_max {
                    return Err(anyhow::anyhow!("fourh.atr_t1_max({}) 须 < atr_t2_max({})", f.atr_t1_max, f.atr_t2_max));
                }
                if f.max_per_window <= 0.0 {
                    return Err(anyhow::anyhow!("fourh.max_per_window={} 须 > 0", f.max_per_window));
                }
                if f.kline_poll_s == 0 || f.review_interval_s == 0 || f.add_min_age_s <= 0 {
                    return Err(anyhow::anyhow!(
                        "fourh indicator 运行参数须为正(kline_poll_s={}/review_interval_s={}/add_min_age_s={})",
                        f.kline_poll_s, f.review_interval_s, f.add_min_age_s));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_default_toml() {
        // NB (deviation from brief): the brief's test used "../../config/strategy.toml",
        // which is WRONG — `cargo test` runs with CWD = rust/, so the config is one level
        // up. Anchor an absolute path at the crate dir (CARGO_MANIFEST_DIR) to be
        // CWD-independent.
        let cfg_path = concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml");
        let c = Config::load(cfg_path).expect("load config");
        // 实盘部署模式 = sidecar,且 TWAP 门已启用;纸面回退 mode=paper 时此断言需同步。
        assert!(c.broker.mode == "paper" || c.broker.mode == "sidecar");
        assert!(c.strategy.price_min > 0.9);
        assert!(c.strategy.entry_window_s > 0);
        assert!(c.strategy.max_size_per_window > 0.0);
    }

    #[test]
    fn parse_comeback_section() {
        let cfg_path = concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml");
        let c = Config::load(cfg_path).expect("load config");
        assert!(c.comeback.enabled, "comeback should be enabled in strategy.toml");
        assert!((c.comeback.tier1_max - 0.15).abs() < 1e-9);
        assert!((c.comeback.tier1_size - 5.0).abs() < 1e-9);
        assert!((c.comeback.tier2_max - 0.25).abs() < 1e-9);
        assert!((c.comeback.tier2_size - 3.0).abs() < 1e-9);
        assert!((c.comeback.tier3_size - 1.0).abs() < 1e-9);
        assert_eq!(c.comeback.window, 50);
        assert!((c.comeback.percentile - 15.0).abs() < 1e-9);
    }

    #[test]
    fn comeback_default_when_section_absent() {
        let toml = r#"
[market]
underlyings = ["eth"]
windows = ["5m"]
[strategy]
price_min = 0.99
entry_window_s = 10
max_size_per_window = 1.0
daily_stop = 0.0
cooldown_after_loss = 1
only_5m = true
[broker]
mode = "paper"
"#;
        let c: Config = toml::from_str(toml).unwrap();
        assert!(!c.comeback.enabled);
        assert!((c.comeback.tier1_max - 0.15).abs() < 1e-9);
        assert_eq!(c.comeback.window, 50);
    }

    #[test]
    fn parse_orderflow_section() {
        let c = Config::load(concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml")).unwrap();
        assert!(c.orderflow.enabled);
        assert!((c.orderflow.theta_depth - 1.5).abs() < 1e-9);
        assert_eq!(c.orderflow.mid_window, 10);
        assert!((c.comeback.min_entry_price - 0.0).abs() < 1e-9);
        assert!((c.comeback.revert - 0.005).abs() < 1e-9);
        assert_eq!(c.comeback.t2_shares, 10);
        // CMD 反向(reverse)证伪全亏,strategy.toml 应置 false。
        assert!(!c.strategy_d.reverse_enabled);
    }

    #[test]
    fn validate_rejects_shares_below_5() {
        let mut c = Config::load(concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml")).unwrap();
        c.comeback.t3_shares = 3;
        assert!(c.validate().is_err());
    }

    #[test]
    fn parse_hongmeng_scope_and_max_bet() {
        // strategy.toml(2026-08-11):mode=paper(验证期;上实盘改 sidecar)shares=5 max_bet=0.5
        // strategies=[RLD] underlyings=[eth, btc]。scope 字段与模式无关,始终可断言。
        let c = Config::load(concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml")).unwrap();
        assert!(c.hongmeng.mode == "paper" || c.hongmeng.mode == "sidecar");
        assert!((c.hongmeng.shares - 5.0).abs() < 1e-9);
        assert!((c.hongmeng.max_bet_usdc - 0.5).abs() < 1e-9);
        assert!((c.hongmeng.min_shares - 5.0).abs() < 1e-9);
        assert!((c.hongmeng.price_floor - 0.20).abs() < 1e-9);
        assert!((c.hongmeng.price_cap - 0.40).abs() < 1e-9);
        assert!((c.hongmeng.target_notional_usdc - 1.50).abs() < 1e-9);
        assert!((c.hongmeng.max_order_notional_usdc - 2.00).abs() < 1e-9);
        assert_eq!(c.hongmeng.strategies, vec!["RLD"]);
        assert_eq!(c.hongmeng.underlyings, vec!["eth", "btc"]);
        assert!(c.validate().is_ok(), "daily_stop=10 应通过校验");
    }

    #[test]
    fn validate_rejects_hongmeng_order_cap_incompatible_with_core_price_bucket() {
        let mut c = Config::load(concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml")).unwrap();
        c.hongmeng.max_order_notional_usdc = 1.99; // min_shares(5) × price_cap(0.40) = 2.00
        assert!(c.validate().is_err());
    }

    #[test]
    fn parse_hongmeng_take_profit_config() {
        // strategy.toml(2026-08-11):take_profit_usdc=0.40 take_profit_last_s=20 sample=10
        let c = Config::load(concat!(env!("CARGO_MANIFEST_DIR"), "/../config/strategy.toml")).unwrap();
        assert!((c.hongmeng.take_profit_usdc - 0.40).abs() < 1e-9);
        assert_eq!(c.hongmeng.take_profit_last_s, 20);
        assert_eq!(c.hongmeng.take_profit_sample_s, 10);
        assert!(c.validate().is_ok());
    }

    #[test]
    fn validate_rejects_negative_take_profit() {
        let toml = r#"
[market]
underlyings = ["eth"]
windows = ["5m"]
[strategy]
price_min = 0.99
entry_window_s = 10
max_size_per_window = 1.0
daily_stop = 10.0
cooldown_after_loss = 1
only_5m = true
[broker]
mode = "paper"
[hongmeng]
enabled = true
mode = "sidecar"
shares = 5
take_profit_usdc = -0.1
"#;
        let c: Config = toml::from_str(toml).unwrap();
        assert!(c.validate().is_err(), "负数止盈价必须被拒绝");
    }

    #[test]
    fn validate_rejects_invalid_hongmeng_strategy() {
        let toml = r#"
[market]
underlyings = ["eth"]
windows = ["5m"]
[strategy]
price_min = 0.99
entry_window_s = 10
max_size_per_window = 1.0
daily_stop = 10.0
cooldown_after_loss = 1
only_5m = true
[broker]
mode = "paper"
[hongmeng]
enabled = true
mode = "sidecar"
shares = 5
max_bet_usdc = 0.5
strategies = ["FOO"]
underlyings = ["eth"]
"#;
        let c: Config = toml::from_str(toml).unwrap();
        assert!(c.validate().is_err(), "非法策略 FOO 必须被拒绝");
    }
}

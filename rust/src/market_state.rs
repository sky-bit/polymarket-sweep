// Task 13: 窗口滚动状态 (window roll / reference price).
//
// 解析 Polymarket up/down 市场的 slug 为可用的窗口状态:
//   btc-updown-5m-1785762900 -> WindowState { underlying: "btc", minutes: 5,
//                                            start_ts: 1785762900, end_ts: 1785763200 }
// 以及为行情查询构造符号: btc -> "btc/usd"(与 Chainlink RTDS feed 的符号约定一致)。

#[derive(Debug, Clone)]
pub struct WindowState {
    pub underlying: String,
    pub minutes: i64,
    pub start_ts: i64,
    pub end_ts: i64,
    pub reference_price: Option<f64>,
    pub bought: bool,
    pub buy_side: Option<String>,
    pub max_size: f64,
    /// 未成交原因(漏单统计):沿买入路径在拦截点写入具体原因
    /// (盘口未到0.99 / 基准价未捕获 / 无行情源 / 链上方向不符 / 风控拦截)。
    /// 退役时仍为 None(从未收到盘口)→ 落库默认"无盘口数据(可能断连)"。
    pub miss_reason: Option<String>,
    /// 窗口内 favorite 最优卖价峰值(未成交分析:离 0.99 多近)。
    pub peak_ask: f64,
    /// 窗口 favorite 方向(up/down,book 事件确定;未成交分析用)。
    pub fav_side: Option<String>,
}

pub fn symbol_for(underlying: &str) -> String {
    format!("{}/usd", underlying)
}

pub fn parse_window(slug: &str) -> Option<WindowState> {
    // slug 形如 btc-updown-5m-1785762900 或 btc-updown-4h-1786248000
    let parts: Vec<&str> = slug.splitn(3, '-').collect();
    if parts.len() < 3 { return None; }
    let underlying = parts[0].to_string();
    let rest = parts[2]; // e.g. "5m-1785762900"(parts.len() 已 >= 3,下标安全)
    let (dur, start) = rest.split_once('-')?;
    let start_ts: i64 = start.parse().ok()?;
    // 支持分钟与小时后缀:5m/15m -> 5/15;4h -> 240。parse 失败返回 None(原行为)。
    let minutes: i64 = if dur.ends_with('h') {
        dur.trim_end_matches('h').parse::<i64>().ok()?.checked_mul(60)?
    } else {
        dur.trim_end_matches('m').parse().ok()?
    };
    let end_ts = start_ts + minutes * 60;
    Some(WindowState { underlying, minutes, start_ts, end_ts, reference_price: None,
                       bought: false, buy_side: None, max_size: 0.0, miss_reason: None,
                       peak_ask: 0.0, fav_side: None })
}

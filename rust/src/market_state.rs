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
}

pub fn symbol_for(underlying: &str) -> String {
    format!("{}/usd", underlying)
}

pub fn parse_window(slug: &str) -> Option<WindowState> {
    // slug 形如 btc-updown-5m-1785762900
    let parts: Vec<&str> = slug.splitn(3, '-').collect();
    if parts.len() < 3 { return None; }
    let underlying = parts[0].to_string();
    let rest = parts[2]; // e.g. "5m-1785762900"(parts.len() 已 >= 3,下标安全)
    let (dur, start) = rest.split_once('-')?;
    let minutes: i64 = dur.trim_end_matches('m').parse().ok()?;
    let start_ts: i64 = start.parse().ok()?;
    let end_ts = start_ts + minutes * 60;
    Some(WindowState { underlying, minutes, start_ts, end_ts, reference_price: None,
                       bought: false, buy_side: None, max_size: 0.0 })
}

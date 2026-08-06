use anyhow::{anyhow, Result};

/// comeback 反转确认(纯函数)。返回 `true` = TWAP 方向与 comeback 下注方向同向(已反转启动)。
///
/// 与扫尾的 `gate_allow`(拦截翻转前置)相反:comeback 赌反败为胜,要求趋势**已朝下注方向走**:
/// - 买 up(twap30 > twap60 + ε):最近 30s 均价高于 60s,短周期向上 = 反转启动。
/// - 买 down(twap30 < twap60 - ε):对称。
/// - 无数据(twap30/twap60 <= 0)→ false(fail-closed:无法确认反转即不买)。
/// `trend_eps_fraction` 为相对阈值(twap60 的分数,如 0.0005 = 0.05%),过滤噪声抖动。
/// 不要求 twap30 穿越 twap60 之外的更多条件,只要方向同向。
pub fn reversal_confirmed(side: &str, twap30: f64, twap60: f64, trend_eps_fraction: f64) -> bool {
    if twap30 <= 0.0 || twap60 <= 0.0 {
        return false;
    }
    let thr = twap60 * trend_eps_fraction.abs();
    match side {
        "up" => twap30 > twap60 + thr,
        "down" => twap30 < twap60 - thr,
        _ => false,
    }
}

/// TWAP 翻转预警门(纯函数)。
/// 返回 `true` = 放行买入。`side` 为 favorite("Up"/"Down")。
/// 依据:翻转前 Chainlink 价/TWAP 会先朝反方向漂移(用户实测),盘口 99 滞后才崩。
/// 因此要求最近趋势与 favorite 同向:
/// - 无数据(twap30/twap60/ref_price <= 0)→ 拒(调用方应 fail-closed)。
/// - favorite=Down:最近 30s 平均高于 60s + ε(价格回升)→ 拒;穿回开盘价 → 拒。
/// - favorite=Up:对称。
/// `trend_eps_fraction` 为相对阈值(twap60 的分数,如 0.0005 = 0.05%)。
pub fn gate_allow(
    side: &str,
    twap30: f64,
    twap60: f64,
    ref_price: f64,
    trend_eps_fraction: f64,
    use_ref_cross: bool,
) -> bool {
    if twap30 <= 0.0 || twap60 <= 0.0 || ref_price <= 0.0 {
        return false;
    }
    let thr = twap60 * trend_eps_fraction.abs();
    match side {
        "Down" => {
            if twap30 > twap60 + thr {
                return false;
            }
            if use_ref_cross && twap30 >= ref_price {
                return false;
            }
            true
        }
        "Up" => {
            if twap30 < twap60 - thr {
                return false;
            }
            if use_ref_cross && twap30 <= ref_price {
                return false;
            }
            true
        }
        _ => false,
    }
}

/// TWAP 查询客户端:GET `{url}/twap/{underlying}` → (twap30, twap60, observed_ts_ms)。
/// 短超时(fail-closed:查询失败即跳过买入)。服务无数据(window_30 null)→ Err。
/// **必须用 async reqwest**:blocking client 在 tokio::main 里创建/丢弃会 panic。
pub struct TwapClient {
    url: String,
    client: reqwest::Client,
}

impl TwapClient {
    pub fn new(url: String) -> Self {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_millis(600))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self { url, client }
    }

    pub async fn get(&self, underlying: &str) -> Result<(f64, f64, i64)> {
        let resp = self
            .client
            .get(format!("{}/twap/{}", self.url, underlying))
            .send()
            .await
            .map_err(|e| anyhow!("twap request failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(anyhow!("twap HTTP {}", resp.status()));
        }
        let v: serde_json::Value = resp.json().await.map_err(|e| anyhow!("bad twap json: {e}"))?;
        // Python 服务把 Decimal 序列化为字符串("64000.5"),兼容 number 与 string。
        let field = |key: &str| -> Option<f64> {
            v[key]
                .as_f64()
                .or_else(|| v[key].as_str().and_then(|s| s.parse::<f64>().ok()))
        };
        let w30 = field("window_30").ok_or_else(|| anyhow!("no window_30 (data not ready)"))?;
        let w60 = field("window_60").ok_or_else(|| anyhow!("no window_60"))?;
        let ts = v["observed_ts_ms"].as_i64().unwrap_or(0);
        Ok((w30, w60, ts))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    fn block_on<F: std::future::Future>(f: F) -> F::Output {
        tokio::runtime::Runtime::new().unwrap().block_on(f)
    }

    // --- comeback reversal_confirmed ---

    #[test]
    fn reversal_up_confirmed_when_short_above_long() {
        let eps = 0.0005;
        // 买 up:twap30 > twap60 + thr → 反转向上确认
        assert!(reversal_confirmed("up", 64500.0, 64400.0, eps));
        // twap30 == twap60(平盘,未超 ε)→ 未确认
        assert!(!reversal_confirmed("up", 64400.0, 64400.0, eps));
        // twap30 < twap60(向下)→ 未确认
        assert!(!reversal_confirmed("up", 64300.0, 64400.0, eps));
    }

    #[test]
    fn reversal_down_confirmed_when_short_below_long() {
        let eps = 0.0005;
        // 买 down:twap30 < twap60 - thr → 反转向下确认
        assert!(reversal_confirmed("down", 64300.0, 64400.0, eps));
        // 平盘 → 未确认
        assert!(!reversal_confirmed("down", 64400.0, 64400.0, eps));
        // 向上 → 未确认
        assert!(!reversal_confirmed("down", 64500.0, 64400.0, eps));
    }

    #[test]
    fn reversal_eps_filters_noise() {
        // twap30 仅高出 twap60 的 0.05% 以下 → 视为噪声未确认
        // twap60=64400, thr=64400*0.0005=32.2, 需 twap30 > 64432.2
        assert!(!reversal_confirmed("up", 64410.0, 64400.0, 0.0005)); // +10 < thr
        assert!(reversal_confirmed("up", 64450.0, 64400.0, 0.0005));  // +50 > thr
    }

    #[test]
    fn reversal_no_data_denies() {
        assert!(!reversal_confirmed("up", 0.0, 64400.0, 0.0005));
        assert!(!reversal_confirmed("down", 64300.0, 0.0, 0.0005));
        assert!(!reversal_confirmed("?", 64300.0, 64400.0, 0.0005));
    }

    #[test]
    fn gate_down_allows_when_trend_flat_or_falling() {
        let eps = 0.001;
        // Down favorite(ref 高,价格已跌)。twap30 <= twap60 → 放行
        assert!(gate_allow("Down", 64000.0, 64050.0, 64500.0, eps, true));
        // 30s 显著高于 60s(价格回升)→ 拒
        assert!(!gate_allow("Down", 64200.0, 64050.0, 64500.0, eps, true));
    }

    #[test]
    fn gate_up_allows_when_trend_flat_or_rising() {
        let eps = 0.001;
        assert!(gate_allow("Up", 64500.0, 64400.0, 64000.0, eps, true));
        assert!(!gate_allow("Up", 64200.0, 64400.0, 64000.0, eps, true));
    }

    #[test]
    fn gate_ref_cross_blocks_down() {
        // 未穿回开盘 → 放行
        assert!(gate_allow("Down", 64300.0, 64400.0, 64450.0, 0.0, true));
        // 已穿回开盘上方(twap30 >= ref)且趋势未拦 → use_ref_cross 拦住
        assert!(!gate_allow("Down", 64480.0, 64500.0, 64450.0, 0.0, true));
        // use_ref_cross=false 时忽略穿回
        assert!(gate_allow("Down", 64480.0, 64500.0, 64450.0, 0.0, false));
    }

    #[test]
    fn gate_no_data_denies() {
        assert!(!gate_allow("Down", 0.0, 64000.0, 64000.0, 0.0, false));
        assert!(!gate_allow("Down", 64000.0, 0.0, 64000.0, 0.0, false));
        assert!(!gate_allow("Down", 64000.0, 64000.0, 0.0, 0.0, false));
        assert!(!gate_allow("side?", 64000.0, 64000.0, 64000.0, 0.0, false));
    }

    fn serve(listener: std::net::TcpListener, body: &'static str) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    if stream.read(&mut chunk).unwrap() == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk);
                }
                let head = String::from_utf8_lossy(&buf);
                let head_lower = head.to_ascii_lowercase();
                if let Some(cl) = head_lower.lines().find_map(|l| l.strip_prefix("content-length:")) {
                    let n: usize = cl.trim().parse().unwrap_or(0);
                    let header_end = buf.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                    while buf.len() - header_end < n {
                        if stream.read(&mut chunk).unwrap() == 0 {
                            break;
                        }
                        buf.extend_from_slice(&chunk);
                    }
                }
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes());
            }
        })
    }

    #[test]
    fn client_get_parses_response() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let _h = serve(listener, r#"{"symbol":"btc/usd","window_30":"64000.5","window_60":"64010.0","observed_ts_ms":1700000000000}"#);
        let c = TwapClient::new(format!("http://{}", addr));
        let (w30, w60, ts) = block_on(c.get("btc")).unwrap();
        assert_eq!(w30, 64000.5);
        assert_eq!(w60, 64010.0);
        assert_eq!(ts, 1700000000000);
    }

    #[test]
    fn client_get_errors_when_no_data() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let _h = serve(listener, r#"{"symbol":"btc/usd","window_30":null,"window_60":null,"observed_ts_ms":0}"#);
        let c = TwapClient::new(format!("http://{}", addr));
        assert!(block_on(c.get("btc")).is_err());
    }

    #[test]
    fn client_get_errors_when_unreachable() {
        let c = TwapClient::new("http://127.0.0.1:1".into());
        assert!(block_on(c.get("btc")).is_err());
    }
}

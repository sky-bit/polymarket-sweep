use super::{Fill, GtcResult, OrderStatus, PositionInfo};
use anyhow::{anyhow, Result};
use std::time::{SystemTime, UNIX_EPOCH};

pub struct SidecarBroker {
    url: String,
    tif: String,
    client: reqwest::Client,
    cash: f64,
}

impl SidecarBroker {
    pub fn new(url: String, tif: String, starting_cash: f64) -> Self {
        // async client + 超时:sidecar 失速时本地调用 5s 内返回 Err,绝不无限挂起。
        // 必须用 async reqwest:reqwest::blocking 在 tokio::main 异步上下文里
        // 创建/丢弃会 panic("Cannot drop a runtime in a context where blocking is not allowed")。
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self { url, tif, client, cash: starting_cash }
    }

    /// 经本地 sidecar 下单(FOK 市价单)。asset = CLOB token_id,condition_id 用于 sidecar 幂等。
    /// `size` 是 **USDC 名义额**(不是股数!)——Polymarket BUY amount 语义即 USDC。
    /// market=true → sidecar 走市价单路径(无限价,按 size USDC 成交)。
    /// sidecar 不可达 / 盘口不符 / 零成交 → Err(上层 fail-closed 不建仓)。
    pub async fn place_buy(&mut self, asset: &str, condition_id: &str, size: f64, price: f64) -> Result<Fill> {
        let body = serde_json::json!({
            "condition_id": condition_id,
            "token_id": asset,
            "size": size,
            "price": price,   // 参考价(市价路径忽略)
            "tif": self.tif,
            "market": true,
            "entry_ts": SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64,
        });
        let resp = self.client.post(format!("{}/order", self.url)).json(&body).send().await
            .map_err(|e| anyhow!("sidecar unreachable: {e}"))?;
        if !resp.status().is_success() {
            return Err(anyhow!("sidecar rejected order: HTTP {}", resp.status()));
        }
        let v: serde_json::Value = resp.json().await.map_err(|e| anyhow!("bad sidecar json: {e}"))?;
        let status = v["status"].as_str().unwrap_or("").to_string();
        let filled = v["filled_size"].as_f64().unwrap_or(0.0);
        if status != "FILLED" || filled <= 0.0 {
            return Err(anyhow!("order not filled: status={status}"));
        }
        // 用成交均价记账(市价单走书,实际均价 ≠ 信号时 ask),不用快照 ask。
        let avg = v["avg_price"].as_f64().unwrap_or(price);
        let cost = filled * avg;
        if cost > self.cash + 1e-9 {
            return Err(anyhow!("insufficient local cash: need {cost:.2} have {:.2}", self.cash));
        }
        self.cash -= cost;
        let ts = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        Ok(Fill { asset: asset.into(), size: filled, price: avg, ts })
    }

    /// 按 USDC 名义额下注(comeback 路径专用):size 参数即 USDC 金额,直接发市价单。
    /// **下单前预检本地 cash**(F2:避免链上成交后本地拒绝留裸仓),fail-closed。
    /// 参考价 price 仅为记账参考(市价路径忽略,sidecar 用成交均价 avg_price 记账)。
    /// 返回 Fill.size = 成交 USDC 额(filled_size),price = avg_price。
    pub async fn place_buy_usdc(&mut self, asset: &str, condition_id: &str,
                                stake_usdc: f64, price: f64) -> Result<Fill> {
        // F2 修复:下单前预检 —— 链上成交后本地拒绝会留不可见裸仓。
        // stake_usdc 是请求数额,实际成交 cost 可能因滑点略高,故留 10% 缓冲。
        if stake_usdc > self.cash * 0.9 + 1e-9 {
            return Err(anyhow!("insufficient local cash pre-check: want {stake_usdc:.2} have {:.2}", self.cash));
        }
        self.place_buy(asset, condition_id, stake_usdc, price).await
    }

    /// 限价买入(2026-08-11,hongmeng 用):`size` = **股数**,`price` = 限价,FOK。
    /// Polymarket 市价单最小 $1、**限价单最小 1 股** → 5 股 @ 低价($0.2x)能过。
    /// FOK:盘口价 ≥ 限价且深度足才成交,否则取消(不产生不可见仓位)。
    /// 返回 Fill.size = 成交股数,price = 成交均价。
    pub async fn place_buy_limit(&mut self, asset: &str, condition_id: &str,
                                 shares: f64, price: f64) -> Result<Fill> {
        let body = serde_json::json!({
            "condition_id": condition_id,
            "token_id": asset,
            "size": shares,
            "price": price,
            "tif": self.tif,
            "market": false,
            "entry_ts": SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64,
        });
        let resp = self.client.post(format!("{}/order", self.url)).json(&body).send().await
            .map_err(|e| anyhow!("sidecar unreachable: {e}"))?;
        if !resp.status().is_success() {
            return Err(anyhow!("sidecar rejected order: HTTP {}", resp.status()));
        }
        let v: serde_json::Value = resp.json().await.map_err(|e| anyhow!("bad sidecar json: {e}"))?;
        let status = v["status"].as_str().unwrap_or("").to_string();
        let filled = v["filled_size"].as_f64().unwrap_or(0.0);
        if status != "FILLED" || filled <= 0.0 {
            return Err(anyhow!("order not filled: status={status}"));
        }
        let avg = v["avg_price"].as_f64().unwrap_or(price);
        let cost = filled * avg;
        if cost > self.cash + 1e-9 {
            return Err(anyhow!("insufficient local cash: need {cost:.2} have {:.2}", self.cash));
        }
        self.cash -= cost;
        let ts = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        Ok(Fill { asset: asset.into(), size: filled, price: avg, ts })
    }

    /// GTC 挂单限价买入(2026-08-11):size=股数,price=限价,tif=GTC。最小 5 股不限金额。
    /// 立即成交 → Filled;盘口价已高于限价(ask 上移)→ 挂单未成交 → Live(返回 order_id,
    /// 引擎应立即 cancel,避免不可见仓位)。FOK/FAK 才是可成交单($1 下限)。
    pub async fn place_buy_gtc(&mut self, asset: &str, condition_id: &str,
                               shares: f64, price: f64) -> Result<GtcResult> {
        let body = serde_json::json!({
            "condition_id": condition_id,
            "token_id": asset,
            "size": shares,
            "price": price,
            "tif": "GTC",
            "market": false,
            "entry_ts": SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64,
        });
        let resp = self.client.post(format!("{}/order", self.url)).json(&body).send().await
            .map_err(|e| anyhow!("sidecar unreachable: {e}"))?;
        if !resp.status().is_success() {
            return Err(anyhow!("sidecar rejected order: HTTP {}", resp.status()));
        }
        let v: serde_json::Value = resp.json().await.map_err(|e| anyhow!("bad sidecar json: {e}"))?;
        let status = v["status"].as_str().unwrap_or("").to_string();
        let filled = v["filled_size"].as_f64().unwrap_or(0.0);
        if status == "FILLED" && filled > 0.0 {
            let avg = v["avg_price"].as_f64().unwrap_or(price);
            let cost = filled * avg;
            if cost > self.cash + 1e-9 {
                return Err(anyhow!("insufficient local cash: need {cost:.2} have {:.2}", self.cash));
            }
            self.cash -= cost;
            let ts = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
            return Ok(GtcResult::Filled(Fill { asset: asset.into(), size: filled, price: avg, ts }));
        }
        // 挂单状态:executor tracker 用 OPEN(状态机合法);兼容 LIVE。
        if status == "OPEN" || status == "LIVE" {
            let order_id = v["order_id"].as_str().unwrap_or("").to_string();
            return Ok(GtcResult::Live { order_id, shares, price });
        }
        Err(anyhow!("order not filled/not resting: status={status}"))
    }

    /// 取消挂单(GTC 未成交时调用,防不可见仓位)。cancel 失败仅告警(executor 对账兜底)。
    pub async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        let resp = self.client.post(format!("{}/cancel/{}", self.url, order_id)).send().await
            .map_err(|e| anyhow!("cancel request failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(anyhow!("cancel rejected: HTTP {}", resp.status()));
        }
        Ok(())
    }

    /// 查询挂单状态(结算前核对 GTC 是否真实成交)。404 → None(视作未成交)。
    pub async fn get_order_status(&self, order_id: &str) -> Result<Option<OrderStatus>> {
        let resp = self.client.get(format!("{}/order/{}", self.url, order_id)).send().await
            .map_err(|e| anyhow!("order status request failed: {e}"))?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            return Err(anyhow!("order status HTTP {}", resp.status()));
        }
        let v: serde_json::Value = resp.json().await.map_err(|e| anyhow!("bad order status json: {e}"))?;
        Ok(Some(OrderStatus {
            status: v["status"].as_str().unwrap_or("").to_string(),
            filled_size: v["filled_size"].as_f64().unwrap_or(0.0),
            avg_price: v["avg_price"].as_f64().unwrap_or(0.0),
        }))
    }

    /// 卖出持仓(2026-08-11,中途止盈):size=股数,price=限价(当前 bid,FOK 市价化成交)。
    /// 成交 → cash += 卖出所得;未成交/取消 → Err(fail-closed,仓位不动)。
    pub async fn place_sell(&mut self, asset: &str, condition_id: &str,
                            shares: f64, price: f64) -> Result<Fill> {
        let body = serde_json::json!({
            "condition_id": condition_id,
            "token_id": asset,
            "size": shares,
            "price": price,
            "tif": "FOK",
            "entry_ts": SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64,
        });
        let resp = self.client.post(format!("{}/sell", self.url)).json(&body).send().await
            .map_err(|e| anyhow!("sidecar unreachable: {e}"))?;
        if !resp.status().is_success() {
            return Err(anyhow!("sidecar rejected sell: HTTP {}", resp.status()));
        }
        let v: serde_json::Value = resp.json().await.map_err(|e| anyhow!("bad sidecar json: {e}"))?;
        let status = v["status"].as_str().unwrap_or("").to_string();
        let filled = v["filled_size"].as_f64().unwrap_or(0.0);
        if status != "FILLED" || filled <= 0.0 {
            return Err(anyhow!("sell not filled: status={status}"));
        }
        let avg = v["avg_price"].as_f64().unwrap_or(price);
        self.cash += filled * avg;  // 卖出所得入账
        let ts = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        Ok(Fill { asset: asset.into(), size: filled, price: avg, ts })
    }

    /// 拉取真实持仓(/positions):返回 condition_id → PositionInfo(curPrice/avgPrice/asset)。
    /// 止盈触发 + 挂单成交检测用。请求失败 → Err(fail-closed,本次不触发止盈)。
    pub async fn get_positions(&self) -> Result<Vec<PositionInfo>> {
        let resp = self.client.get(format!("{}/positions", self.url)).send().await
            .map_err(|e| anyhow!("positions request failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(anyhow!("positions HTTP {}", resp.status()));
        }
        let v: serde_json::Value = resp.json().await.map_err(|e| anyhow!("bad positions json: {e}"))?;
        let mut out = Vec::new();
        if let Some(data) = v["data"].as_array() {
            for p in data {
                out.push(PositionInfo {
                    condition_id: p["conditionId"].as_str().unwrap_or("").to_string(),
                    asset: p["asset"].as_str().unwrap_or("").to_string(),
                    cur_price: p["curPrice"].as_f64().unwrap_or(0.0),
                    avg_price: p["avgPrice"].as_f64().unwrap_or(0.0),
                    size: p["size"].as_f64().unwrap_or(0.0),
                });
            }
        }
        Ok(out)
    }

    pub fn cash(&self) -> f64 { self.cash }
    pub fn set_cash(&mut self, c: f64) { self.cash = c; }

    /// 从 sidecar 取真实 USDC 余额(6 位小数 → 美元)。实盘现金 seed 用,替代纸面权益。
    pub async fn balance(&self) -> Result<f64> {
        let resp = self.client.get(format!("{}/balance", self.url)).send().await
            .map_err(|e| anyhow!("balance request failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(anyhow!("balance HTTP {}", resp.status()));
        }
        let v: serde_json::Value = resp.json().await.map_err(|e| anyhow!("bad balance json: {e}"))?;
        let units = v["balance"].as_str().and_then(|s| s.parse::<f64>().ok())
            .or_else(|| v["balance"].as_f64())
            .ok_or_else(|| anyhow!("no balance in response"))?;
        Ok(units / 1e6)
    }

    /// 启动对账:POST /reconcile。返回 CLOB 无法确认的仓位数(unresolved)。
    /// unresolved > 0 或请求失败 → 上层 fail-closed 停开仓(不可见仓位未澄清前绝不新开)。
    pub async fn reconcile(&self) -> Result<u32> {
        let resp = self.client.post(format!("{}/reconcile", self.url)).send().await
            .map_err(|e| anyhow!("reconcile request failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(anyhow!("reconcile HTTP {}", resp.status()));
        }
        let v: serde_json::Value = resp.json().await.map_err(|e| anyhow!("bad reconcile json: {e}"))?;
        // 响应缺 unresolved 字段视为未知(保守:按 unresolved 处理)。
        let unresolved = v["unresolved"].as_u64().unwrap_or(1);
        Ok(unresolved as u32)
    }

    /// 结算后通知 sidecar 执行赎回链(尽力而为,失败仅告警)。
    pub async fn trigger_redeem(&self, condition_id: &str, winner: &str) -> Result<()> {
        let body = serde_json::json!({ "winner": winner });
        let resp = self.client.post(format!("{}/redeem/{}", self.url, condition_id)).json(&body).send().await
            .map_err(|e| anyhow!("redeem trigger failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(anyhow!("redeem trigger HTTP {}", resp.status()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    /// Read the full request (headers + Content-Length body) so the mini server can
    /// respond without waiting for the client to close the connection.
    ///
    /// NB (deadlock fix vs the brief): the brief's original used
    /// `stream.read_to_end(&mut buf)` BEFORE writing the response. With
    /// `reqwest::blocking`, the client keeps the connection open waiting for the
    /// response, so `read_to_end` never returns → the test hangs forever. This
    /// helper reads only the request head + the Content-Length body, then returns
    /// so the response can be written.
    fn read_request(stream: &mut std::net::TcpStream) -> Vec<u8> {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        // read until we have the headers' \r\n\r\n
        while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = stream.read(&mut chunk).map_err(|_| ()).unwrap();
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        // parse Content-Length and read the body
        let head = String::from_utf8_lossy(&buf);
        let content_length = head.lines().find_map(|l| {
            let low = l.to_ascii_lowercase();
            low.strip_prefix("content-length:").map(|s| s.trim().to_string())
        });
        if let Some(cl) = content_length {
            let total: usize = cl.parse().unwrap_or(0);
            let header_end = buf.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
            while buf.len() - header_end < total {
                let m = stream.read(&mut chunk).unwrap();
                if m == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..m]);
            }
        }
        buf
    }

    /// SidecarBroker 方法已 async;测试用 block_on 跑。
    fn block_on<F: std::future::Future>(f: F) -> F::Output {
        tokio::runtime::Runtime::new().unwrap().block_on(f)
    }

    /// Spawn a one-shot HTTP server on an ephemeral port that reads the request,
    /// then answers `200 OK` with the given JSON body (Content-Length computed at
    /// runtime so it can never be miscounted).
    fn mini_server(body: &'static str) -> std::net::SocketAddr {
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = server.accept() {
                let _ = read_request(&mut stream);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes());
            }
        });
        addr
    }

    #[test]
    fn place_buy_posts_to_sidecar_and_returns_fill() {
        let addr = mini_server(
            r#"{"order_id":"o1","status":"FILLED","filled_size":42.0,"avg_price":0.99}"#,
        );
        let mut b = SidecarBroker::new(format!("http://{}", addr), "FOK".into(), 1000.0);
        let f = block_on(b.place_buy("t1", "c1", 100.0, 0.99)).unwrap();
        assert_eq!(f.size, 42.0);
        assert!((b.cash() - (1000.0 - 42.0 * 0.99)).abs() < 1e-9);
    }

    #[test]
    fn place_buy_fails_when_sidecar_unreachable() {
        // 无监听端口的地址 → connect 失败 → Err(fail-closed)。
        let mut b = SidecarBroker::new("http://127.0.0.1:1".into(), "FOK".into(), 1000.0);
        assert!(block_on(b.place_buy("t1", "c1", 100.0, 0.99)).is_err());
    }

    #[test]
    fn place_buy_limit_posts_limit_order_and_returns_fill() {
        // 限价单:size=股数(5),price=限价(0.045),market=false → 绕开市价单 $1 下限。
        let addr = mini_server(
            r#"{"order_id":"o1","status":"FILLED","filled_size":5.0,"avg_price":0.045}"#,
        );
        let mut b = SidecarBroker::new(format!("http://{}", addr), "FOK".into(), 1000.0);
        let f = block_on(b.place_buy_limit("t1", "c1", 5.0, 0.045)).unwrap();
        assert_eq!(f.size, 5.0);
        assert!((f.price - 0.045).abs() < 1e-9);
        assert!((b.cash() - (1000.0 - 5.0 * 0.045)).abs() < 1e-9, "cost = 5sh × $0.045");
    }

    #[test]
    fn place_buy_limit_not_filled_returns_err() {
        // FOK 未成交(status != FILLED)→ Err,不产生不可见仓位。
        let addr = mini_server(r#"{"order_id":"o1","status":"FAILED","filled_size":0.0,"avg_price":0.0}"#);
        let mut b = SidecarBroker::new(format!("http://{}", addr), "FOK".into(), 1000.0);
        assert!(block_on(b.place_buy_limit("t1", "c1", 5.0, 0.045)).is_err());
    }

    #[test]
    fn place_buy_gtc_filled_returns_fill() {
        // GTC 限价单立即成交 → Filled,现金按成交股数×均价扣。
        let addr = mini_server(
            r#"{"order_id":"o1","status":"FILLED","filled_size":5.0,"avg_price":0.045}"#,
        );
        let mut b = SidecarBroker::new(format!("http://{}", addr), "GTC".into(), 1000.0);
        let r = block_on(b.place_buy_gtc("t1", "c1", 5.0, 0.045)).unwrap();
        match r {
            GtcResult::Filled(f) => {
                assert_eq!(f.size, 5.0);
                assert!((b.cash() - (1000.0 - 5.0 * 0.045)).abs() < 1e-9);
            }
            GtcResult::Live { .. } => panic!("expected Filled"),
        }
    }

    #[test]
    fn place_buy_gtc_live_returns_order_id_for_cancel() {
        // GTC 挂单未成交(status=LIVE)→ Live{order_id},引擎据此立即 cancel。
        let addr = mini_server(r#"{"order_id":"o-live-1","status":"LIVE","filled_size":0.0,"avg_price":0.0}"#);
        let mut b = SidecarBroker::new(format!("http://{}", addr), "GTC".into(), 1000.0);
        match block_on(b.place_buy_gtc("t1", "c1", 5.0, 0.045)).unwrap() {
            GtcResult::Live { order_id, shares, .. } => {
                assert_eq!(order_id, "o-live-1");
                assert_eq!(shares, 5.0);
            }
            GtcResult::Filled(_) => panic!("expected Live"),
        }
    }

    #[test]
    fn cancel_order_posts_to_sidecar() {
        let addr = mini_server(r#"{"status":"CANCELLED"}"#);
        let mut b = SidecarBroker::new(format!("http://{}", addr), "GTC".into(), 1000.0);
        assert!(block_on(b.cancel_order("o-live-1")).is_ok());
    }

    #[test]
    fn place_sell_fills_and_credits_cash() {
        // 卖出持仓:成交 5 股 @ 0.40 → cash += 2.00。
        let addr = mini_server(
            r#"{"order_id":"s1","status":"FILLED","filled_size":5.0,"avg_price":0.40}"#,
        );
        let mut b = SidecarBroker::new(format!("http://{}", addr), "FOK".into(), 1000.0);
        let f = block_on(b.place_sell("t1", "c1", 5.0, 0.40)).unwrap();
        assert_eq!(f.size, 5.0);
        assert!((b.cash() - (1000.0 + 5.0 * 0.40)).abs() < 1e-9);
    }

    #[test]
    fn place_sell_not_filled_returns_err() {
        // 卖单未成交(status != FILLED)→ Err,现金不变,仓位不动。
        let addr = mini_server(r#"{"order_id":"s1","status":"FAILED","filled_size":0.0,"avg_price":0.0}"#);
        let mut b = SidecarBroker::new(format!("http://{}", addr), "FOK".into(), 1000.0);
        assert!(block_on(b.place_sell("t1", "c1", 5.0, 0.40)).is_err());
        assert!((b.cash() - 1000.0).abs() < 1e-9);
    }

    #[test]
    fn get_positions_parses_condition_cur_price() {
        let addr = mini_server(
            r#"{"data":[{"conditionId":"c1","asset":"t1","size":5.0,"avgPrice":0.15,"curPrice":0.45},
                      {"conditionId":"c2","asset":"t2","size":2.0,"avgPrice":0.2,"curPrice":0.1}]}"#,
        );
        let b = SidecarBroker::new(format!("http://{}", addr), "FOK".into(), 1000.0);
        let ps = block_on(b.get_positions()).unwrap();
        assert_eq!(ps.len(), 2);
        assert_eq!(ps[0].condition_id, "c1");
        assert!((ps[0].cur_price - 0.45).abs() < 1e-9);
        assert!((ps[1].avg_price - 0.2).abs() < 1e-9);
    }

    #[test]
    fn reconcile_posts_and_parses_unresolved() {
        let addr = mini_server(r#"{"checked":3,"adopted":2,"resolved_refunded":1,"unresolved":0}"#);
        let b = SidecarBroker::new(format!("http://{}", addr), "FOK".into(), 1000.0);
        assert_eq!(block_on(b.reconcile()).unwrap(), 0);
    }

    #[test]
    fn reconcile_unresolved_positive() {
        let addr = mini_server(r#"{"checked":1,"adopted":0,"resolved_refunded":0,"unresolved":1}"#);
        let b = SidecarBroker::new(format!("http://{}", addr), "FOK".into(), 1000.0);
        assert_eq!(block_on(b.reconcile()).unwrap(), 1);
    }

    #[test]
    fn reconcile_fails_when_sidecar_unreachable() {
        let b = SidecarBroker::new("http://127.0.0.1:1".into(), "FOK".into(), 1000.0);
        assert!(block_on(b.reconcile()).is_err());
    }

    #[test]
    fn place_buy_fails_on_zero_fill() {
        let addr = mini_server(
            r#"{"order_id":"o1","status":"FAILED","filled_size":0.0,"avg_price":0.0}"#,
        );
        let mut b = SidecarBroker::new(format!("http://{}", addr), "FOK".into(), 1000.0);
        assert!(block_on(b.place_buy("t1", "c1", 100.0, 0.99)).is_err());
    }

    #[test]
    fn balance_parses_from_sidecar() {
        let addr = mini_server(r#"{"balance":"18314426","allowances":{}}"#);
        let b = SidecarBroker::new(format!("http://{}", addr), "FOK".into(), 1000.0);
        assert!((block_on(b.balance()).unwrap() - 18.314426).abs() < 1e-6);
    }
}

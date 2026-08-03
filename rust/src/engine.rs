// Task 16: 时钟式 gamma 市场发现 (clock-based discovery).
//
// Data fact (verified live): the `?slug=` query param on gamma does NOT work —
// `GET /markets?slug=btc-updown-&closed=false` returns `[]`. The active 5-min
// window slug is instead deterministic:
//   {underlying}-updown-5m-{floor(now/300)*300}
// resolved via the PATH form `GET /markets/slug/{slug}` (verified working for
// btc/eth/xrp/sol). Each market's `clobTokenIds` is a JSON-array STRING
// (e.g. "[\"tok1\",\"tok2\"]"); we parse both that and a bare comma-string.
// The token list is index-aligned with `outcomes` (Up=index 0, Down=index 1).

use anyhow::Result;
use serde_json::Value;
use std::time::{SystemTime, UNIX_EPOCH};

pub const WINDOW_SECS: i64 = 300; // 5m

/// 时钟 bucket:把 now 对齐到 5 分钟窗口起点。
pub fn bucket_start(now: i64) -> i64 {
    (now / WINDOW_SECS) * WINDOW_SECS
}

/// 构造确定性的窗口 slug。
pub fn slug_for(underlying: &str, bucket: i64) -> String {
    format!("{}-updown-5m-{}", underlying, bucket)
}

/// 解析 gamma 的 clobTokenIds 字段:可能是 JSON 数组字符串
/// ("[\"tok1\",\"tok2\"]") 或逗号分隔字符串 ("tok1,tok2");null/数组返回空。
pub fn parse_token_ids(v: &Value) -> Vec<String> {
    match v.as_str() {
        Some(s) => {
            let s = s.trim();
            if s.starts_with('[') {
                serde_json::from_str::<Vec<String>>(s).unwrap_or_default()
            } else {
                s.split(',')
                    .map(|t| t.trim().to_string())
                    .filter(|t| !t.is_empty())
                    .collect()
            }
        }
        None => Vec::new(),
    }
}

/// 列出给定 underlying 当前 bucket 的活跃 updown 市场,返回
/// (slug, up_token, down_token, condition_id)。
pub async fn discover_active_markets(underlying: &str) -> Result<Vec<(String, String, String, String)>> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    discover_bucket(underlying, bucket_start(now)).await
}

/// 解析指定 bucket 的市场(slug 由时钟推导,path 形式解析)。
pub async fn discover_bucket(underlying: &str, bucket: i64) -> Result<Vec<(String, String, String, String)>> {
    let slug = slug_for(underlying, bucket);
    let url = format!("https://gamma-api.polymarket.com/markets/slug/{slug}");
    let resp = reqwest::get(&url).await?;
    let m: Value = resp.json().await?;
    // slug 不存在时 gamma 返回 {"type":"not found error","error":"slug not found"},
    // clobTokenIds 为 null -> parse 为空 -> 返回空 vec,不 panic。
    let toks = parse_token_ids(&m["clobTokenIds"]);
    if toks.len() < 2 {
        return Ok(Vec::new());
    }
    let got_slug = m["slug"].as_str().map(|s| s.to_string()).unwrap_or(slug);
    let cond = m["conditionId"].as_str().unwrap_or("").to_string();
    Ok(vec![(got_slug, toks[0].clone(), toks[1].clone(), cond)])
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn bucket_rounds_to_5m() {
        assert_eq!(bucket_start(1785775655), 1785775500);
        assert_eq!(bucket_start(1785775500), 1785775500);
        assert_eq!(bucket_start(1785775800), 1785775800); // 下一个边界
    }

    #[test]
    fn slug_shape_matches_parse_window() {
        let slug = slug_for("btc", 1785775500);
        assert_eq!(slug, "btc-updown-5m-1785775500");
        let w = crate::market_state::parse_window(&slug).unwrap();
        assert_eq!(w.underlying, "btc");
        assert_eq!(w.end_ts - w.start_ts, 300);
    }

    #[test]
    fn parse_token_ids_json_array_string() {
        let v = json!("[\"tok1\",\"tok2\"]");
        assert_eq!(parse_token_ids(&v), vec!["tok1", "tok2"]);
    }

    #[test]
    fn parse_token_ids_comma_string() {
        let v = json!("tok1,tok2");
        assert_eq!(parse_token_ids(&v), vec!["tok1", "tok2"]);
    }

    #[test]
    fn parse_token_ids_null_or_array_is_empty() {
        assert!(parse_token_ids(&Value::Null).is_empty());
        assert!(parse_token_ids(&json!([])).is_empty());
    }
}

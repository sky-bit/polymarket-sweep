// comeback 策略:动态阈值(第 15 百分位)计算 + 更新。
//
// 纯函数 percentile_15 与 DB 读写 update_threshold 分离:前者便于单测对照 numpy,
// 后者把"读最近 N 期 -> 算 p15 -> upsert 缓存"原子化供主循环结算后调用。

use crate::store::Store;
use anyhow::Result;

/// 第 15 百分位(线性插值法,与 numpy.percentile 默认一致)。空样本返回 None。
/// 升序排序后 index = 0.15 * (n-1),取相邻整数位线性插值。
pub fn percentile_15(samples: &[f64]) -> Option<f64> {
    if samples.is_empty() {
        return None;
    }
    let mut v: Vec<f64> = samples.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let n = v.len();
    let idx = 0.15 * (n as f64 - 1.0);
    let lo = idx.floor() as usize;
    let hi = idx.ceil() as usize;
    if lo == hi {
        Some(v[lo])
    } else {
        let frac = idx - lo as f64;
        Some(v[lo] + (v[hi] - v[lo]) * frac)
    }
}

/// 读最近 N 期 winner_lowest_ask、算 percentile_15、upsert 阈值缓存。
/// 返回新阈值(样本 0 返回 None,调用方据此跳过第三档)。now 为写入时间戳。
pub fn update_threshold(store: &Store, underlying: &str, window: i64, now: i64) -> Result<Option<f64>> {
    let samples = store.recent_winner_lowests(underlying, window)?;
    let sample_size = samples.len() as i64;
    let p = percentile_15(&samples);
    if let Some(p15) = p {
        store.upsert_comeback_threshold(underlying, p15, sample_size, now)?;
    }
    Ok(p)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_15_empty_is_none() {
        assert!(percentile_15(&[]).is_none());
    }

    #[test]
    fn percentile_15_single_sample() {
        assert_eq!(percentile_15(&[0.30]), Some(0.30));
    }

    #[test]
    fn percentile_15_known_values() {
        // 10 个样本 0.10..0.19,numpy.percentile(arr,15) = 0.1135
        let s: Vec<f64> = (0..10).map(|i| 0.10 + i as f64 * 0.01).collect();
        let p = percentile_15(&s).unwrap();
        assert!((p - 0.1135).abs() < 1e-9, "got {p}");
    }

    #[test]
    fn percentile_15_sorted_ascending() {
        // 已升序不影响结果
        let s = vec![0.05, 0.10, 0.20, 0.30, 0.40];
        let p1 = percentile_15(&s).unwrap();
        let mut s2 = s.clone();
        s2.reverse();
        let p2 = percentile_15(&s2).unwrap();
        assert!((p1 - p2).abs() < 1e-9);
    }

    #[test]
    fn percentile_15_lowest_in_small_sample() {
        // 2 个样本:idx=0.15*1=0.15 -> 0.10 + (0.20-0.10)*0.15 = 0.115
        let p = percentile_15(&[0.10, 0.20]).unwrap();
        assert!((p - 0.115).abs() < 1e-9);
    }

    #[test]
    fn update_threshold_none_when_empty() {
        let store = Store::open(":memory:").unwrap();
        let p = update_threshold(&store, "eth", 50, 1000).unwrap();
        assert!(p.is_none());
        // 样本 0 不 upsert(threshold 表仍空)
        assert!(store.load_comeback_threshold("eth").unwrap().is_none());
    }

    #[test]
    fn update_threshold_writes_and_returns() {
        let store = Store::open(":memory:").unwrap();
        for i in 0..50 {
            let end_ts = 1000 + i * 300;
            store.insert_comeback_dist(end_ts, "eth", "up", 0.10 + i as f64 * 0.001, 1.0, end_ts).unwrap();
        }
        let p = update_threshold(&store, "eth", 50, 99999).unwrap();
        assert!(p.is_some());
        let (stored, n) = store.load_comeback_threshold("eth").unwrap().unwrap();
        assert!((stored - p.unwrap()).abs() < 1e-9);
        assert_eq!(n, 50);
    }

    #[test]
    fn update_threshold_uses_partial_sample() {
        // 仅 5 期样本:仍算(冷启动),sample_size=5
        let store = Store::open(":memory:").unwrap();
        for i in 0..5 {
            store.insert_comeback_dist(1000 + i * 300, "eth", "up", 0.20 + i as f64 * 0.01, 1.0, 1000).unwrap();
        }
        let p = update_threshold(&store, "eth", 50, 2000).unwrap();
        assert!(p.is_some());
        let (_, n) = store.load_comeback_threshold("eth").unwrap().unwrap();
        assert_eq!(n, 5);
    }
}

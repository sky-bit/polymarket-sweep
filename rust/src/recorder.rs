// comeback 数据积累模块:跟踪每期每方向的盘中最低 best_ask,结算后写 comeback_dist。
//
// 与 trader(实盘模拟)并行跑:同一 WSS book 事件先经 recorder 记最低价,
// 再经 trader 判触发。recorder 不下单、不限上限,纯记录供分布与调优。

use crate::comeback::update_threshold;
use crate::store::Store;
use anyhow::Result;
use std::collections::HashMap;

/// 只降不升的最低值跟踪器。best_ask=None(空盘口)不更新。
#[derive(Debug, Clone, Default)]
pub struct LowestTracker {
    pub lowest: Option<f64>,
}

impl LowestTracker {
    pub fn new() -> Self { Self::default() }
    pub fn update(&mut self, best_ask: Option<f64>) {
        match (self.lowest, best_ask) {
            (None, Some(a)) => self.lowest = Some(a),
            (Some(cur), Some(a)) if a < cur => self.lowest = Some(a),
            _ => {}
        }
    }
}

/// 内存 key:(underlying, window_end_ts, side) -> tracker。滚动后 evict。
/// HashMap 的 key 用 String 拼接(underlying|window_end|side)便于测试与序列化。
pub struct Recorder {
    trackers: HashMap<String, LowestTracker>,
}

fn key(underlying: &str, window_end_ts: i64, side: &str) -> String {
    format!("{underlying}|{window_end_ts}|{side}")
}

impl Recorder {
    pub fn new() -> Self { Self { trackers: HashMap::new() } }

    pub fn update_lowest(&mut self, underlying: &str, window_end_ts: i64, side: &str, best_ask: Option<f64>) {
        let k = key(underlying, window_end_ts, side);
        self.trackers.entry(k).or_insert_with(LowestTracker::new).update(best_ask);
    }

    /// 取某期某 underlying 的 (up_lowest, down_lowest)。无记录返回 (None, None)。
    pub fn lowests(&self, underlying: &str, window_end_ts: i64) -> (Option<f64>, Option<f64>) {
        let up = self.trackers.get(&key(underlying, window_end_ts, "up")).and_then(|t| t.lowest);
        let dn = self.trackers.get(&key(underlying, window_end_ts, "down")).and_then(|t| t.lowest);
        (up, dn)
    }

    /// 结算:写 comeback_dist(winner 的盘中最低 best_ask)+ 更新动态阈值。
    /// winner_lowest 取 winner_side 对应 tracker 的最低值;tracker 无记录时写 0.0
    /// (该期该方向从未收到盘口,记录 0 供调优分析,不致污染阈值——0 在分布最低端)。
    /// 注:window 参数在 Task 6 Step 3a 加入(从硬编码 50 改为透传 cfg.comeback.window)。
    /// 本 task 先用硬编码 50,Task 6 会改签名加 window 参数并同步更新本 task 的测试调用。
    pub fn settle(&mut self, store: &Store, underlying: &str, window_end_ts: i64,
                  winner_side: &str, yes_final: f64, now: i64, window: i64) -> Result<()> {
        let (up_l, dn_l) = self.lowests(underlying, window_end_ts);
        let winner_lowest = match winner_side {
            "up" => up_l.unwrap_or(0.0),
            _ => dn_l.unwrap_or(0.0),
        };
        store.insert_comeback_dist(window_end_ts, underlying, winner_side, winner_lowest, yes_final, now)?;
        update_threshold(store, underlying, window, now)?;
        Ok(())
    }

    /// 退役旧窗口 tracker(结算写入已完成,内存可释放)。
    /// 保留 window_end_ts >= keep_from 的 tracker(结算滞后窗口仍在用)。
    pub fn evict(&mut self, keep_from: i64) {
        self.trackers.retain(|k, _| {
            k.split('|').nth(1).and_then(|s| s.parse::<i64>().ok()).map_or(true, |ts| ts >= keep_from)
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracker_only_descends() {
        let mut t = LowestTracker::new();
        assert_eq!(t.lowest, None);
        t.update(Some(0.40)); assert_eq!(t.lowest, Some(0.40));
        t.update(Some(0.30)); assert_eq!(t.lowest, Some(0.30));
        t.update(Some(0.35)); assert_eq!(t.lowest, Some(0.30)); // 不升
        t.update(None); assert_eq!(t.lowest, Some(0.30)); // 空盘口不更新
        t.update(Some(0.20)); assert_eq!(t.lowest, Some(0.20));
    }

    #[test]
    fn recorder_tracks_two_sides_independently() {
        let mut r = Recorder::new();
        r.update_lowest("eth", 1000, "up", Some(0.40));
        r.update_lowest("eth", 1000, "up", Some(0.30));
        r.update_lowest("eth", 1000, "down", Some(0.45));
        let (up, dn) = r.lowests("eth", 1000);
        assert_eq!(up, Some(0.30));
        assert_eq!(dn, Some(0.45));
    }

    #[test]
    fn recorder_no_record_returns_none() {
        let r = Recorder::new();
        assert_eq!(r.lowests("btc", 999), (None, None));
    }

    #[test]
    fn settle_writes_dist_and_threshold() {
        let store = Store::open(":memory:").unwrap();
        let mut r = Recorder::new();
        r.update_lowest("eth", 1000, "up", Some(0.30));
        r.update_lowest("eth", 1000, "up", Some(0.20)); // up 最低 0.20
        r.update_lowest("eth", 1000, "down", Some(0.40));
        r.settle(&store, "eth", 1000, "up", 1.0, 1500, 50).unwrap();
        // comeback_dist 一行,winner=up,lowest=0.20
        let (ws, u, ws_side, lowest, yf): (i64, String, String, f64, f64) = store.conn
            .query_row("SELECT window_end_ts, underlying, winner_side, winner_lowest_ask, yes_final FROM comeback_dist", [],
                       |r: &rusqlite::Row| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))).unwrap();
        assert_eq!(ws, 1000);
        assert_eq!(u, "eth");
        assert_eq!(ws_side, "up");
        assert!((lowest - 0.20).abs() < 1e-9);
        assert!((yf - 1.0).abs() < 1e-9);
        // 阈值已更新(1 期样本)
        let (_, n) = store.load_comeback_threshold("eth").unwrap().unwrap();
        assert_eq!(n, 1);
    }

    #[test]
    fn settle_with_no_tracker_records_zero() {
        // 结算时该方向从未收到盘口 -> 写 0.0(调优分析,不抛错)
        let store = Store::open(":memory:").unwrap();
        let mut r = Recorder::new();
        r.settle(&store, "eth", 1000, "up", 1.0, 1500, 50).unwrap();
        let lowest: f64 = store.conn.query_row(
            "SELECT winner_lowest_ask FROM comeback_dist WHERE underlying='eth'", [], |r: &rusqlite::Row| r.get(0),
        ).unwrap();
        assert!((lowest - 0.0).abs() < 1e-9);
    }
}

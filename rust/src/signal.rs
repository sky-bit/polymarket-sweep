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

/// 双信号:盘口 favorite(best_ask <= price_min) × Chainlink 方向一致。
/// favorite_side:盘口低价边("up"/"down")。Chainlink 方向:now < ref => down 赢;now > ref => up 赢。
pub fn compute_signal(best_ask_favorite: f64, chainlink_now: f64, reference: f64,
                      price_min: f64, favorite_side: &str) -> SignalDecision {
    if best_ask_favorite > price_min {
        return SignalDecision::Skip { reason: "book not at threshold".into() };
    }
    if reference <= 0.0 {
        return SignalDecision::Skip { reason: "no reference price".into() };
    }
    let chainlink_winner = if chainlink_now >= reference { "up" } else { "down" };
    if chainlink_winner == favorite_side {
        SignalDecision::Buy { side: favorite_side.to_string() }
    } else {
        SignalDecision::Skip { reason: "chainlink contradicts book".into() }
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
        // Down 是 favorite(best_ask 0.99),行情下行(now < ref) -> Buy Down
        let d = compute_signal(0.99, 64000.0, 64010.0, 0.99, "down");
        assert!(matches!(d, SignalDecision::Buy { side } if side == "down"));
    }

    #[test]
    fn skip_when_chainlink_contradicts() {
        // favorite=Down 但行情上行 -> 跳过
        let d = compute_signal(0.99, 64020.0, 64010.0, 0.99, "down");
        assert!(matches!(d, SignalDecision::Skip{..}));
    }

    #[test]
    fn parse_window_ok() {
        let w = parse_window("btc-updown-5m-1785762900").unwrap();
        assert_eq!(w.underlying, "btc");
        assert_eq!(w.end_ts - w.start_ts, 300);
    }

    // --- edge cases (self-review) ---

    #[test]
    fn skip_when_book_above_threshold() {
        assert!(matches!(
            compute_signal(0.995, 64000.0, 64010.0, 0.99, "down"),
            SignalDecision::Skip { .. }
        ));
    }

    #[test]
    fn skip_when_reference_missing() {
        // reference <= 0 -> 无基准价,跳过(即便盘口已到价)
        assert!(matches!(
            compute_signal(0.99, 64000.0, 0.0, 0.99, "down"),
            SignalDecision::Skip { .. }
        ));
    }

    #[test]
    fn buy_at_equal_price_flat_market() {
        // best_ask == price_min 视为到价;now == ref 时上边赢(>= 语义)
        let d = compute_signal(0.99, 64010.0, 64010.0, 0.99, "up");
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
}

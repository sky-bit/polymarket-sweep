import collections
import re

from data import db as _db

from . import metrics

_WINDOW_RE = re.compile(r"([a-z]+)-updown-(\d+)m-(\d+)")
CONN = None


def init(conn):
    """绑定连接并确保 activity 表存在。

    brief 原文只设 CONN;但测试用 `sqlite3.connect(":memory:")` 全新建库,
    若不在 init 里建表,INSERT 会报 "no such table: activity"。这里补建共享
    schema(幂等,对真实库是 no-op)。
    """
    global CONN
    CONN = conn
    conn.executescript(_db.SCHEMA)


def _parse(slug):
    m = _WINDOW_RE.match(slug or "")
    if not m:
        return None
    return m.group(1), int(m.group(2)), int(m.group(3))


def _load_windows(conn, crypto_only, only_5m, price_min):
    """按 condition_id 聚合出每个窗口的 (spent, redeemed, side, price, ts, slug)。"""
    trades = conn.execute(
        "SELECT condition_id, ts, size, usdc_size, price, outcome, slug "
        "FROM activity WHERE type='TRADE'").fetchall()
    reds = conn.execute(
        "SELECT condition_id, SUM(usdc_size) FROM activity WHERE type='REDEEM' "
        "GROUP BY condition_id").fetchall()
    red_map = {r[0]: r[1] for r in reds}
    win = collections.defaultdict(list)
    for cid, ts, size, usdc, price, outcome, slug in trades:
        if price < price_min:
            continue
        p = _parse(slug)
        if crypto_only and p is None:
            continue
        if only_5m and p and p[1] != 5:
            continue
        win[cid].append({"ts": ts, "size": size, "usdc": usdc, "price": price,
                         "outcome": outcome, "slug": slug,
                         "wend": p[2] + p[1]*60 if p else None})
    return win, red_map


def run_rules_backtest(conn, rules):
    init(conn)
    win, red_map = _load_windows(conn, rules["crypto_only"], rules["only_5m"],
                                 rules["price_min"])
    base_pnls, ruled_pnls = [], []
    base_loss = ruled_loss = 0
    daily = {}         # day -> ruled pnl accumulated (for daily stop)
    cooldown_until = {}  # day -> ts; windows earlier than this are skipped
    stopped_days = set()  # days whose running loss already breached daily_stop
    for cid, items in win.items():
        total_cost = sum(i["usdc"] for i in items)
        redeemed = red_map.get(cid, 0.0)
        base_pnls.append(redeemed - total_cost)
        if redeemed < total_cost - 0.01:
            base_loss += 1
        # 应用规则
        if rules["entry_window_s"] < 999:
            items = [i for i in items if i["wend"] and (i["wend"] - i["ts"]) <= rules["entry_window_s"]]
        if not items:
            continue
        # max_size_per_window 语义 = 每窗口最多买入的 SHARES(与 Rust 执行端传给 PaperBroker 的
        # 份额口径一致,校准结论才与真实执行一致)。窗口实际成交集合(trim 后)累计 win_shares 份、
        # 成本 win_cost;真实数据 usdc_size == size*price,故均价 avg_price = win_cost/win_shares
        # 即份额加权均价。只买 capped_shares 份 → 名义投入 capped_notional = capped_shares * avg_price。
        # 折算分母必须用 FULL 窗口总成本 total_cost(trim 前):窗口总投资 = total_cost,赎回按
        # 投入比例分配 rpnl = redeemed * capped_notional/total_cost - capped_notional。若用
        # trim 后的 win_cost,当 trim 只留临收盘成交时 win_cost 很小,PnL 会被放大 10-60x。
        win_cost = sum(i["usdc"] for i in items)
        win_shares = sum(i["size"] for i in items)
        avg_price = (win_cost / win_shares) if win_shares else 0.0
        capped_shares = min(win_shares, rules["max_size_per_window"])
        capped_notional = capped_shares * avg_price
        day = items[0]["ts"] // 86400
        # 当日亏损达阈值即停:该日已标记停止,当天后续窗口一律不再处理(不产生盈亏)
        if day in stopped_days:
            continue
        # 亏损冷却:亏损窗口后跳过 cooldown_after_loss 个窗口(每窗按 300s 计)
        if rules["cooldown_after_loss"] and day in cooldown_until and items[0]["ts"] < cooldown_until[day]:
            continue
        rpnl = (redeemed / total_cost * capped_notional) - capped_notional if total_cost else 0.0
        daily[day] = daily.get(day, 0.0) + rpnl
        if rules["daily_stop"] > 0 and daily[day] < -rules["daily_stop"]:
            # 触发窗口按真实盈亏计入;标记该日停止,后续窗口当天不再处理
            stopped_days.add(day)
        ruled_pnls.append(rpnl)
        if rpnl < -0.01:
            ruled_loss += 1
            if rules["cooldown_after_loss"]:
                cooldown_until[day] = items[0]["ts"] + rules["cooldown_after_loss"] * 300
    base = metrics.pnl_stats(base_pnls)
    # brief 测试断言 res["baseline"]["n_markets"];补进 baseline 供其断言
    base["n_markets"] = len(win)
    ruled = metrics.pnl_stats(ruled_pnls)
    return {"baseline": base, "ruled": ruled,
            "n_markets": len(win), "n_ruled_windows": len(ruled_pnls),
            "big_losses": {"baseline": base_loss, "ruled": ruled_loss}}

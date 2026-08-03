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
    daily = {}       # day -> ruled pnl for daily stop
    cooldown_until = {}  # day -> ts after which allowed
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
        capped = min(sum(i["usdc"] for i in items), rules["max_size_per_window"])
        day = items[0]["ts"] // 86400
        if rules["cooldown_after_loss"] and day in cooldown_until and items[0]["ts"] < cooldown_until[day]:
            continue
        rpnl = (redeemed / total_cost * capped) - capped if total_cost else 0.0
        daily[day] = daily.get(day, 0.0) + rpnl
        if rules["daily_stop"] > 0 and daily[day] < -rules["daily_stop"]:
            daily[day] = 0.0  # 当日停止,把该窗口收益归零(近似)
            rpnl = -capped
        ruled_pnls.append(rpnl)
        if rpnl < -0.01:
            ruled_loss += 1
    base = metrics.pnl_stats(base_pnls)
    # brief 测试断言 res["baseline"]["n_markets"];补进 baseline 供其断言
    base["n_markets"] = len(win)
    ruled = metrics.pnl_stats(ruled_pnls)
    return {"baseline": base, "ruled": ruled,
            "n_markets": len(win), "n_ruled_windows": len(ruled_pnls),
            "big_losses": {"baseline": base_loss, "ruled": ruled_loss}}

import json
import re
from data.polymarket_api import get_market_by_slug, get_prices_history

_WINDOW_RE = re.compile(r"([a-z]+)-updown-(\d+)m-(\d+)")

def parse_window(slug):
    m = _WINDOW_RE.match(slug or "")
    if not m:
        return None
    return m.group(1), int(m.group(2)), int(m.group(3))


def _to_list(v):
    # gamma 把 outcomes/outcomePrices/clobTokenIds 返回成 JSON 数组串、逗号串,有时直接是 list
    if isinstance(v, list):
        return v
    if isinstance(v, str):
        s = v.strip()
        if s.startswith("["):
            try:
                return json.loads(s)
            except ValueError:
                pass
        return [x.strip() for x in s.split(",") if x.strip()]
    return []


def _resolved_winner(outcomes, outcome_prices):
    # outcomePrices: ["1","0"] aligned with outcomes order
    if not outcomes or not outcome_prices:
        return None
    for o, p in zip(outcomes, outcome_prices):
        if float(p) >= 0.999:
            return o
    return None


def _favorite_when(ph_list, threshold, entry_window_s, window_end):
    """返回在[window_end±entry_window_s]内价格≥threshold 的最大 price,否则 None。

    用 ± 对称窗口:涨跌盘结算有延迟,0.99+ 价位常在名义收盘后 ~30s 才出现
    (实测首次 0.99+ 在收盘后 +22..+92s,中位 +31.5s)。窗口同时覆盖收盘前
    临收盘触发(买太早被翻盘的亏损案例)与收盘后结算触发(扫尾主场景)。
    """
    best = None
    for pt in ph_list:
        t, p = pt["t"], pt["p"]
        if window_end - entry_window_s <= t <= window_end + entry_window_s and p >= threshold:
            best = p if best is None else max(best, p)
    return best


def run_signal_backtest(slugs, threshold=0.99, entry_window_s=10, sample_limit=200):
    n = fired = won = 0
    pnls = []
    for slug in slugs[:sample_limit]:
        w = parse_window(slug)
        if not w:
            continue
        _, minutes, start_ts = w
        window_end = start_ts + minutes * 60
        mk = get_market_by_slug(slug)
        outcomes = _to_list(mk.get("outcomes"))
        prices = _to_list(mk.get("outcomePrices"))
        winner = _resolved_winner(outcomes, prices)
        token_ids = _to_list(mk.get("clobTokenIds"))
        if not winner or len(token_ids) < 2:
            continue
        n += 1
        # 找出在窗口内任意 token 触发阈值的时刻与买价
        buy_price = None
        buy_outcome = None
        for oi, tok in enumerate(token_ids):
            ph = get_prices_history(tok, start_ts, window_end + entry_window_s)
            p = _favorite_when(ph, threshold, entry_window_s, window_end)
            if p is not None and (buy_price is None or p <= buy_price):
                buy_price = p
                buy_outcome = outcomes[oi]
        if buy_price is None:
            continue
        fired += 1
        pnl_pct = (1.0 - buy_price) if buy_outcome == winner else -buy_price
        pnls.append(pnl_pct)
        if buy_outcome == winner:
            won += 1
    return {"n": n, "signal_fired": fired, "won": won,
            "win_rate": (won / fired) if fired else 0.0,
            "avg_pnl_pct": (sum(pnls) / len(pnls)) if pnls else 0.0}

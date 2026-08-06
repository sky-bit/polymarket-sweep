from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
import sys, pathlib, time, logging, re, sqlite3
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from data import db, polymarket_api
from data.monitor import TARGET
from backtest import metrics

logger = logging.getLogger(__name__)

app = FastAPI(title="Polymarket Sweep")
HERE = pathlib.Path(__file__).resolve().parent


@app.get("/api/user/overview")
def user_overview():
    with db.connect() as conn:
        trades = conn.execute("SELECT ts, usdc_size, condition_id FROM activity WHERE type='TRADE'").fetchall()
        reds = conn.execute("SELECT condition_id, SUM(usdc_size) FROM activity WHERE type='REDEEM' GROUP BY condition_id").fetchall()
        total_spent = conn.execute("SELECT COALESCE(SUM(usdc_size), 0) FROM activity WHERE type='TRADE'").fetchone()[0]
        total_redeemed = conn.execute("SELECT COALESCE(SUM(usdc_size), 0) FROM activity WHERE type='REDEEM'").fetchone()[0]
    red_map = {r[0]: r[1] for r in reds}
    spent = {}
    first_ts = {}
    for ts, usdc, cid in trades:
        spent[cid] = spent.get(cid, 0.0) + (usdc or 0.0)
        if cid not in first_ts or ts < first_ts[cid]:
            first_ts[cid] = ts
    pnls = [red_map.get(c, 0.0) - spent[c] for c in sorted(spent, key=first_ts.__getitem__)]
    stats = metrics.pnl_stats(pnls)
    return {"net_pnl": stats["total_pnl"], "win_rate": stats["win_rate"],
            "n_markets": len(pnls), "max_drawdown": stats["max_drawdown"],
            "avg_win": stats["avg_win"], "avg_loss": stats["avg_loss"],
            "total_spent": total_spent, "total_redeemed": total_redeemed}


@app.get("/api/user/positions")
def user_positions():
    fetched_at = int(time.time())
    try:
        raw = polymarket_api.get_positions(TARGET)
    except Exception as exc:
        logger.error("get_positions failed for %s: %s", TARGET, exc)
        return {"positions": [], "error": str(exc), "fetched_at": fetched_at}
    positions = [
        {
            "title": p.get("title"),
            "outcome": p.get("outcome"),
            "size": p.get("size"),
            "avg_price": p.get("avgPrice"),
            "current_value": p.get("currentValue"),
            "cash_pnl": p.get("cashPnl"),
            "percent_pnl": p.get("percentPnl"),
            "cur_price": p.get("curPrice"),
            "redeemable": p.get("redeemable"),
            "end_date": p.get("endDate"),
            "condition_id": p.get("conditionId"),
        }
        for p in raw
    ]
    return {"positions": positions, "fetched_at": fetched_at, "count": len(positions)}


@app.get("/api/user/activity")
def user_activity():
    fetched_at = int(time.time())
    try:
        raw = polymarket_api.get_activity_live(TARGET, limit=20)
    except Exception as exc:
        logger.error("get_activity_live failed for %s: %s", TARGET, exc)
        return {"activity": [], "error": str(exc), "fetched_at": fetched_at}
    activity = [
        {
            "ts": a.get("timestamp"),
            "type": a.get("type"),
            "side": a.get("side"),
            "size": a.get("size"),
            "price": a.get("price"),
            "usdc_size": a.get("usdcSize"),
            "outcome": a.get("outcome"),
            "title": a.get("title"),
            "slug": a.get("slug"),
        }
        for a in raw
    ]
    return {"activity": activity, "fetched_at": fetched_at, "count": len(activity)}


@app.get("/api/backtest/results")
def backtest_results():
    with db.connect() as conn:
        rows = conn.execute("SELECT params, total_pnl, win_rate, max_drawdown, n_markets FROM backtest_results ORDER BY total_pnl DESC LIMIT 20").fetchall()
    return [{"params": r[0], "total_pnl": r[1], "win_rate": r[2], "max_drawdown": r[3], "n_markets": r[4]} for r in rows]


@app.get("/api/live/pnl")
def paper_pnl():
    with db.connect() as conn:
        rows = conn.execute("SELECT ts, realized, equity FROM sim_pnl ORDER BY ts").fetchall()
    return [{"ts": r[0], "realized": r[1], "equity": r[2]} for r in rows]


_PNL_RE = re.compile(r"pnl=(-?\d+(?:\.\d+)?)")


def _product_label(underlying: object, minutes: object) -> str:
    """'BTC'+5 -> 'BTC·5m'. NULL/empty underlying (pre-multi-product rows) -> '—'."""
    if not underlying:
        return "—"
    if minutes:
        return f"{underlying}·{int(minutes)}m"
    return str(underlying)


@app.get("/api/live/ledger")
def paper_ledger():
    """Sweep Ledger: recent BUY + settle rows from `signals`, newest first (~20).

    Product is derived from (underlying, minutes) -> "BTC·5m"; rows written before
    the multi-product migration have NULL underlying and fall back to "—".
    size/price/outcome come from `sim_fills` joined by condition_id (earliest fill
    per condition, so a re-bought window does not duplicate). Settle pnl is parsed
    from `reason` ("pnl=2.50") — that is the per-signal settled amount, whereas
    sim_pnl.realized is aggregated per tick and is therefore not a reliable key.
    """
    with db.connect() as conn:
        rows = conn.execute(
            """
            SELECT s.ts, s.side, s.book_price, s.decision, s.reason, s.underlying, s.minutes,
                   f.size, f.price, f.outcome
            FROM signals s
            LEFT JOIN (
              SELECT condition_id, MIN(ts) AS mts FROM sim_fills GROUP BY condition_id
            ) x ON x.condition_id = s.condition_id
            LEFT JOIN sim_fills f ON f.condition_id = s.condition_id AND f.ts = x.mts
            WHERE s.decision IN ('WON', 'LOST', 'BUY')
            ORDER BY s.ts DESC, s.id DESC
            LIMIT 20
            """
        ).fetchall()
    out = []
    for r in rows:
        ts, side, book, decision, reason, underlying, minutes, size, price, outcome = r
        settled = decision in ("WON", "LOST")
        m = _PNL_RE.search(reason or "")
        out.append({
            "ts": ts,
            "product": _product_label(underlying, minutes),
            "action": "SETTLE" if settled else "BUY",
            "side": outcome or (side if not settled else None),
            "size": size,
            "price": price if price is not None else book,
            "outcome": outcome or None,
            "pnl": float(m.group(1)) if m else None,
            "status": decision if settled else None,
        })
    return out


@app.get("/api/live/missed")
def live_missed():
    """未成交窗口(详情:峰值卖价/方向/是否结算滞后窗),newest first (~30)。"""
    with db.connect() as conn:
        rows = conn.execute(
            "SELECT window_start_ts, underlying, minutes, reason, ts, max_ask, side, post_end "
            "FROM missed_windows ORDER BY ts DESC, id DESC LIMIT 30"
        ).fetchall()
    return [
        {"window_start_ts": r[0], "underlying": r[1], "minutes": r[2], "reason": r[3], "ts": r[4],
         "max_ask": r[5] or 0.0, "side": r[6] or "", "post_end": bool(r[7])}
        for r in rows
    ]


@app.get("/api/comeback/threshold")
def comeback_threshold():
    """Comeback 阈值表(各币种的 p15 起触发线)。

    comeback_threshold 由 Rust 的 Store::open 在 bot 启动时创建。
    若 dashboard 先于 bot 启动(fresh DB),表不存在 -> 返回空列表(fail-safe)。
    """
    try:
        with db.connect() as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT underlying, percentile_15, sample_size, updated_ts "
                "FROM comeback_threshold ORDER BY underlying"
            ).fetchall()
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc).lower():
            return {"thresholds": []}
        raise
    return {"thresholds": [dict(r) for r in rows]}


@app.get("/api/comeback/dist")
def comeback_dist(limit: int = 100):
    """Comeback 分布表(窗口结算记录,最新在前)。

    comeback_dist 由 Rust 的 Store::open 创建;表缺失时返回空列表。
    """
    try:
        with db.connect() as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT window_end_ts, underlying, winner_side, winner_lowest_ask, yes_final "
                "FROM comeback_dist ORDER BY window_end_ts DESC LIMIT ?",
                [limit],
            ).fetchall()
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc).lower():
            return {"dist": []}
        raise
    return {"dist": [dict(r) for r in rows]}


@app.get("/api/comeback/fills")
def comeback_fills():
    """Comeback 触发成交(sim_fills 中 side LIKE 'CB_T%' 的行,最新在前,最多 100)。

    复用既有 sim_fills 表(随主 schema 创建),不需要 try/except —— 表始终存在。
    """
    with db.connect() as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT ts, underlying, side, size, price, window_end_ts "
            "FROM sim_fills WHERE side LIKE 'CB_T%' ORDER BY ts DESC LIMIT 100"
        ).fetchall()
    return {"fills": [dict(r) for r in rows]}


@app.get("/")
def index():
    return FileResponse(HERE / "static" / "index.html")


app.mount("/static", StaticFiles(directory=HERE / "static"), name="static")

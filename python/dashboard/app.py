from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
import sys, pathlib, time, logging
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


@app.get("/api/paper/pnl")
def paper_pnl():
    with db.connect() as conn:
        rows = conn.execute("SELECT ts, realized, equity FROM sim_pnl ORDER BY ts").fetchall()
    return [{"ts": r[0], "realized": r[1], "equity": r[2]} for r in rows]


@app.get("/")
def index():
    return FileResponse(HERE / "static" / "index.html")


app.mount("/static", StaticFiles(directory=HERE / "static"), name="static")

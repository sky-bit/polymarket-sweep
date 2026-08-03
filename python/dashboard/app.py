from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from data import db
from backtest import metrics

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

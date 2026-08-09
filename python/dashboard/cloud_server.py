"""云端看板服务(标准库,无 FastAPI 依赖)。读同步过来的 sim.db 快照,
提供 comeback 三端点 + 静态 HTML/JS。后端 bot 仍在本机,此处只读 DB 快照。

部署:pm2 start server.py --name poly-sweep-dashboard --interpreter python3
端口 8050(避开 lingfen 80/3001/4000, xueban 4001, poly-dashboard 4090)。
"""
import json
import os
import re
import sqlite3
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse

HERE = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(HERE, "sim.db")
STATIC_DIR = os.path.join(HERE, "static")
_PNL_RE = re.compile(r"pnl=([+-]?\d+\.?\d*)", re.IGNORECASE)


def _connect():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def comeback_stats():
    """双策略 A/B KPI + 权益曲线。"""
    if not os.path.exists(DB_PATH):
        return {"A": {}, "B": {}, "avg_threshold": None, "avg_sample_size": None}
    conn = _connect()
    try:
        avg_thr = None
        try:
            row = conn.execute(
                "SELECT AVG(percentile_15) AS a, AVG(sample_size) AS n FROM comeback_threshold"
            ).fetchone()
            if row and row["a"] is not None:
                avg_thr = (row["a"], int(row["n"]))
        except sqlite3.OperationalError:
            pass

        def strat_stats(prefix):
            fills = conn.execute(
                "SELECT asset, price, size, underlying, side FROM sim_fills "
                "WHERE side LIKE ?", [prefix + "_T%"],
            ).fetchall()
            settled_pnl = 0.0
            wins = losses = open_n = 0
            best = worst = 0.0
            settled = []
            for f in fills:
                pfx = (f["side"] or "").split("_T")[0] + "_T"
                s = conn.execute(
                    "SELECT reason, ts FROM signals "
                    "WHERE asset = ? AND side LIKE ? AND decision IN ('WON','LOST') "
                    "ORDER BY ts LIMIT 1",
                    [f["asset"], pfx + "%"],
                ).fetchone()
                if not s:
                    open_n += 1
                    continue
                m = _PNL_RE.search(s["reason"] or "")
                pnl = float(m.group(1)) if m else 0.0
                settled.append((s["ts"], pnl))
                settled_pnl += pnl
                if pnl >= 0:
                    wins += 1
                    best = max(best, pnl)
                else:
                    losses += 1
                    worst = min(worst, pnl)
            settled.sort(key=lambda x: x[0])
            cum = 0.0
            curve = []
            for ts, pnl in settled:
                cum += pnl
                curve.append({"ts": ts, "cumulative": round(cum, 4)})
            total = wins + losses
            return {
                "cumulative_pnl": round(settled_pnl, 4),
                "win_rate": round(wins / total, 4) if total else 0.0,
                "settled": total,
                "open": open_n,
                "wins": wins,
                "losses": losses,
                "best_pnl": round(best, 4),
                "worst_pnl": round(worst, 4),
                "equity_curve": curve,
            }

        return {
            "A": strat_stats("CMA"),
            "B": strat_stats("CMB"),
            "avg_threshold": avg_thr[0] if avg_thr else None,
            "avg_sample_size": avg_thr[1] if avg_thr else None,
        }
    except sqlite3.OperationalError:
        return {"A": {}, "B": {}, "avg_threshold": None, "avg_sample_size": None}
    finally:
        conn.close()


def comeback_trades():
    """交易台账:每笔 BUY fill 关联结算。"""
    out = []
    if not os.path.exists(DB_PATH):
        return {"trades": out}
    conn = _connect()
    try:
        buys = conn.execute(
            "SELECT ts, condition_id, asset, side AS tier, size, price, outcome AS direction, "
            "window_end_ts, underlying, minutes "
            "FROM sim_fills WHERE side LIKE 'CM%' ORDER BY ts DESC LIMIT 200"
        ).fetchall()
        thr = {}
        try:
            for r in conn.execute(
                "SELECT underlying, percentile_15, sample_size FROM comeback_threshold"
            ):
                thr[r["underlying"]] = (r["percentile_15"], r["sample_size"])
        except sqlite3.OperationalError:
            pass
        for b in buys:
            prefix = b["tier"].split("_T")[0] + "_T"
            settle = conn.execute(
                "SELECT decision, reason, ts FROM signals "
                "WHERE asset = ? AND side LIKE ? AND decision IN ('WON','LOST') "
                "ORDER BY ts DESC LIMIT 1",
                [b["asset"], prefix + "%"],
            ).fetchone()
            status = "OPEN"
            pnl = None
            settle_ts = None
            won_side = None
            if settle:
                status = settle["decision"]
                settle_ts = settle["ts"]
                m = _PNL_RE.search(settle["reason"] or "")
                pnl = float(m.group(1)) if m else None
                won_side = b["direction"] if status == "WON" else (
                    "down" if b["direction"] == "up" else "up"
                )
            cost = (b["price"] or 0.0) * (b["size"] or 0.0)
            ret = (pnl / cost) if (pnl is not None and cost > 0) else None
            tp = thr.get(b["underlying"], (None, None))
            strategy = "A" if b["tier"].startswith("CMA") else "B"
            out.append({
                "signal_ts": b["ts"], "strategy": strategy,
                "underlying": b["underlying"], "tier": b["tier"],
                "entry_price": b["price"], "threshold": tp[0],
                "sample_size": tp[1], "stake_usdc": cost, "size": b["size"],
                "direction": b["direction"], "winner_side": won_side,
                "window_end_ts": b["window_end_ts"], "settle_ts": settle_ts,
                "pnl": pnl, "return_pct": ret, "status": status,
            })
    except sqlite3.OperationalError:
        pass
    finally:
        conn.close()
    return {"trades": out}


def comeback_gates():
    """门控统计 + 最近 TWAP 拦截。"""
    if not os.path.exists(DB_PATH):
        return {"counts": {}, "buy_a": 0, "buy_b": 0, "recent": []}
    conn = _connect()
    try:
        counts = {}
        for r in conn.execute(
            "SELECT decision, COUNT(*) AS n FROM signals "
            "WHERE decision LIKE 'CM%' GROUP BY decision"
        ):
            counts[r["decision"]] = r["n"]
        buy_a = conn.execute(
            "SELECT COUNT(*) FROM sim_fills WHERE side LIKE 'CMA_T%'"
        ).fetchone()[0]
        buy_b = conn.execute(
            "SELECT COUNT(*) FROM sim_fills WHERE side LIKE 'CMB_T%'"
        ).fetchone()[0]
        recent_gates = conn.execute(
            "SELECT ts, underlying, side, book_price, chainlink_price AS twap30, "
            "reference_price AS twap60, decision, reason "
            "FROM signals WHERE decision LIKE 'CM%SKIP%' "
            "ORDER BY ts DESC LIMIT 20"
        ).fetchall()
    except sqlite3.OperationalError:
        return {"counts": {}, "buy_a": 0, "buy_b": 0, "recent": []}
    finally:
        conn.close()
    return {
        "counts": counts, "buy_a": buy_a, "buy_b": buy_b,
        "recent": [dict(r) for r in recent_gates],
    }


ROUTES = {
    "/api/comeback/stats": comeback_stats,
    "/api/comeback/trades": comeback_trades,
    "/api/comeback/gates": comeback_gates,
}

MIME = {
    ".html": "text/html; charset=utf-8",
    ".js": "application/javascript",
    ".css": "text/css",
}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass  # pm2 日志走 stdout,此处静默

    def _send(self, body, content_type, code=200):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path
        # API 路由
        if path in ROUTES:
            try:
                data = ROUTES[path]()
                self._send(json.dumps(data, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as exc:
                self._send(json.dumps({"error": str(exc)}).encode(),
                           "application/json", 500)
            return
        # 静态文件
        if path == "/" or path == "/comeback":
            fpath = os.path.join(STATIC_DIR, "comeback.html")
        elif path.startswith("/static/"):
            fpath = os.path.join(STATIC_DIR, path[len("/static/"):])
        else:
            self._send(b"not found", "text/plain", 404)
            return
        if not os.path.isfile(fpath):
            self._send(b"not found", "text/plain", 404)
            return
        ext = os.path.splitext(fpath)[1]
        ctype = MIME.get(ext, "application/octet-stream")
        with open(fpath, "rb") as fp:
            self._send(fp.read(), ctype)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8050"))
    server = HTTPServer(("0.0.0.0", port), Handler)
    print(f"poly-sweep dashboard on :{port}, db={DB_PATH}", flush=True)
    server.serve_forever()

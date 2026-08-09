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


def _settle_pnl(decision: str, reason: str | None, size, price):
    """结算盈亏:优先解析 reason 里的 `pnl=X`;孤儿结算(reason=orphan-recovered/-refund)
    没有该字段,按 status 从 BUY 的 size/price 推算(与 Rust settle_orphan 口径一致):
      WON   = size*(1-price)   (赎回 $1/股,净利)
      LOST  = -size*price      (全损)
      REFUND= 0.0              (退回成本,PnL=0)
    """
    m = _PNL_RE.search(reason or "")
    if m:
        return float(m.group(1))
    if not size or not price:
        return None
    if decision == "WON":
        return size * (1.0 - price)
    if decision == "LOST":
        return -size * price
    if decision == "REFUND":
        return 0.0
    return None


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
        pnl = _settle_pnl(decision, reason, size, price)
        out.append({
            "ts": ts,
            "product": _product_label(underlying, minutes),
            "action": "SETTLE" if settled else "BUY",
            "side": outcome or (side if not settled else None),
            "size": size,
            "price": price if price is not None else book,
            "outcome": outcome or None,
            "pnl": pnl,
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


@app.get("/api/comeback/distribution")
def comeback_distribution():
    """获胜方最低胜率分布,按品种 + 回撤 5 档 + 最低价出现时间段。
    回撤:<=20% 极端 / 21-30% 深度 / 31-40% 中度 / 41-50% 轻度 / >50% 未回撤。
    时间段:winner 最低价出现时距窗口结束的秒数(>240 前段 / 121-240 中段 / 61-120 后段 / 31-60 临尾 / <=30 最后30s)。
    """
    try:
        with db.connect() as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT underlying, winner_side, winner_lowest_ask, winner_lowest_ts, window_end_ts FROM comeback_dist "
                "WHERE winner_lowest_ask > 0 ORDER BY underlying"
            ).fetchall()
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc).lower():
            return {"underlyings": [], "total": 0}
        raise
    from collections import OrderedDict
    per = OrderedDict()
    for r in rows:
        per.setdefault(r["underlying"], []).append(r)

    def bucketize(items):
        buckets = [
            {"level": "极端回撤", "range": "≤20%", "lo": 1, "hi": 20, "count": 0, "yesCount": 0, "noCount": 0},
            {"level": "深度回撤", "range": "21~30%", "lo": 21, "hi": 30, "count": 0, "yesCount": 0, "noCount": 0},
            {"level": "中度回撤", "range": "31~40%", "lo": 31, "hi": 40, "count": 0, "yesCount": 0, "noCount": 0},
            {"level": "轻度回撤", "range": "41~50%", "lo": 41, "hi": 50, "count": 0, "yesCount": 0, "noCount": 0},
            {"level": "未回撤", "range": ">50%", "lo": 51, "hi": 99, "count": 0, "yesCount": 0, "noCount": 0},
        ]
        # 时间段:距窗口结束秒数
        slots = [
            {"slot": "开盘~前段(剩>240s)", "lo": 240, "hi": 99999, "count": 0},
            {"slot": "中段(剩121-240s)", "lo": 121, "hi": 240, "count": 0},
            {"slot": "后段(剩61-120s)", "lo": 61, "hi": 120, "count": 0},
            {"slot": "临尾(剩31-60s)", "lo": 31, "hi": 60, "count": 0},
            {"slot": "最后30s(剩0-30s)", "lo": 0, "hi": 30, "count": 0},
        ]
        yes = no = 0
        for r in items:
            pct = max(1, min(99, int(round(r["winner_lowest_ask"] * 100))))
            for b in buckets:
                if b["lo"] <= pct <= b["hi"]:
                    b["count"] += 1
                    if r["winner_side"] == "up":
                        b["yesCount"] += 1
                        yes += 1
                    else:
                        b["noCount"] += 1
                        no += 1
                    break
            # 时间段(有 ts 才统计)
            if r["winner_lowest_ts"] and r["window_end_ts"]:
                secs = r["window_end_ts"] - r["winner_lowest_ts"]
                for s in slots:
                    if s["lo"] <= secs <= s["hi"]:
                        s["count"] += 1
                        break
        total = len(items)
        deep = buckets[0]["count"] + buckets[1]["count"] + buckets[2]["count"]
        return {"buckets": buckets, "timeSlots": slots, "total": total,
                "yesWins": yes, "noWins": no, "deepDrawdowns": deep,
                "deepDrawdownRate": round(deep / total, 4) if total else 0}

    underlyings = [dict({"underlying": und}, **bucketize(items)) for und, items in per.items()]
    total = len(rows)
    return {"underlyings": underlyings, "total": total}
    def bucketize(items):
        buckets = [
            {"level": "极端回撤", "range": "≤20%", "lo": 1, "hi": 20, "count": 0, "yesCount": 0, "noCount": 0},
            {"level": "深度回撤", "range": "21~30%", "lo": 21, "hi": 30, "count": 0, "yesCount": 0, "noCount": 0},
            {"level": "中度回撤", "range": "31~40%", "lo": 31, "hi": 40, "count": 0, "yesCount": 0, "noCount": 0},
            {"level": "轻度回撤", "range": "41~50%", "lo": 41, "hi": 50, "count": 0, "yesCount": 0, "noCount": 0},
            {"level": "未回撤", "range": ">50%", "lo": 51, "hi": 99, "count": 0, "yesCount": 0, "noCount": 0},
        ]
        yes = no = 0
        for r in items:
            pct = max(1, min(99, int(round(r["winner_lowest_ask"] * 100))))
            for b in buckets:
                if b["lo"] <= pct <= b["hi"]:
                    b["count"] += 1
                    if r["winner_side"] == "up":
                        b["yesCount"] += 1
                        yes += 1
                    else:
                        b["noCount"] += 1
                        no += 1
                    break
        total = len(items)
        deep = buckets[0]["count"] + buckets[1]["count"] + buckets[2]["count"]
        return {"buckets": buckets, "total": total, "yesWins": yes, "noWins": no,
                "deepDrawdowns": deep, "deepDrawdownRate": round(deep / total, 4) if total else 0}

    underlyings = [dict({"underlying": und}, **bucketize(items)) for und, items in per.items()]
    total = len(rows)
    return {"underlyings": underlyings, "total": total}

@app.get("/api/comeback/fills")
def comeback_fills():
    """Comeback 触发成交(sim_fills 中 side LIKE 'CM%' 的行,含 CMA_/CMB_ 两策略)。

    复用既有 sim_fills 表(随主 schema 创建),不需要 try/except —— 表始终存在。
    """
    with db.connect() as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT ts, underlying, side, size, price, window_end_ts "
            "FROM sim_fills WHERE side LIKE 'CM%' OR side LIKE 'CD%' ORDER BY ts DESC LIMIT 100"
        ).fetchall()
    return {"fills": [dict(r) for r in rows]}


@app.get("/api/comeback/trades")
def comeback_trades():
    """Comeback 交易台账(双策略):每笔 BUY fill 关联其按 asset-token+strategy 的结算。

    列:信号时间/策略/入场价/阈值/下注额/份数/方向/获胜方/盈亏(USDC)/收益率/状态。
    strategy:A=纯 comeback(CMA_T*),B=+TWAP反转(CMB_T*)。
    """
    with db.connect() as conn:
        conn.row_factory = sqlite3.Row
        buys = conn.execute(
            "SELECT ts, condition_id, asset, side AS tier, size, price, outcome AS direction, "
            "window_end_ts, underlying, minutes "
            "FROM sim_fills WHERE side LIKE 'CM%' OR side LIKE 'CD%' ORDER BY ts DESC LIMIT 200"
        ).fetchall()
        thr = {}
        try:
            for r in conn.execute(
                "SELECT underlying, percentile_15, sample_size FROM comeback_threshold"
            ):
                thr[r["underlying"]] = (r["percentile_15"], r["sample_size"])
        except sqlite3.OperationalError:
            pass
        out = []
        for b in buys:
            # 按 condition_id + marker 精确匹配本路的 SETTLE(condition_id 每窗口唯一;
            # 同一 asset/token 可能被该 marker 多窗口买入,用 asset join 会匹配到别的窗口)。
            # BUY fill 的 side 是 `{marker}_T{tier}`(CMA_T2),settle signal 的 side 是裸 marker。
            marker = (b["tier"] or "").split("_T")[0]
            settle = conn.execute(
                "SELECT decision, reason, ts FROM signals "
                "WHERE condition_id = ? AND side = ? AND decision IN ('WON','LOST','REFUND') "
                "ORDER BY ts DESC LIMIT 1",
                [b["condition_id"], marker],
            ).fetchone()
            status = "OPEN"
            pnl = None
            settle_ts = None
            won_side = None
            if settle:
                status = settle["decision"]
                settle_ts = settle["ts"]
                pnl = _settle_pnl(status, settle["reason"], b["size"], b["price"])
                won_side = b["direction"] if status == "WON" else (
                    "down" if b["direction"] == "up" else "up"
                )
            cost = (b["price"] or 0.0) * (b["size"] or 0.0)
            ret = (pnl / cost) if (pnl is not None and cost > 0) else None
            tp = thr.get(b["underlying"], (None, None))
            # marker = side 去掉 _T{tier} 后缀(如 CMA_T2 -> CMA);旧数据 CMB 归 CMB(已删策略,仅历史)。
            strategy = (b["tier"] or "").split("_T")[0]
            out.append({
                "signal_ts": b["ts"],
                "strategy": strategy,
                "underlying": b["underlying"],
                "tier": b["tier"],
                "entry_price": b["price"],
                "threshold": tp[0],
                "sample_size": tp[1],
                "stake_usdc": cost,
                "size": b["size"],
                "direction": b["direction"],
                "winner_side": won_side,
                "window_end_ts": b["window_end_ts"],
                "settle_ts": settle_ts,
                "pnl": pnl,
                "return_pct": ret,
                "status": status,
            })
    return {"trades": out}


@app.get("/api/comeback/stats")
def comeback_stats():
    """Comeback 顶部 KPI:6 路策略矩阵分项(CMA/CMAS/CMCB/CMCE/CMCBS/CMCES)。

    marker 去掉 CM 前缀即为 sim_pnl.strategy 列值。各自累计盈亏/胜率/笔数/最佳最差
    + 权益曲线(按 marker 分)。旧 A/B 历史数据(CMA/CMB)也按前缀归入对应 marker。
    """
    # 7 路定义:6 路 comeback 矩阵 + 策略 D(反方向深跌抄底,marker CMD)。
    LANES = [("CMCB", "CMCB"), ("CMCE", "CMCE"), ("CMCBS", "CMCBS"),
             ("CMCES", "CMCES"), ("CMSO", "CMSO"), ("CMXR", "CMXR"),
             ("CMDB", "CMDB"), ("CMDE", "CMDE"), ("CMDBS", "CMDBS"),
             ("CMDES", "CMDES"), ("CMDSO", "CMDSO"), ("CMDXR", "CMDXR"),
             ("DSDB", "DSDB"), ("DSDE", "DSDE"), ("DSDBS", "DSDBS"),
             ("DSDES", "DSDES"), ("DSDSO", "DSDSO"), ("DSDXR", "DSDXR"),
             ("CDB", "CDB"), ("CDE", "CDE"), ("CDSO", "CDSO"), ("CDXR", "CDXR")]
    with db.connect() as conn:
        conn.row_factory = sqlite3.Row
        avg_thr = None
        try:
            row = conn.execute(
                "SELECT AVG(percentile_15) AS a, AVG(sample_size) AS n FROM comeback_threshold"
            ).fetchone()
            if row and row["a"] is not None:
                avg_thr = (row["a"], int(row["n"]))
        except sqlite3.OperationalError:
            pass

        def lane_stats(marker: str, prefix: str):
            # 旧数据兼容:CMA_T*/CMB_T* -> 归 CMA/CMB;新数据 marker_T{tier}。
            # marker 归属在 Python 侧精确判定:CMA/CMAS/CMCB/... 用 split('_T')[0];
            # CMD 是裸 marker(无 _T 后缀)直接相等。CM% 粗筛覆盖 comeback,CMD 单独 OR。
            fills = [f for f in conn.execute(
                "SELECT condition_id, asset, price, size, underlying, side FROM sim_fills "
                "WHERE side LIKE 'CM%' OR side LIKE 'DSD%' OR side LIKE 'CD%'"
            ).fetchall() if (f["side"] or "") == marker or (f["side"] or "").split("_T")[0] == marker]
            settled_pnl = 0.0
            wins = losses = open_n = 0
            best = worst = 0.0
            settled = []
            for f in fills:
                # settle signal 的 side 是裸 marker(CMA);BUY fill 的 side 是 CMA_T2。
                # 精确匹配 marker,不用 LIKE 前缀(CMA⊂CMAS 会串味)。
                fm = (f["side"] or "").split("_T")[0]
                s = conn.execute(
                    "SELECT decision, reason, ts FROM signals "
                    "WHERE condition_id = ? AND side = ? AND decision IN ('WON','LOST','REFUND') "
                    "ORDER BY ts LIMIT 1",
                    [f["condition_id"], fm],
                ).fetchone()
                if not s:
                    open_n += 1
                    continue
                pnl = _settle_pnl(s["decision"], s["reason"], f["size"], f["price"]) or 0.0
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
            "lanes": {marker: lane_stats(marker, prefix) for marker, prefix in LANES},
            "avg_threshold": avg_thr[0] if avg_thr else None,
            "avg_sample_size": avg_thr[1] if avg_thr else None,
        }


@app.get("/api/comeback/gates")
def comeback_gates():
    """Comeback 决策门控统计(双策略 A/B 分项)。

    decision 前缀:CMA_ = 策略A(纯),CMB_ = 策略B(+TWAP);CM_ = 共享(未跌破阈值)。
      CM_SKIP            — decide_buy Skip(两策略共享,未跌破阈值/已触发)
      CMA_BUY/CMB_BUY    — 各策略成交
      CMB_SKIP_TWAP      — 策略B TWAP 反转未确认
      CMB_SKIP_TWAP_UNAVAIL — 策略B TWAP 服务不可达
    返回 A/B 各自成交数 + 门控计数 + 最近 TWAP 拦截明细。
    """
    MARKERS = ["CMCB", "CMCE", "CMCBS", "CMCES", "CMSO", "CMXR", "CMDB", "CMDE", "CMDBS", "CMDES", "CMDSO", "CMDXR", "DSDB", "DSDE", "DSDBS", "DSDES", "DSDSO", "DSDXR", "CDB", "CDE", "CDSO", "CDXR"]
    try:
        with db.connect() as conn:
            conn.row_factory = sqlite3.Row
            counts = {}
            for r in conn.execute(
                "SELECT decision, COUNT(*) AS n FROM signals "
                "WHERE decision LIKE 'CM%' GROUP BY decision"
            ):
                counts[r["decision"]] = r["n"]
            buys = {m: conn.execute(
                "SELECT COUNT(*) FROM sim_fills WHERE side LIKE ?", [m + "_T%"]
            ).fetchone()[0] for m in MARKERS}
            recent_gates = conn.execute(
                "SELECT ts, underlying, side, book_price, chainlink_price AS cum_bid, "
                "reference_price AS cum_ask, decision, reason "
                "FROM signals WHERE decision LIKE 'CM%SKIP%' "
                "ORDER BY ts DESC LIMIT 20"
            ).fetchall()
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc).lower():
            return {"counts": {}, "buys": {m: 0 for m in MARKERS}, "recent": []}
        raise
    return {
        "counts": counts,
        "buys": buys,
        "recent": [dict(r) for r in recent_gates],
    }


@app.get("/")
def index():
    return FileResponse(HERE / "static" / "index.html")


@app.get("/fourh")
def fourh_page():
    return FileResponse(HERE / "static" / "fourh.html")


@app.get("/api/fourh/stats")
def fourh_stats():
    """4h 双策略对比:趋势(T4*) vs 跟单(F4*)各自的胜率/盈亏/笔数/当前持仓。

    side 列即 marker(T4B/T4E/T4S/T4X / F4B/F4E/F4S/F4X)。复用 _settle_pnl 计算 pnl。
    """
    STRATS = [("趋势", "T4"), ("跟单", "F4")]
    out = {}
    with db.connect() as conn:
        conn.row_factory = sqlite3.Row
        for label, prefix in STRATS:
            # 从 sim_pnl 聚合(每笔已结算 realized,含正确方向)。sim_fills 逐笔 + signals 关联
            # 会因同 condition 多 fill 关联同一 settle 而重复/错乱,故直接用 sim_pnl。
            pnl_rows = [(r["ts"], r["realized"]) for r in conn.execute(
                "SELECT ts, realized FROM sim_pnl WHERE strategy LIKE ?", [prefix + "%"]
            ).fetchall()]
            wins = sum(1 for _, p in pnl_rows if p >= 0)
            losses = sum(1 for _, p in pnl_rows if p < 0)
            settled_pnl = sum(p for _, p in pnl_rows)
            # 权益曲线:累积 realized(与 comeback 口径一致,T4/F4 同图可比)
            cum, curve = 0.0, []
            for ts, p in sorted(pnl_rows):
                cum += p
                curve.append({"ts": ts, "cumulative": round(cum, 4)})
            # open 数:fills 中还没有对应 sim_pnl 结算的
            open_n = conn.execute(
                "SELECT COUNT(DISTINCT condition_id) FROM sim_fills WHERE side LIKE ? AND "
                "condition_id NOT IN (SELECT DISTINCT strategy FROM sim_pnl WHERE strategy LIKE ?)",
                [prefix + "%", prefix + "%"]
            ).fetchone()[0]
            total = wins + losses
            out[label] = {
                "pnl": round(settled_pnl, 2),
                "win_rate": round(wins / total, 4) if total else 0.0,
                "settled": total,
                "open": open_n,
                "wins": wins,
                "losses": losses,
                "best": round(max(p for _, p in pnl_rows), 2) if pnl_rows else 0.0,
                "worst": round(min(p for _, p in pnl_rows), 2) if pnl_rows else 0.0,
                "equity_curve": curve,
            }
    return {"strategies": out}


@app.get("/api/fourh/trades")
def fourh_trades():
    """4h 交易台账:最近 100 笔 T4*/F4* 成交,含盈亏与收益率。"""
    with db.connect() as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT ts, underlying, side, size, price, outcome, window_end_ts, condition_id, asset "
            "FROM sim_fills WHERE side LIKE 'T4%' OR side LIKE 'F4%' ORDER BY ts DESC LIMIT 100"
        ).fetchall()
    out = []
    with db.connect() as conn:
        conn.row_factory = sqlite3.Row
        for b in rows:
            marker = (b["side"] or "").split("_T")[0]
            # 按 condition_id + asset 精确关联:同一 condition 的 up/down 是两个 asset,
            # 各自对应一条 signals(该 asset 的 WON 或 LOST)。按 marker 关联会取错方向。
            settle = conn.execute(
                "SELECT decision, reason, ts FROM signals "
                "WHERE condition_id = ? AND asset = ? AND decision IN ('WON','LOST','REFUND') "
                "ORDER BY ts DESC LIMIT 1",
                [b["condition_id"], b["asset"]],
            ).fetchone()
            status = "OPEN"
            pnl = None
            if settle:
                status = settle["decision"]
                pnl = _settle_pnl(status, settle["reason"], b["size"], b["price"])
            cost = (b["price"] or 0.0) * (b["size"] or 0.0)
            ret = (pnl / cost) if (pnl is not None and cost > 0) else None
            out.append({
                "ts": b["ts"], "underlying": b["underlying"], "strategy": marker,
                "size": b["size"], "entry_price": b["price"], "direction": b["outcome"],
                "stake_usdc": round(cost, 2), "status": status,
                "pnl": round(pnl, 2) if pnl is not None else None,
                "return_pct": round(ret, 4) if ret is not None else None,
                "window_end_ts": b["window_end_ts"],
            })
    return {"trades": out}


@app.get("/api/hongmeng/stats")
def hongmeng_stats():
    """红盟 3 策略独立统计,按 (策略 × 品种) 拆开(RLD/RLT/RLM × btc/eth/sol/xrp)。

    每个策略返回 {"all": 合并统计, "btc": 分品种, "eth": ..., "sol": ..., "xrp": ...}。
    数据源 = Rust 引擎的 hongmeng_trades / hongmeng_periods / hongmeng_threshold 独立表。
    表由 Rust 创建,冷启动/未跑时 catch OperationalError 返回空。
    """
    STRATS = [("动态阈值", "RLD"), ("趋势追踪", "RLT"), ("动量均线", "RLM")]
    UNDERLYINGS = ["btc", "eth", "sol", "xrp"]

    def _strat_stats(conn, marker, underlying=None):
        where = "marker = ?"
        args = [marker]
        if underlying is not None:
            where += " AND underlying = ?"
            args.append(underlying)
        rows = conn.execute(
            "SELECT status, pnl FROM hongmeng_trades WHERE " + where, args
        ).fetchall()
        pnls = [r["pnl"] for r in rows if r["status"] in ("WON", "LOST") and r["pnl"] is not None]
        wins = sum(1 for p in pnls if p >= 0)
        losses = sum(1 for p in pnls if p < 0)
        open_n = sum(1 for r in rows if r["status"] == "OPEN")
        total = wins + losses
        cum = 0.0
        curve = []
        for r in conn.execute(
            "SELECT ts, pnl FROM hongmeng_trades WHERE " + where + " AND status IN ('WON','LOST') "
            "AND pnl IS NOT NULL ORDER BY ts", args
        ).fetchall():
            cum += r["pnl"]
            curve.append({"ts": r["ts"], "cumulative": round(cum, 2)})
        return {
            "pnl": round(sum(pnls), 2),
            "win_rate": round(wins / total, 4) if total else 0.0,
            "settled": total,
            "open": open_n,
            "wins": wins,
            "losses": losses,
            "best": round(max(pnls), 2) if pnls else 0.0,
            "worst": round(min(pnls), 2) if pnls else 0.0,
            "equity_curve": curve,
        }

    out = {}
    meta = {"periods": 0, "thresholds": {}}
    try:
        with db.connect() as conn:
            conn.row_factory = sqlite3.Row
            for label, marker in STRATS:
                per = {"all": _strat_stats(conn, marker)}
                for u in UNDERLYINGS:
                    per[u] = _strat_stats(conn, marker, u)
                out[label] = per
            meta["periods"] = conn.execute("SELECT COUNT(*) c FROM hongmeng_periods").fetchone()["c"]
            for r in conn.execute("SELECT underlying, p15, sample_size FROM hongmeng_threshold"):
                meta["thresholds"][r["underlying"]] = {"p15": round(r["p15"], 4), "n": r["sample_size"]}
    except sqlite3.OperationalError:
        empty = {"pnl": 0, "win_rate": 0.0, "settled": 0, "open": 0, "wins": 0, "losses": 0,
                 "best": 0.0, "worst": 0.0, "equity_curve": []}
        for label, _ in STRATS:
            out[label] = {"all": dict(empty)}
            for u in UNDERLYINGS:
                out[label][u] = dict(empty)
    return {"strategies": out, "meta": meta}


@app.get("/api/hongmeng/trades")
def hongmeng_trades():
    """红盟交易台账:最近 100 笔(pnl/status 直接来自 hongmeng_trades,独立记账)。"""
    try:
        with db.connect() as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT ts, underlying, marker, direction, entry_price, bet_amount, shares, status, pnl, window_end_ts "
                "FROM hongmeng_trades ORDER BY ts DESC LIMIT 100"
            ).fetchall()
    except sqlite3.OperationalError:
        rows = []
    out = []
    for b in rows:
        cost = b["bet_amount"]
        ret = (b["pnl"] / cost) if (b["pnl"] is not None and cost > 0) else None
        out.append({
            "ts": b["ts"], "underlying": b["underlying"], "strategy": b["marker"],
            "direction": b["direction"], "entry_price": b["entry_price"],
            "bet": b["bet_amount"], "shares": round(b["shares"], 2), "status": b["status"],
            "pnl": round(b["pnl"], 2) if b["pnl"] is not None else None,
            "return_pct": round(ret, 4) if ret is not None else None,
            "window_end_ts": b["window_end_ts"],
        })
    return {"trades": out}


@app.get("/hongmeng")
def hongmeng_page():
    return FileResponse(HERE / "static" / "hongmeng.html")


@app.get("/comeback")
def comeback_page():
    return FileResponse(HERE / "static" / "comeback.html")


app.mount("/static", StaticFiles(directory=HERE / "static"), name="static")

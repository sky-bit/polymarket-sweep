import json, time, pathlib
from . import db
from .polymarket_api import get_activity

TARGET = "0x13f0bcec1e2e60ec9acc3bee4d2da2fe9694a50f"
STATE_FILE = pathlib.Path(__file__).resolve().parent / "state.json"


def last_ts() -> int:
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            return int(json.load(f).get("last_ts", 0))
    except Exception:
        return 0


def set_last_ts(ts: int) -> None:
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump({"last_ts": ts}, f)


def poll_once(max_rows=2000) -> int:
    db.init_db()
    start = last_ts()
    end = int(time.time())
    if start >= end:
        return 0
    inserted = 0
    newest = start
    offset = 0
    while True:
        rows = get_activity(TARGET, start, end, limit=500, offset=offset)
        if not rows:
            break
        newest = max(newest, max(r["timestamp"] for r in rows))
        conn = db.connect()
        for r in rows:
            if not r.get("type"):
                continue
            cur = conn.execute(
                "INSERT OR IGNORE INTO activity VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (r.get("transactionHash"), r.get("conditionId"), r.get("timestamp"),
                 r.get("type"), r.get("side"), r.get("size"), r.get("usdcSize"),
                 r.get("price"), r.get("asset"), r.get("outcomeIndex"),
                 r.get("outcome"), r.get("title"), r.get("slug")))
            inserted += cur.rowcount
        conn.commit(); conn.close()
        if len(rows) < 500:
            break
        offset += 500
        time.sleep(0.3)
    if newest > start:
        set_last_ts(newest)
    return inserted


def run_loop(interval_s=300):
    while True:
        try:
            n = poll_once()
            print(f"[monitor] inserted {n} rows")
        except Exception as e:
            print(f"[monitor] error: {e}")
        time.sleep(interval_s)

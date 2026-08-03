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
    cursor = start
    while True:
        rows = get_activity(TARGET, cursor, end, limit=500)
        if not rows:
            break
        page_max = max(r["timestamp"] for r in rows)
        newest = max(newest, page_max)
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
        # Inclusive cursor: rows sharing the page's max timestamp are re-fetched on the
        # next page and deduped by the PK (INSERT OR IGNORE), so no rows can be skipped
        # even if new rows land between page fetches. No-progress guard: if the cursor
        # cannot advance (e.g. 500 rows ALL sharing the same max timestamp with nothing
        # newer), stop instead of looping forever.
        if page_max <= cursor:
            break
        cursor = page_max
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

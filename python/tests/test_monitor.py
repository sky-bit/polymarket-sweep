import sys, pathlib, json
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from data import db, monitor

def test_poll_once_appends_new_rows(tmp_path, monkeypatch):
    # Isolate DB from the shared real sweep.db (which holds ~101k imported rows),
    # otherwise the brief's `assert cnt == 3` absolute count can never hold and the
    # synthetic tx0..tx2 rows would pollute production data.
    monkeypatch.setattr(db, "DB_PATH", str(tmp_path / "sweep.db"))
    db.init_db()
    monkeypatch.setattr(monitor, "STATE_FILE", str(tmp_path / "state.json"))
    fake_rows = [{"transactionHash": f"tx{i}", "conditionId": f"c{i}",
                  "timestamp": 1785000000 + i, "type": "TRADE", "side": "BUY",
                  "size": 10.0, "usdcSize": 9.9, "price": 0.99, "asset": "a",
                  "outcomeIndex": 0, "outcome": "Up", "title": "t", "slug": "s"}
                 for i in range(3)]
    monkeypatch.setattr(monitor, "get_activity", lambda *a, **k: fake_rows)
    n = monitor.poll_once()
    assert n == 3
    conn = db.connect()
    cnt = conn.execute("SELECT COUNT(*) FROM activity").fetchone()[0]
    assert cnt == 3
    # 第二次调用应返回 0(无新增)
    monkeypatch.setattr(monitor, "get_activity", lambda *a, **k: [])
    assert monitor.poll_once() == 0


def _row(i, ts, tx_prefix="tx", side="BUY", outcome="Up"):
    return {"transactionHash": f"{tx_prefix}{i}", "conditionId": f"{tx_prefix}-c{i}",
            "timestamp": ts, "type": "TRADE", "side": side,
            "size": 10.0, "usdcSize": 9.9, "price": 0.99, "asset": "a",
            "outcomeIndex": 0, "outcome": outcome, "title": "t", "slug": "s"}


def test_poll_once_boundary_shared_max_timestamp_no_skip(tmp_path, monkeypatch):
    # Timestamp-cursor pagination, boundary case: more than one page of rows, where the
    # boundary timestamp is SHARED across pages. The inclusive cursor must re-fetch the
    # boundary rows (deduped by PK) and never skip them. The fake API mirrors the real
    # one: ascending by timestamp, limited to `limit`, filtered to [start, end].
    monkeypatch.setattr(db, "DB_PATH", str(tmp_path / "sweep.db"))
    db.init_db()
    monkeypatch.setattr(monitor, "STATE_FILE", str(tmp_path / "state.json"))
    monkeypatch.setattr(monitor.time, "time", lambda: 2_000_000_000)

    base = 1785000000
    rows = [_row(i, base + i) for i in range(499)]          # 499 distinct timestamps
    burst = [_row(i, base + 499, "txb", "SELL", "Down") for i in range(5)]
    all_rows = rows + burst  # 504 unique rows

    def fake_get_activity(user, start, end, limit=500, offset=0):
        page = [r for r in all_rows if start <= r["timestamp"] <= end]
        page.sort(key=lambda r: r["timestamp"])
        return page[:limit]

    monkeypatch.setattr(monitor, "get_activity", fake_get_activity)
    n = monitor.poll_once()
    # Page 1 = 500 rows (499 distinct + 1 burst row at the max ts); the remaining 4
    # burst rows are only reachable via the inclusive re-fetch on page 2. No skips.
    assert n == 504
    conn = db.connect()
    cnt = conn.execute("SELECT COUNT(*) FROM activity").fetchone()[0]
    assert cnt == 504


def test_poll_once_no_progress_terminates(tmp_path, monkeypatch):
    # Termination edge case: a page of exactly 500 rows ALL sharing the same max
    # timestamp with nothing newer. Advancing the cursor inclusively would re-return the
    # same page forever; the no-progress guard (page_max <= cursor) must break instead.
    monkeypatch.setattr(db, "DB_PATH", str(tmp_path / "sweep.db"))
    db.init_db()
    monkeypatch.setattr(monitor, "STATE_FILE", str(tmp_path / "state.json"))
    monkeypatch.setattr(monitor.time, "time", lambda: 2_000_000_000)

    rows = [_row(i, 1785000000) for i in range(500)]

    calls = []

    def fake_get_activity(user, start, end, limit=500, offset=0):
        calls.append(start)
        return [r for r in rows if start <= r["timestamp"] <= end][:limit]

    monkeypatch.setattr(monitor, "get_activity", fake_get_activity)
    n = monitor.poll_once()
    assert n == 500
    assert len(calls) == 2  # re-fetched the boundary page once, then stopped
    conn = db.connect()
    cnt = conn.execute("SELECT COUNT(*) FROM activity").fetchone()[0]
    assert cnt == 500

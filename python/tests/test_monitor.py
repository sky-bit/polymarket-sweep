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

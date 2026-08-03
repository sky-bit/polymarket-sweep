import sys, pathlib, json
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from data import db, import_history

def test_import_activity(tmp_path, monkeypatch):
    db.init_db()
    f = tmp_path / "day.json"
    f.write_text(json.dumps([
        {"proxyWallet": "0x13f0bcec1e2e60ec9acc3bee4d2da2fe9694a50f", "timestamp": 1785000000,
         "conditionId": "c1", "type": "TRADE", "side": "BUY", "size": 100.0,
         "usdcSize": 99.0, "price": 0.99, "asset": "a1", "outcomeIndex": 0,
         "outcome": "Up", "title": "t", "slug": "s", "transactionHash": "imp-tx1"},
    ]), encoding="utf-8")
    monkeypatch.setattr(import_history, "glob", lambda p: [str(f)])
    n = import_history.import_activity_files("x/*.json")
    conn = db.connect()
    cnt = conn.execute("SELECT COUNT(*) FROM activity WHERE txhash='imp-tx1'").fetchone()[0]
    assert n == 1 and cnt == 1
    # 幂等
    n2 = import_history.import_activity_files("x/*.json")
    cnt2 = conn.execute("SELECT COUNT(*) FROM activity WHERE txhash='imp-tx1'").fetchone()[0]
    assert n2 == 0 and cnt2 == 1
    # cleanup: don't leave the synthetic row in the shared real DB
    conn.execute("DELETE FROM activity WHERE txhash='imp-tx1'")
    conn.commit()
    conn.close()

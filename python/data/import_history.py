import glob as _glob
from . import db

# NOTE: default pattern is `act_full/*.json` (project root) — that is where the
# pull script (pull_full_history.py) wrote the raw history. The plan brief
# originally said `data/act_full/*.json`, but no such directory exists.
#
# `glob` is a module-level callable wrapper (not the module itself) so the test
# can monkeypatch it; the brief's verbatim `glob.glob(...)` call was
# incompatible with its own test's `monkeypatch.setattr(import_history, "glob",
# lambda p: ...)`.
def glob(pattern):
    return _glob.glob(pattern)

_COLUMNS = ["txhash", "condition_id", "ts", "type", "side", "size",
            "usdc_size", "price", "asset", "outcome_index", "outcome", "title", "slug"]

def _to_row(r):
    return (r.get("transactionHash"), r.get("conditionId"), r.get("timestamp"),
            r.get("type"), r.get("side"), r.get("size"), r.get("usdcSize"),
            r.get("price"), r.get("asset"), r.get("outcomeIndex"),
            r.get("outcome"), r.get("title"), r.get("slug"))

def import_activity_files(pattern="act_full/*.json") -> int:
    db.init_db()
    inserted = 0
    conn = db.connect()
    for path in glob(pattern):
        rows = json_load(path)
        for r in rows:
            if not r.get("type"):
                continue
            cur = conn.execute(
                "INSERT OR IGNORE INTO activity VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                _to_row(r))
            inserted += cur.rowcount
        conn.commit()
    conn.close()
    return inserted

def json_load(path):
    import json
    with open(path, encoding="utf-8") as f:
        return json.load(f)

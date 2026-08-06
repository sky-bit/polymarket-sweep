import sys, pathlib, sqlite3
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from fastapi.testclient import TestClient
from dashboard.app import app
from data import polymarket_api, db
from data.product import parse_updown_slug


def test_parse_updown_slug():
    """'btc-updown-5m-1785832200' -> ('btc', 5); malformed/non-updown -> None."""
    assert parse_updown_slug("btc-updown-5m-1785832200") == ("btc", 5)
    assert parse_updown_slug("eth-updown-5m-1785777300") == ("eth", 5)
    assert parse_updown_slug("xrp-updown-5m-1785832200") == ("xrp", 5)
    assert parse_updown_slug(None) is None
    assert parse_updown_slug("") is None
    assert parse_updown_slug("btc-updown-5m") is None        # missing ts
    assert parse_updown_slug("btc-5m-1785832200") is None    # not updown
    assert parse_updown_slug("btc-updown-5m-abc") is None    # ts not numeric
    assert parse_updown_slug("btc-updown-10m-1785832200") == ("btc", 10)

def test_user_overview():
    client = TestClient(app)
    r = client.get("/api/user/overview")
    assert r.status_code == 200
    assert "net_pnl" in r.json()

def test_backtest_results():
    client = TestClient(app)
    r = client.get("/api/backtest/results")
    assert r.status_code == 200

def test_overview_aggregate_fields():
    """Overview must expose every field the frontend consumes."""
    client = TestClient(app)
    data = client.get("/api/user/overview").json()
    for key in ("net_pnl", "win_rate", "n_markets", "max_drawdown", "avg_win", "avg_loss"):
        assert key in data, key

def test_paper_pnl():
    """sim_pnl may be empty; endpoint must still return a JSON list."""
    client = TestClient(app)
    r = client.get("/api/live/pnl")
    assert r.status_code == 200
    assert isinstance(r.json(), list)

def test_overview_full_notional_fields():
    """Overview must expose full-notional spend/redeem sums across all rows."""
    data = TestClient(app).get("/api/user/overview").json()
    assert data["total_spent"] > 0 and data["total_redeemed"] > 0

FAKE_POSITIONS = [
    {
        "title": "BTC above 100k", "outcome": "Yes", "size": "5.0",
        "avgPrice": "0.90", "currentValue": "4.50", "cashPnl": "-0.50",
        "percentPnl": "-0.10", "curPrice": "0.90", "redeemable": False,
        "endDate": "2026-09-01", "conditionId": "c1",
    },
    {
        "title": "ETH below 3k", "outcome": "No", "size": "2.0",
        "avgPrice": "0.95", "currentValue": "1.80", "cashPnl": "-0.10",
        "percentPnl": "-0.05", "curPrice": "0.90", "redeemable": False,
        "endDate": "2026-08-30", "conditionId": "c2",
    },
]

def test_user_positions_shape(monkeypatch):
    """Positions endpoint maps data-api fields to the compact dashboard shape."""
    monkeypatch.setattr(polymarket_api, "get_positions",
                        lambda user, limit=50: FAKE_POSITIONS)
    r = TestClient(app).get("/api/user/positions")
    assert r.status_code == 200
    data = r.json()
    assert data["count"] == 2
    assert isinstance(data["fetched_at"], int)
    keys = ("title", "outcome", "size", "avg_price", "current_value", "cash_pnl",
            "percent_pnl", "cur_price", "redeemable", "end_date", "condition_id")
    for pos in data["positions"]:
        for key in keys:
            assert key in pos, key
    assert data["positions"][0]["condition_id"] == "c1"
    assert data["positions"][0]["avg_price"] == "0.90"

def test_user_positions_error_path(monkeypatch):
    """On fetch failure the endpoint must not crash: empty list + error field."""
    def boom(user, limit=50):
        raise RuntimeError("data-api down")
    monkeypatch.setattr(polymarket_api, "get_positions", boom)
    r = TestClient(app).get("/api/user/positions")
    assert r.status_code == 200
    data = r.json()
    assert data["positions"] == []
    assert data["error"] == "data-api down"

FAKE_ACTIVITY = [
    {
        "timestamp": 1785832533, "type": "REDEEM", "side": "",
        "size": "1500", "price": "0", "usdcSize": "1500",
        "outcome": "Down", "title": "BTC Aug 4 4:30AM", "slug": "btc-updown-5m-1785832200",
    },
    {
        "timestamp": 1785832469, "type": "TRADE", "side": "BUY",
        "size": "1500", "price": "0.99", "usdcSize": "1486.0395",
        "outcome": "Down", "title": "BTC Aug 4 4:30AM", "slug": "btc-updown-5m-1785832200",
    },
]

def test_user_activity_shape(monkeypatch):
    """Activity endpoint maps data-api rows to the compact dashboard shape, newest-first."""
    calls = {}
    def fake(user, limit=20):
        calls["user"] = user; calls["limit"] = limit
        return FAKE_ACTIVITY
    monkeypatch.setattr(polymarket_api, "get_activity_live", fake)
    r = TestClient(app).get("/api/user/activity")
    assert r.status_code == 200
    data = r.json()
    assert calls["limit"] == 20
    assert data["count"] == 2
    assert isinstance(data["fetched_at"], int)
    keys = ("ts", "type", "side", "size", "price", "usdc_size", "outcome", "title", "slug")
    for row in data["activity"]:
        for key in keys:
            assert key in row, key
    assert data["activity"][0]["type"] == "REDEEM"
    assert data["activity"][1]["side"] == "BUY"
    assert data["activity"][1]["price"] == "0.99"
    assert data["activity"][1]["usdc_size"] == "1486.0395"

def test_user_activity_error_path(monkeypatch):
    """On fetch failure the endpoint must not crash: empty activity + error field."""
    def boom(user, limit=20):
        raise RuntimeError("data-api down")
    monkeypatch.setattr(polymarket_api, "get_activity_live", boom)
    r = TestClient(app).get("/api/user/activity")
    assert r.status_code == 200
    data = r.json()
    assert data["activity"] == []
    assert data["error"] == "data-api down"


def _mem_conn():
    """In-memory sqlite with the real schema (isolates DB reads from live sweep.db)."""
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.executescript(db.SCHEMA)
    return conn


def _seed_ledger(conn):
    """c1 = BTC buy->WON (size 250 @ 0.99 -> pnl 2.50); c2 = DOGE LOST (size 500 @ 0.95)."""
    conn.execute(
        "INSERT INTO signals (ts, condition_id, asset, side, book_price, decision, reason, underlying, minutes) "
        "VALUES (?,?,?,?,?,?,?,?,?)",
        (1785838000, "c1", "a1", "up", 0.99, "BUY", "dual-confirm", "BTC", 5),
    )
    conn.execute(
        "INSERT INTO sim_fills (ts, condition_id, asset, side, size, price, outcome, window_end_ts, underlying, minutes) "
        "VALUES (?,?,?,?,?,?,?,?,?,?)",
        (1785838000, "c1", "a1", "BUY", 250.0, 0.99, "up", 1785837900, "BTC", 5),
    )
    conn.execute(
        "INSERT INTO signals (ts, condition_id, asset, side, book_price, decision, reason, underlying, minutes) "
        "VALUES (?,?,?,?,?,?,?,?,?)",
        (1785838100, "c1", "a1", "SETTLE", 0.99, "WON", "pnl=2.50", "BTC", 5),
    )
    conn.execute(
        "INSERT INTO signals (ts, condition_id, asset, side, book_price, decision, reason, underlying, minutes) "
        "VALUES (?,?,?,?,?,?,?,?,?)",
        (1785838200, "c2", "a2", "SETTLE", 0.95, "LOST", "pnl=-25.00", "DOGE", 5),
    )
    conn.execute(
        "INSERT INTO sim_fills (ts, condition_id, asset, side, size, price, outcome, window_end_ts, underlying, minutes) "
        "VALUES (?,?,?,?,?,?,?,?,?,?)",
        (1785838050, "c2", "a2", "BUY", 500.0, 0.95, "down", 1785838000, "DOGE", 5),
    )
    conn.commit()


def test_paper_ledger_shape(monkeypatch):
    """Ledger = BUY + settle rows, newest first, product from underlying+minutes,
    settle pnl parsed from reason, size/price/outcome joined from sim_fills."""
    conn = _mem_conn()
    _seed_ledger(conn)
    monkeypatch.setattr(db, "connect", lambda: conn)
    r = TestClient(app).get("/api/live/ledger")
    assert r.status_code == 200
    data = r.json()
    assert len(data) == 3

    loss = data[0]
    assert loss["ts"] == 1785838200
    assert loss["product"] == "DOGE·5m"
    assert loss["action"] == "SETTLE"
    assert loss["status"] == "LOST"
    assert loss["pnl"] == -25.0
    assert loss["size"] == 500.0
    assert loss["price"] == 0.95
    assert loss["side"] == "down"

    won = data[1]
    assert won["product"] == "BTC·5m"
    assert won["action"] == "SETTLE"
    assert won["status"] == "WON"
    assert won["pnl"] == 2.5
    assert won["size"] == 250.0
    assert won["price"] == 0.99
    assert won["side"] == "up"

    buy = data[2]
    assert buy["product"] == "BTC·5m"
    assert buy["action"] == "BUY"
    assert buy["status"] is None
    assert buy["pnl"] is None
    assert buy["outcome"] == "up"
    assert buy["size"] == 250.0


def test_paper_ledger_missing_underlying_fallback(monkeypatch):
    """Pre-migration rows (NULL underlying) fall back to product '—' and still expose pnl."""
    conn = _mem_conn()
    conn.execute(
        "INSERT INTO signals (ts, condition_id, asset, side, book_price, decision, reason, underlying, minutes) "
        "VALUES (?,?,?,?,?,?,?,?,?)",
        (1785839000, "c9", "a9", "SETTLE", 0.99, "WON", "pnl=1.00", None, None),
    )
    conn.commit()
    monkeypatch.setattr(db, "connect", lambda: conn)
    rows = TestClient(app).get("/api/live/ledger").json()
    assert rows[0]["product"] == "—"
    assert rows[0]["pnl"] == 1.0
    assert rows[0]["price"] == 0.99  # falls back to book_price when no fill row


def test_paper_ledger_empty(monkeypatch):
    monkeypatch.setattr(db, "connect", lambda: _mem_conn())
    r = TestClient(app).get("/api/live/ledger")
    assert r.status_code == 200
    assert r.json() == []


def test_paper_missed(monkeypatch):
    """missed_windows rows come back newest-first with the full window shape."""
    conn = _mem_conn()
    conn.execute(
        "INSERT INTO missed_windows (window_start_ts, underlying, minutes, reason, ts) VALUES (?,?,?,?,?)",
        (1785839400, "ETH", 5, "no-quote", 1785839403),
    )
    conn.execute(
        "INSERT INTO missed_windows (window_start_ts, underlying, minutes, reason, ts) VALUES (?,?,?,?,?)",
        (1785839100, "DOGE", 5, "book-empty", 1785839103),
    )
    conn.commit()
    monkeypatch.setattr(db, "connect", lambda: conn)
    r = TestClient(app).get("/api/live/missed")
    assert r.status_code == 200
    data = r.json()
    assert len(data) == 2
    assert data[0]["underlying"] == "ETH"  # newest ts first
    assert data[0]["minutes"] == 5
    assert data[0]["window_start_ts"] == 1785839400
    assert data[1]["reason"] == "book-empty"


def test_paper_missed_empty(monkeypatch):
    monkeypatch.setattr(db, "connect", lambda: _mem_conn())
    r = TestClient(app).get("/api/live/missed")
    assert r.status_code == 200
    assert r.json() == []


# ---------------- comeback endpoints ----------------

def _mem_conn_no_comeback():
    """In-memory sqlite with the base SCHEMA but WITHOUT comeback tables.

    Simulates a fresh DB where the bot has never run (Store::open never created
    comeback_dist/comeback_threshold). Used to verify the fail-safe path.
    """
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.executescript(db.SCHEMA)
    return conn


def _mem_conn_with_comeback():
    """In-memory sqlite with base SCHEMA + comeback tables populated."""
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.executescript(db.SCHEMA)
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS comeback_threshold (
          underlying TEXT PRIMARY KEY,
          percentile_15 REAL,
          sample_size INTEGER,
          updated_ts INTEGER
        );
        CREATE TABLE IF NOT EXISTS comeback_dist (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          window_end_ts INTEGER,
          underlying TEXT,
          winner_side TEXT,
          winner_lowest_ask REAL,
          yes_final REAL
        );
        """
    )
    conn.execute(
        "INSERT INTO comeback_threshold (underlying, percentile_15, sample_size, updated_ts) "
        "VALUES (?,?,?,?)",
        ("BTC", 0.0350, 120, 1785839400),
    )
    conn.execute(
        "INSERT INTO comeback_threshold (underlying, percentile_15, sample_size, updated_ts) "
        "VALUES (?,?,?,?)",
        ("ETH", 0.0410, 118, 1785839400),
    )
    conn.execute(
        "INSERT INTO comeback_dist (window_end_ts, underlying, winner_side, winner_lowest_ask, yes_final) "
        "VALUES (?,?,?,?,?)",
        (1785839400, "BTC", "YES", 0.030, 0.970),
    )
    conn.execute(
        "INSERT INTO sim_fills (ts, condition_id, asset, side, size, price, outcome, window_end_ts, underlying, minutes) "
        "VALUES (?,?,?,?,?,?,?,?,?,?)",
        (1785839500, "cb1", "a1", "CB_T_BTC", 250.0, 0.035, "up", 1785839400, "BTC", 5),
    )
    conn.commit()
    return conn


def test_comeback_threshold_shape(monkeypatch):
    conn = _mem_conn_with_comeback()
    monkeypatch.setattr(db, "connect", lambda: conn)
    r = TestClient(app).get("/api/comeback/threshold")
    assert r.status_code == 200
    data = r.json()
    assert "thresholds" in data
    assert len(data["thresholds"]) == 2
    # ORDER BY underlying -> BTC first, ETH second
    assert data["thresholds"][0]["underlying"] == "BTC"
    assert data["thresholds"][0]["percentile_15"] == 0.0350
    assert data["thresholds"][1]["underlying"] == "ETH"
    assert data["thresholds"][1]["sample_size"] == 118


def test_comeback_threshold_missing_table_fail_safe(monkeypatch):
    """If comeback_threshold doesn't exist, endpoint returns empty list, not 500."""
    conn = _mem_conn_no_comeback()
    monkeypatch.setattr(db, "connect", lambda: conn)
    r = TestClient(app).get("/api/comeback/threshold")
    assert r.status_code == 200
    assert r.json() == {"thresholds": []}


def test_comeback_dist_shape(monkeypatch):
    conn = _mem_conn_with_comeback()
    monkeypatch.setattr(db, "connect", lambda: conn)
    r = TestClient(app).get("/api/comeback/dist")
    assert r.status_code == 200
    data = r.json()
    assert "dist" in data
    assert len(data["dist"]) == 1
    row = data["dist"][0]
    assert row["underlying"] == "BTC"
    assert row["winner_side"] == "YES"
    assert row["winner_lowest_ask"] == 0.030
    assert row["yes_final"] == 0.970


def test_comeback_dist_limit_param(monkeypatch):
    conn = _mem_conn_with_comeback()
    # add more rows to verify LIMIT
    for i in range(5):
        conn.execute(
            "INSERT INTO comeback_dist (window_end_ts, underlying, winner_side, winner_lowest_ask, yes_final) "
            "VALUES (?,?,?,?,?)",
            (1785839400 + i, "BTC", "YES", 0.030, 0.970),
        )
    conn.commit()
    monkeypatch.setattr(db, "connect", lambda: conn)
    r = TestClient(app).get("/api/comeback/dist?limit=3")
    assert r.status_code == 200
    assert len(r.json()["dist"]) == 3
    # newest first
    assert r.json()["dist"][0]["window_end_ts"] == 1785839404


def test_comeback_dist_default_limit(monkeypatch):
    conn = _mem_conn_with_comeback()
    monkeypatch.setattr(db, "connect", lambda: conn)
    r = TestClient(app).get("/api/comeback/dist")
    assert r.status_code == 200
    # default limit=100, only 1 row seeded -> 1 returned
    assert len(r.json()["dist"]) == 1


def test_comeback_dist_missing_table_fail_safe(monkeypatch):
    conn = _mem_conn_no_comeback()
    monkeypatch.setattr(db, "connect", lambda: conn)
    r = TestClient(app).get("/api/comeback/dist")
    assert r.status_code == 200
    assert r.json() == {"dist": []}


def test_comeback_fills_shape(monkeypatch):
    conn = _mem_conn_with_comeback()
    monkeypatch.setattr(db, "connect", lambda: conn)
    r = TestClient(app).get("/api/comeback/fills")
    assert r.status_code == 200
    data = r.json()
    assert "fills" in data
    assert len(data["fills"]) == 1
    row = data["fills"][0]
    assert row["underlying"] == "BTC"
    assert row["side"] == "CB_T_BTC"
    assert row["size"] == 250.0
    assert row["price"] == 0.035
    assert row["window_end_ts"] == 1785839400


def test_comeback_fills_filters_non_comeback(monkeypatch):
    """Only rows with side LIKE 'CB_T%' are returned; regular BUY fills excluded."""
    conn = _mem_conn_with_comeback()
    # add a non-comeback fill that should NOT appear
    conn.execute(
        "INSERT INTO sim_fills (ts, condition_id, asset, side, size, price, outcome, window_end_ts, underlying, minutes) "
        "VALUES (?,?,?,?,?,?,?,?,?,?)",
        (1785839600, "reg1", "a2", "BUY", 100.0, 0.99, "up", 1785839500, "ETH", 5),
    )
    conn.commit()
    monkeypatch.setattr(db, "connect", lambda: conn)
    r = TestClient(app).get("/api/comeback/fills")
    assert r.status_code == 200
    fills = r.json()["fills"]
    assert len(fills) == 1
    assert fills[0]["side"].startswith("CB_T")


def test_comeback_fills_empty(monkeypatch):
    """No CB_T_* rows -> empty fills list (sim_fills always exists)."""
    conn = _mem_conn_no_comeback()
    monkeypatch.setattr(db, "connect", lambda: conn)
    r = TestClient(app).get("/api/comeback/fills")
    assert r.status_code == 200
    assert r.json() == {"fills": []}


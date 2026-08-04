import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from fastapi.testclient import TestClient
from dashboard.app import app
from data import polymarket_api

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
    r = client.get("/api/paper/pnl")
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

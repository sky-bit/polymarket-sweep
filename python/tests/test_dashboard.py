import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from fastapi.testclient import TestClient
from dashboard.app import app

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

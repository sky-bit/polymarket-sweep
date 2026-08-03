import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from data import polymarket_api as api

def test_get_activity_shape(monkeypatch):
    calls = []
    class FakeResp:
        status_code = 200
        def json(self): return [{"proxyWallet": "0xabc", "type": "TRADE"}]
    def fake_get(url, params=None, timeout=None):
        calls.append((url, params))
        return FakeResp()
    monkeypatch.setattr(api.requests, "get", fake_get)
    out = api.get_activity("0xabc", 100, 200)
    assert len(out) == 1 and calls[0][1]["user"] == "0xabc"
    assert calls[0][1]["start"] == 100 and calls[0][1]["end"] == 200

def test_get_prices_history_returns_points(monkeypatch):
    class FakeResp:
        status_code = 200
        def json(self): return {"history": [{"t": 1, "p": 0.5}]}
    monkeypatch.setattr(api.requests, "get", lambda *a, **k: FakeResp())
    assert api.get_prices_history("a1", 1, 100) == [{"t": 1, "p": 0.5}]

def test_retry_on_500(monkeypatch):
    n = {"i": 0}
    class FakeErr:
        status_code = 500
        text = "err"
    class FakeOk:
        status_code = 200
        def json(self): return "ok"
    def fake_get(url, params=None, timeout=None):
        n["i"] += 1
        return FakeErr() if n["i"] < 2 else FakeOk()
    monkeypatch.setattr(api.requests, "get", fake_get)
    monkeypatch.setattr(api.time, "sleep", lambda s: None)
    assert api.get("https://x/") == "ok"

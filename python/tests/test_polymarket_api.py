import sys, pathlib
import pytest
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

def test_retry_on_connection_error(monkeypatch):
    # 传输层异常(ConnectionError):重试两次后成功
    n = {"i": 0}
    class FakeOk:
        status_code = 200
        def json(self): return "ok"
    def fake_get(url, params=None, timeout=None):
        n["i"] += 1
        if n["i"] < 3:
            raise api.requests.exceptions.ConnectionError("conn down")
        return FakeOk()
    monkeypatch.setattr(api.requests, "get", fake_get)
    monkeypatch.setattr(api.time, "sleep", lambda s: None)
    assert api.get("https://x/") == "ok"
    assert n["i"] == 3

def test_connection_error_raises_after_retries(monkeypatch):
    # 传输层异常持续:重试耗尽后抛出清晰的 RuntimeError,而非未绑定 r 的 NameError
    calls = []
    def fake_get(url, params=None, timeout=None):
        calls.append(1)
        raise api.requests.exceptions.ConnectionError("down")
    monkeypatch.setattr(api.requests, "get", fake_get)
    monkeypatch.setattr(api.time, "sleep", lambda s: None)
    with pytest.raises(RuntimeError, match="GET .* failed"):
        api.get("https://x/", retries=3)
    assert len(calls) == 3

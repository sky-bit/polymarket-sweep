import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from decimal import Decimal
from fastapi.testclient import TestClient
from executor.twap import TwapHub, create_twap_app


def test_hub_update_and_get():
    hub = TwapHub(["btc/usd"])
    out = hub.get("btc/usd")
    assert out["window_30"] is None and out["window_60"] is None
    hub.update("btc/usd", 30, Decimal("64000.5"), 1700000000000)
    hub.update("btc/usd", 60, Decimal("64010.0"), 1700000001000)
    out = hub.get("btc/usd")
    assert out["window_30"] == "64000.5"
    assert out["window_60"] == "64010.0"
    assert out["observed_ts_ms"] == 1700000001000


def test_hub_unknown_symbol_empty():
    hub = TwapHub(["btc/usd"])
    assert hub.get("eth/usd") == {}


def test_hub_ignores_unsubscribed_window():
    hub = TwapHub(["btc/usd"])
    hub.update("btc/usd", 15, Decimal("1.0"), 0)  # 15 不在订阅窗 → 忽略
    assert hub.get("btc/usd")["window_30"] is None


def test_hub_stale_value_after_new_update():
    hub = TwapHub(["btc/usd"])
    hub.update("btc/usd", 30, Decimal("64000.5"), 1700000000000)
    hub.update("btc/usd", 60, Decimal("64010.0"), 1700000001000)
    hub.update("btc/usd", 30, Decimal("63990.0"), 1700000002000)
    out = hub.get("btc/usd")
    assert out["window_30"] == "63990.0"          # 新值覆盖
    assert out["observed_ts_ms"] == 1700000002000


def test_app_health_and_twap_endpoint():
    hub = TwapHub(["btc/usd"])
    hub.update("btc/usd", 30, Decimal("64000.5"), 1700000000000)
    hub.update("btc/usd", 60, Decimal("64010.0"), 1700000001000)
    c = TestClient(create_twap_app(hub, underlyings=["btc"]))
    assert c.get("/health").json()["ok"] is True
    body = c.get("/twap/btc").json()
    assert body["window_30"] == "64000.5"
    assert body["window_60"] == "64010.0"


def test_app_unknown_underlying_404():
    hub = TwapHub(["btc/usd"])
    c = TestClient(create_twap_app(hub, underlyings=["btc"]))
    assert c.get("/twap/eth").status_code == 404

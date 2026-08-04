import sys, pathlib, threading, time, pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import uvicorn, requests
from executor.mock_clob import create_mock_clob
from executor.client import Executor, FakeClobClient
from executor.order_tracker import OrderTracker
from executor.redemption import RedemptionService
from executor.config import ExecutorConfig
from executor import app as app_mod
from pathlib import Path


@pytest.fixture()
def sidecar(tmp_path):
    state = {"books": {"t1": [("0.99", 500.0)]}, "markets": {"c1": {"winner": "t1"}}}
    mock_cfg = uvicorn.Config(create_mock_clob(state), host="127.0.0.1", port=18080, log_level="warning")
    mock_server = uvicorn.Server(mock_cfg)
    threading.Thread(target=mock_server.run, daemon=True).start()

    cfg = ExecutorConfig(host="http://127.0.0.1:18080", chain_id=137, api_key="k", api_secret="s",
                         api_passphrase="p", signer_key="0x" + "1" * 64, funder="0xfunder",
                         signature_type="0", allow_real=False, db_path=tmp_path / "t.db",
                         sidecar_host="127.0.0.1", sidecar_port=8899)
    tracker = OrderTracker(cfg.db_path)
    fake = FakeClobClient(book=[("0.99", 500.0)], fill_policy="full")
    ex = Executor(cfg, client=fake)
    app = app_mod.create_app(cfg, tracker, ex, RedemptionService(ex, tracker))
    srv = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=8899, log_level="warning"))
    threading.Thread(target=srv.run, daemon=True).start()
    for _ in range(50):
        try:
            requests.get("http://127.0.0.1:8899/health", timeout=1)
            break
        except Exception:
            time.sleep(0.1)
    return tracker


def test_e2e_order_settle_redeem(sidecar):
    r = requests.post("http://127.0.0.1:8899/order", json={
        "condition_id": "c1", "token_id": "t1", "size": 100, "price": 0.99,
        "tif": "FOK", "entry_ts": 1700000000}, timeout=5)
    assert r.status_code == 201 and r.json()["status"] == "FILLED"
    assert r.json()["filled_size"] == 100.0
    # 模拟 market_resolved → redeem
    r = requests.post("http://127.0.0.1:8899/redeem/c1", json={"winner": "t1"}, timeout=5)
    assert r.status_code == 200 and r.json()["redeemed"] is True
    # 幂等:同 condition 再次下单被拒
    r = requests.post("http://127.0.0.1:8899/order", json={
        "condition_id": "c1", "token_id": "t1", "size": 50, "price": 0.99,
        "tif": "FOK", "entry_ts": 1700000001}, timeout=5)
    assert r.status_code == 409
    # FILLED → REDEEMED 后不应再有任何 open 订单
    assert len(sidecar.all_open()) == 0

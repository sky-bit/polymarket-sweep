"""E2E:启动 mock CLOB + sidecar,模拟 Rust 的 HTTP 调用,验证完整闭环。
运行:cd python && python scripts/e2e_sidecar.py"""
from __future__ import annotations

import os
import sys
import tempfile
import threading
import time
import uvicorn
import requests

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from executor.mock_clob import create_mock_clob
from executor.client import Executor, FakeClobClient
from executor.order_tracker import OrderTracker
from executor.redemption import RedemptionService
from executor.config import ExecutorConfig
from executor import app as app_mod
from pathlib import Path


def _wait_health(url: str, tries: int = 50) -> None:
    for _ in range(tries):
        try:
            requests.get(url + "/health", timeout=1)
            return
        except Exception:
            time.sleep(0.1)
    raise SystemExit("sidecar did not become healthy")


def main() -> int:
    # 每次运行用独立 condition id + 临时 DB:可重复跑,不会因固定 sweep.db /
    # 固定 c1 的遗留状态在第二跑时 409(账本从空开始)。
    cond = f"c1-{time.time_ns()}"
    state = {"books": {"t1": [("0.99", 500.0)]},
             "markets": {cond: {"winner": "t1"}}}
    mock_server = uvicorn.Server(uvicorn.Config(create_mock_clob(state), host="127.0.0.1",
                                                 port=18080, log_level="warning"))
    threading.Thread(target=mock_server.run, daemon=True).start()

    with tempfile.TemporaryDirectory() as tmp:
        cfg = ExecutorConfig(host="http://127.0.0.1:18080", chain_id=137, api_key="k", api_secret="s",
                             api_passphrase="p", signer_key="0x" + "1" * 64, funder="0xfunder",
                             signature_type="0", allow_real=False, db_path=Path(tmp) / "sweep.db",
                             sidecar_host="127.0.0.1", sidecar_port=8899)
        tracker = OrderTracker(cfg.db_path)
        fake = FakeClobClient(book=[("0.99", 500.0)], fill_policy="full")
        ex = Executor(cfg, client=fake)
        red = RedemptionService(ex, tracker)
        app = app_mod.create_app(cfg, tracker, ex, red)
        srv = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=8899, log_level="warning"))
        threading.Thread(target=srv.run, daemon=True).start()
        _wait_health("http://127.0.0.1:8899")

        base = "http://127.0.0.1:8899"
        r = requests.post(base + "/order", json={
            "condition_id": cond, "token_id": "t1", "size": 100, "price": 0.99,
            "tif": "FOK", "entry_ts": 1700000000}, timeout=5)
        assert r.status_code == 201, r.text
        assert r.json()["status"] == "FILLED" and r.json()["filled_size"] == 100.0, r.text
        r = requests.post(base + f"/redeem/{cond}", json={"winner": "t1"}, timeout=5)
        assert r.status_code == 200 and r.json()["redeemed"] is True, r.text
        r = requests.post(base + "/order", json={
            "condition_id": cond, "token_id": "t1", "size": 50, "price": 0.99,
            "tif": "FOK", "entry_ts": 1700000001}, timeout=5)
        assert r.status_code == 409, r.text
        assert len(tracker.all_open()) == 0
        print("E2E PASS: order → fill → redeem → idempotency → ledger closed")
        return 0


if __name__ == "__main__":
    sys.exit(main())

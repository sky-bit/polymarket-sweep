import sys
import pathlib
import pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from executor.client import Executor, FakeClobClient, OrderRejected


def _cfg(**kw):
    from executor.config import ExecutorConfig
    from pathlib import Path
    base = dict(host="http://127.0.0.1:18080", chain_id=137, api_key="k", api_secret="s",
                api_passphrase="p", signer_key="0x" + "1" * 64, funder="0xfunder",
                signature_type="0", allow_real=False, db_path=Path("/tmp/x.db"),
                sidecar_host="127.0.0.1", sidecar_port=8899)
    base.update(kw)
    return ExecutorConfig(**base)


def test_place_buy_full_fill():
    fake = FakeClobClient(book=[("0.99", 500.0)], tick_size="0.01", fill_policy="full")
    ex = Executor(_cfg(), client=fake)
    r = ex.place_buy("token-1", 100.0, 0.99, tif="FOK")
    assert r["status"] == "FILLED"
    assert r["filled_size"] == 100.0
    assert r["avg_price"] == 0.99
    assert fake.placed and fake.placed[0]["token"] == "token-1"
    assert fake.placed[0]["order_type"] == "FOK"

def test_place_buy_rejects_nonpositive():
    fake = FakeClobClient(book=[("0.99", 500.0)])
    ex = Executor(_cfg(), client=fake)
    with pytest.raises(Exception):  # NumericError
        ex.place_buy("token-1", -5.0, 0.99)

def test_place_buy_reject_policy_raises():
    fake = FakeClobClient(book=[("0.99", 10.0)], fill_policy="reject")
    ex = Executor(_cfg(), client=fake)
    with pytest.raises(OrderRejected):
        ex.place_buy("token-1", 100.0, 0.99)

def test_place_buy_quantizes_price_to_tick():
    fake = FakeClobClient(book=[("0.99", 500.0)], tick_size="0.01", fill_policy="full")
    ex = Executor(_cfg(), client=fake)
    r = ex.place_buy("token-1", 100.0, 0.999, tif="FOK")
    assert r["avg_price"] == 0.99  # 0.999 向下量化到 0.01 网格

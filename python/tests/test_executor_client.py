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

def test_place_buy_passes_numeric_price_size_to_order_args():
    # 回归:真实 py-clob-client-v2 v1.1.0 的 OrderArgs 要求数值型 price/size。
    # wire probe 证实 OrderArgs(price="0.99", ...) 内部做 int(price*1e6) 抛 TypeError,
    # 且 token_id 需为数值字符串。place_buy 必须传 float(量化后 Decimal→float)而非 str。
    fake = FakeClobClient(book=[("0.99", 500.0)], tick_size="0.01", fill_policy="full")
    ex = Executor(_cfg(), client=fake)
    ex.place_buy("71321045", 100.0, 0.99, tif="FOK")
    placed = fake.placed[0]
    assert placed["price_type"] == "float"  # 非 str:SDK 内部做 int(price*1e6)
    assert placed["size_type"] == "float"   # 非 str:同上
    assert placed["price"] == 0.99
    assert placed["size"] == 100.0
    assert placed["token"] == "71321045"    # token_id 原样透传(数值字符串约束在数据层)


def test_place_buy_rejects_nonpositive():
    fake = FakeClobClient(book=[("0.99", 500.0)])
    ex = Executor(_cfg(), client=fake)
    with pytest.raises(Exception):  # OrderRejected (non-positive guard)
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


def test_contract_real_server_response_shapes():
    # 锁定与真实 SDK v1.1.0 的响应契约,防止回归:
    # - POST /order 返回 dict:orderID + 小写 status + matchedAmount/averagePrice
    # - get_order_book 返回 dict(/book 解析 JSON),含 tick_size/asks
    ex = Executor(_cfg(), client=FakeClobClient())
    r = ex._normalize({"success": True, "orderID": "real-1", "status": "matched",
                       "matchedAmount": "50.0", "averagePrice": "0.42"})
    assert r == {"order_id": "real-1", "status": "FILLED", "filled_size": 50.0, "avg_price": 0.42}
    # 未成交的小写 lifecycle 状态 → LIVE;零成交不算 fill
    r2 = ex._normalize({"success": True, "orderID": "real-2", "status": "live"})
    assert r2 == {"order_id": "real-2", "status": "LIVE", "filled_size": 0.0, "avg_price": 0.0}
    # dict 版 order book → tick + asks 直接可用
    fake = FakeClobClient(book=[("0.99", "500.0")], tick_size="0.01")
    ex2 = Executor(_cfg(), client=fake)
    tick, asks = ex2.get_order_book("token-1")
    assert tick == "0.01"
    assert asks == [("0.99", 500.0)]
    assert ex2._tick("token-1") == "0.01"

def test_contract_sdk_polyexception_translated_to_orderrejected():
    # 真实 SDK 的 FOK 拒绝是 PolyApiException(非 200 → http helper 抛出),必须翻译为 OrderRejected
    from py_clob_client_v2.exceptions import PolyApiException
    class _RejectingClient(FakeClobClient):
        def create_and_post_order(self, order_args, options=None, order_type=None, post_only=False, defer_exec=False):
            raise PolyApiException(error_msg="fok zero-fill")
    ex = Executor(_cfg(), client=_RejectingClient(book=[("0.99", 10.0)]))
    with pytest.raises(OrderRejected):
        ex.place_buy("token-1", 100.0, 0.99)

def test_contract_balance_and_positions_shapes():
    # 真实路径:余额 = get_balance_allowance(COLLATERAL) → {balance, allowance};
    # 仓位 = data-api /positions?user={funder} → {"data": [...]}(CLOB 无 positions 端点)
    fake = FakeClobClient()
    ex = Executor(_cfg(), client=fake,
                  positions_fetcher=lambda: {"data": [{"title": "x"}]})
    assert ex.get_balance() == {"balance": "10000.0", "allowance": "10000.0"}
    assert ex.get_positions() == {"data": [{"title": "x"}]}


def test_place_buy_market_uses_amount_usdc():
    fake = FakeClobClient()
    ex = Executor(_cfg(), client=fake)
    r = ex.place_buy_market("token-1", 1.0, tif="FOK")
    assert r["status"] == "FILLED"
    assert r["filled_size"] > 0
    assert fake.placed and fake.placed[0]["market"] is True
    assert fake.placed[0]["amount"] == 1.0  # USDC 名义额,不是股数


def test_place_buy_market_rejects_nonpositive():
    fake = FakeClobClient()
    ex = Executor(_cfg(), client=fake)
    with pytest.raises(OrderRejected):
        ex.place_buy_market("token-1", 0.0)


def test_contract_market_order_response_shape():
    # 市价单 create_and_post_market_order 返回订单对象形状(size_matched/price/id/status),
    # 必须识别为 FILLED——否则成交被误判 FAILED = 看不见的仓位(实盘暴露的 bug)。
    ex = Executor(_cfg(), client=FakeClobClient())
    r = ex._normalize({"success": True, "id": "mkt-1", "status": "matched",
                       "size_matched": "2.0", "price": "0.51"})
    assert r["status"] == "FILLED"
    assert r["filled_size"] == 2.0
    assert r["avg_price"] == 0.51

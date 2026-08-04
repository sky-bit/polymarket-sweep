"""Executor:封装 py-clob-client-v2 的薄执行层。测试注入 FakeClobClient。"""
from __future__ import annotations

from executor.config import ExecutorConfig
from executor.numeric import quantize_price, quantize_size


class OrderRejected(Exception):
    pass


class FakeClobClient:
    """与真实 ClobClient 面同构的测试双(仅覆盖本骨架用到的面)。"""

    def __init__(self, book=None, tick_size="0.01", neg_risk=True, fill_policy="full"):
        self.book = book or [("0.99", 1e9)]
        self.tick_size = tick_size
        self.neg_risk = neg_risk
        self.fill_policy = fill_policy
        self.placed = []

    def create_or_derive_api_creds(self):
        return object()

    def set_api_creds(self, _creds):
        pass

    def create_and_post_order(self, order_args, options=None, order_type=None, post_only=False, defer_exec=False):
        token = order_args.token_id
        price = float(order_args.price)
        size = float(order_args.size)
        self.placed.append({"token": token, "price": price, "size": size,
                            "order_type": getattr(order_type, "value", order_type) if order_type is not None else None})
        if self.fill_policy == "reject":
            raise OrderRejected("fok zero-fill (mock)")
        return {"orderID": f"mock-{token}", "status": "matched", "matched": str(size),
                "average_price": str(price)}

    def get_order_book(self, token_id):
        class _B:
            tick_size = self.tick_size
            asks = [{"price": p, "size": s} for p, s in self.book]
        return _B()

    def get_neg_risk(self, token_id):
        return self.neg_risk

    def get_balance(self):
        return {"USDC": "10000.0", "currency": "USDC"}

    def get_positions(self):
        return {"positions": []}

    def cancel_order(self, payload):
        return {"success": True, "status": "cancelled"}


class Executor:
    def __init__(self, cfg: ExecutorConfig, client=None):
        self.cfg = cfg
        self._client = client
        self._tick_cache: dict[str, str] = {}
        self._neg_cache: dict[str, bool] = {}

    @property
    def client(self):
        if self._client is None:
            self._client = self._build_real_client()
        return self._client

    def _build_real_client(self):
        from py_clob_client_v2 import ClobClient
        from py_clob_client_v2 import ApiCreds
        client = ClobClient(
            host=self.cfg.host, chain_id=self.cfg.chain_id, key=self.cfg.signer_key,
            signature_type=int(self.cfg.resolved_signature_type), funder=self.cfg.funder or None,
        )
        if self.cfg.api_key:
            client.set_api_creds(ApiCreds(api_key=self.cfg.api_key, api_secret=self.cfg.api_secret,
                                          api_passphrase=self.cfg.api_passphrase))
        else:
            creds = client.create_or_derive_api_creds()
            client.set_api_creds(creds)
        return client

    def setup_auth(self):
        self.client  # 触发懒建(含 auth)

    def _tick(self, token_id: str) -> str:
        if token_id not in self._tick_cache:
            self._tick_cache[token_id] = self.client.get_order_book(token_id).tick_size
        return self._tick_cache[token_id]

    def _neg(self, token_id: str) -> bool:
        if token_id not in self._neg_cache:
            self._neg_cache[token_id] = bool(self.client.get_neg_risk(token_id))
        return self._neg_cache[token_id]

    def get_order_book(self, token_id):
        book = self.client.get_order_book(token_id)
        return book.tick_size, [(a["price"], float(a["size"])) for a in book.asks]

    def place_buy(self, token_id: str, size: float, price: float, tif: str = "FOK") -> dict:
        tick = self._tick(token_id)
        q_price = quantize_price(price, tick)
        q_size = quantize_size(size)
        if q_size <= 0 or q_price <= 0:
            raise OrderRejected(f"non-positive order: size={q_size} price={q_price}")
        from py_clob_client_v2 import OrderArgs, OrderType, Side, PartialCreateOrderOptions
        order_type = OrderType.FOK if tif == "FOK" else OrderType.FAK
        resp = self.client.create_and_post_order(
            order_args=OrderArgs(token_id=token_id, price=str(q_price), size=str(q_size), side=Side.BUY),
            options=PartialCreateOrderOptions(tick_size=tick, neg_risk=self._neg(token_id)),
            order_type=order_type,
        )
        return self._normalize(resp)

    def _normalize(self, resp: dict) -> dict:
        if isinstance(resp, dict) and resp.get("error"):
            raise OrderRejected(str(resp["error"]))
        order_id = (resp or {}).get("orderID") or (resp or {}).get("order_id") or (resp or {}).get("id")
        if not order_id:
            raise OrderRejected(f"no order id in response: {resp!r}")
        filled = float((resp or {}).get("matched") or (resp or {}).get("filled") or 0.0)
        avg = float((resp or {}).get("average_price") or 0.0)
        status = (resp or {}).get("status", "FILLED" if filled > 0 else "LIVE")
        status = status.upper()
        if status == "MATCHED":
            status = "FILLED" if filled > 0 else "LIVE"
        return {"order_id": str(order_id), "status": status, "filled_size": filled, "avg_price": avg}

    def cancel(self, order_id: str) -> dict:
        from py_clob_client_v2 import OrderPayload
        return self.client.cancel_order(OrderPayload(orderID=order_id))

    def get_balance(self) -> dict:
        return self.client.get_balance()

    def get_positions(self) -> dict:
        return self.client.get_positions()

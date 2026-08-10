"""Executor:封装 py-clob-client-v2 的薄执行层。测试注入 FakeClobClient。"""
from __future__ import annotations

from executor.config import ExecutorConfig
from executor.numeric import quantize_price, quantize_size


class OrderRejected(Exception):
    pass


class FakeClobClient:
    """与 py-clob-client-v2 v1.1.0 的 ClobClient 面同构的测试双(仅覆盖 Executor 用到的面)。

    关键契约与真实 SDK 对齐,而非自定义:
    - get_order_book(token_id) 返回 **dict**(真实 SDK 返回 /book 解析后的 JSON dict,
      含 tick_size/asks/bids 等键,见 SDK utilities.parse_raw_orderbook_summary)。
    - 认证方法是 create_or_derive_api_key(不是 create_or_derive_api_creds)。
    - 余额走 get_balance_allowance → {"balance": str, "allowance": str}。
    - 仓位走底层 HTTP _get("/data/positions") → {"data": [...], "next_cursor": str}
      (SDK v1.1.0 无公开的 get_positions / get_asset_positions)。
    - create_and_post_order 返回真实 POST /order 形状:orderID / 小写 status /
      matchedAmount / averagePrice。
    - fill_policy="reject" 抛 OrderRejected(真实路径由 SDK 的 PolyApiException 翻译而来)。
    """

    def __init__(self, book=None, tick_size="0.01", neg_risk=True, fill_policy="full"):
        self.book = book or [("0.99", 1e9)]
        self.tick_size = tick_size
        self.neg_risk = neg_risk
        self.fill_policy = fill_policy
        self.placed = []
        self.host = "http://fake.local"
        self.open_orders = []  # get_open_orders 返回的订单列表(CLOB 形状)
        self.orders = {}       # get_order(order_id) -> 订单 dict

    def create_or_derive_api_key(self, nonce=None):
        return object()

    def set_api_creds(self, _creds):
        pass

    def create_and_post_order(self, order_args, options=None, order_type=None, post_only=False, defer_exec=False):
        token = order_args.token_id
        price = float(order_args.price)
        size = float(order_args.size)
        self.placed.append({"token": token, "price": price, "size": size,
                            "price_type": type(order_args.price).__name__,
                            "size_type": type(order_args.size).__name__,
                            "order_type": getattr(order_type, "value", order_type) if order_type is not None else None})
        if self.fill_policy == "reject":
            raise OrderRejected("fok zero-fill (mock)")
        return {"success": True, "orderID": f"mock-{token}", "status": "matched",
                "matchedAmount": str(size), "averagePrice": str(price)}

    def create_and_post_market_order(self, order_args, options=None, order_type=None, defer_exec=False):
        token = order_args.token_id
        amount = float(order_args.amount)
        self.placed.append({"token": token, "amount": amount, "market": True,
                            "order_type": getattr(order_type, "value", order_type) if order_type is not None else None})
        if self.fill_policy == "reject":
            raise OrderRejected("fok zero-fill (mock)")
        # 市价单按 amount USDC 成交;假定成交价 0.5 → 股数 = amount/0.5
        price = 0.5
        return {"success": True, "orderID": f"mock-mkt-{token}", "status": "matched",
                "matchedAmount": str(amount / price), "averagePrice": str(price)}

    def get_order_book(self, token_id):
        return {
            "market": "mock-market",
            "asset_id": token_id,
            "timestamp": "0",
            "last_trade_price": "0.0",
            "min_order_size": "1.0",
            "neg_risk": self.neg_risk,
            "tick_size": self.tick_size,
            "bids": [],
            "asks": [{"price": p, "size": s} for p, s in self.book],
            "hash": "",
        }

    def get_neg_risk(self, token_id):
        return self.neg_risk

    def get_balance_allowance(self, params=None):
        return {"balance": "10000.0", "allowance": "10000.0"}

    def _l2_headers(self, method, endpoint, body=None, serialized_body=None):
        return {}

    def _get(self, endpoint, headers=None, params=None):
        if endpoint.rstrip("/").endswith("/data/positions"):
            return {"data": [], "next_cursor": "MA=="}
        raise NotImplementedError(f"FakeClobClient._get does not stub {endpoint}")

    def cancel_order(self, payload):
        return {"success": True, "status": "cancelled"}

    def get_open_orders(self, params=None, only_first_page=False, next_cursor=None):
        """真实 SDK 同构:OpenOrderParams 过滤 + 返回订单列表。"""
        rows = list(self.open_orders)
        if params is not None:
            if getattr(params, "asset_id", None):
                rows = [o for o in rows if o.get("asset_id") == params.asset_id]
            if getattr(params, "id", None):
                rows = [o for o in rows if o.get("id") == params.id]
            if getattr(params, "market", None):
                rows = [o for o in rows if o.get("market") == params.market]
        return rows

    def get_order(self, order_id):
        if order_id not in self.orders:
            raise RuntimeError(f"order {order_id} not found (mock)")
        return self.orders[order_id]


class Executor:
    def __init__(self, cfg: ExecutorConfig, client=None, positions_fetcher=None):
        self.cfg = cfg
        self._client = client
        self._positions_fetcher = positions_fetcher  # 可注入(测试);None → data-api 默认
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
            creds = client.create_or_derive_api_key()
            client.set_api_creds(creds)
        return client

    def setup_auth(self):
        self.client  # 触发懒建(含 auth)

    def _tick(self, token_id: str) -> str:
        if token_id not in self._tick_cache:
            self._tick_cache[token_id] = self.client.get_order_book(token_id)["tick_size"]
        return self._tick_cache[token_id]

    def _neg(self, token_id: str) -> bool:
        if token_id not in self._neg_cache:
            self._neg_cache[token_id] = bool(self.client.get_neg_risk(token_id))
        return self._neg_cache[token_id]

    def get_order_book(self, token_id):
        book = self.client.get_order_book(token_id)
        return book["tick_size"], [(a["price"], float(a["size"])) for a in book["asks"]]

    def place_buy(self, token_id: str, size: float, price: float, tif: str = "FOK") -> dict:
        tick = self._tick(token_id)
        q_price = quantize_price(price, tick)
        q_size = quantize_size(size)
        if q_size <= 0 or q_price <= 0:
            raise OrderRejected(f"non-positive order: size={q_size} price={q_price}")
        from py_clob_client_v2 import OrderArgs, OrderType, Side, PartialCreateOrderOptions
        from py_clob_client_v2.exceptions import PolyException
        # 2026-08-11:GTC 新增挂单限价(最小 5 股不限金额);FOK/FAK 为可成交单($1 下限)。
        order_type = (OrderType.FOK if tif == "FOK"
                      else OrderType.GTC if tif == "GTC" else OrderType.FAK)
        try:
            resp = self.client.create_and_post_order(
                order_args=OrderArgs(token_id=token_id, price=float(q_price), size=float(q_size), side=Side.BUY),
                options=PartialCreateOrderOptions(tick_size=tick, neg_risk=self._neg(token_id)),
                order_type=order_type,
            )
        except OrderRejected:
            raise
        except PolyException as exc:
            # 真实 SDK:非 200(FOK 拒绝等)抛 PolyApiException;签名/参数校验失败抛 PolyException。
            # 计划其余部分统一以 OrderRejected 作为拒绝信号。
            raise OrderRejected(str(exc)) from exc
        return self._normalize(resp)

    def _normalize(self, resp: dict) -> dict:
        if isinstance(resp, dict) and resp.get("error"):
            raise OrderRejected(str(resp["error"]))
        if isinstance(resp, dict) and resp.get("success") is False:
            raise OrderRejected(str(resp.get("errorMsg") or resp.get("error") or "order rejected"))
        order_id = (resp or {}).get("orderID") or (resp or {}).get("order_id") or (resp or {}).get("id")
        if not order_id:
            raise OrderRejected(f"no order id in response: {resp!r}")
        # 限价单响应带 matchedAmount/averagePrice;市价单 create_and_post_market_order 返回
        # 订单对象形状(size_matched / price / status)。两者都要读,否则成交被误判 FAILED
        # (= 看不见的仓位)。size_matched 是成交股数,price 是成交均价。
        filled = float(
            (resp or {}).get("matchedAmount") or (resp or {}).get("matched")
            or (resp or {}).get("filled") or (resp or {}).get("size_matched") or 0.0
        )
        avg = float(
            (resp or {}).get("averagePrice") or (resp or {}).get("average_price")
            or (resp or {}).get("price") or 0.0
        )
        status = (resp or {}).get("status", "FILLED" if filled > 0 else "LIVE")
        status = status.upper()
        if status == "MATCHED":
            status = "FILLED" if filled > 0 else "LIVE"
        return {"order_id": str(order_id), "status": status, "filled_size": filled, "avg_price": avg}

    def place_buy_market(self, token_id: str, amount_usdc: float, tif: str = "FOK") -> dict:
        """市价买入。`amount_usdc` = 要花费的 **USDC 金额**(Polymarket 的 BUY amount
        语义是 USDC 名义额,不是股数——限价单把股数当名义额发是仓位失控的根因)。
        返回 {"order_id","status","filled_size","avg_price"};零成交 → 非 FILLED。"""
        from py_clob_client_v2 import MarketOrderArgs, OrderType, Side, PartialCreateOrderOptions
        from py_clob_client_v2.exceptions import PolyException
        if amount_usdc <= 0:
            raise OrderRejected(f"non-positive amount: {amount_usdc}")
        tick = self._tick(token_id)
        order_type = OrderType.FOK if tif == "FOK" else OrderType.FAK
        try:
            resp = self.client.create_and_post_market_order(
                order_args=MarketOrderArgs(
                    token_id=token_id, amount=float(amount_usdc),
                    side=Side.BUY, order_type=order_type,
                ),
                options=PartialCreateOrderOptions(tick_size=tick, neg_risk=self._neg(token_id)),
                order_type=order_type,
            )
        except OrderRejected:
            raise
        except PolyException as exc:
            raise OrderRejected(str(exc)) from exc
        return self._normalize(resp)

    def place_sell(self, token_id: str, size: float, price: float, tif: str = "FOK") -> dict:
        """卖出持仓(2026-08-11,中途止盈用):size=股数,price=限价(取当前 bid,FOK 市价化成交)。
        Side.SELL。返回 {"order_id","status","filled_size","avg_price"};零成交 → 非 FILLED。"""
        from py_clob_client_v2 import OrderArgs, OrderType, Side, PartialCreateOrderOptions
        from py_clob_client_v2.exceptions import PolyException
        tick = self._tick(token_id)
        q_price = quantize_price(price, tick)
        q_size = quantize_size(size)
        if q_size <= 0 or q_price <= 0:
            raise OrderRejected(f"non-positive sell: size={q_size} price={q_price}")
        order_type = OrderType.FOK if tif == "FOK" else OrderType.FAK
        try:
            resp = self.client.create_and_post_order(
                order_args=OrderArgs(token_id=token_id, price=float(q_price), size=float(q_size), side=Side.SELL),
                options=PartialCreateOrderOptions(tick_size=tick, neg_risk=self._neg(token_id)),
                order_type=order_type,
            )
        except OrderRejected:
            raise
        except PolyException as exc:
            raise OrderRejected(str(exc)) from exc
        return self._normalize(resp)

    def cancel(self, order_id: str) -> dict:
        from py_clob_client_v2 import OrderPayload
        return self.client.cancel_order(OrderPayload(orderID=order_id))

    def get_balance(self) -> dict:
        from py_clob_client_v2 import AssetType, BalanceAllowanceParams
        return self.client.get_balance_allowance(
            BalanceAllowanceParams(asset_type=AssetType.COLLATERAL)
        )

    def get_positions(self) -> dict:
        """真实持仓。CLOB 无 positions 端点(实测 /data/positions → 404),真实源是
        data-api.polymarket.com/positions?user={funder}(公开,按地址查)。返回 {"data": [...]}。
        测试可注入 `positions_fetcher` 免网络。
        """
        if self._positions_fetcher is not None:
            return self._positions_fetcher()
        import requests

        resp = requests.get(
            "https://data-api.polymarket.com/positions",
            params={"user": self.cfg.funder, "limit": 100},
            timeout=10,
        )
        resp.raise_for_status()
        return {"data": resp.json()}

    def get_open_orders(self, market: str | None = None, asset_id: str | None = None,
                        order_id: str | None = None) -> list[dict]:
        """查询账户 open orders(对账用)。可按 token / order id 过滤。"""
        from py_clob_client_v2 import OpenOrderParams
        return self.client.get_open_orders(
            OpenOrderParams(market=market, asset_id=asset_id, id=order_id)
        )

    def get_order(self, order_id: str) -> dict:
        """按真实 CLOB 单号查单。不存在时异常(对账据此判幽灵单)。"""
        return self.client.get_order(order_id)

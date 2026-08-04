"""Chainlink TWAP 实时订阅服务。

polymarket-client 的 `prices.crypto.chainlink.twap` stream(30s/60s)
→ 内存最新值(TwapHub)→ HTTP 端点。Rust 热路径买入前查询作翻转预警门。

独立进程运行(默认 :8901),与 executor sidecar 分离:
TWAP 是长连接异步市场数据,一方挂不影响另一方。
"""
from __future__ import annotations

import argparse
import asyncio
import sys
import threading
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Sequence

from fastapi import FastAPI, HTTPException

WINDOWS = (30, 60)
DEFAULT_UNDERLYINGS = ["btc", "eth", "xrp", "sol", "doge", "bnb", "hype"]
CONFIG_PATH = Path(__file__).resolve().parents[2] / "config" / "strategy.toml"


@dataclass
class TwapPoint:
    value: Decimal | None = None
    observed_ts_ms: int = 0


class TwapHub:
    """线程安全的最新 TWAP 值缓存。测试可直接 update() 注入,无需网络。"""

    def __init__(self, symbols: Sequence[str]):
        self._points: dict[str, dict[int, TwapPoint]] = {
            s: {w: TwapPoint() for w in WINDOWS} for s in symbols
        }
        self._lock = threading.Lock()
        self.connected = False

    def update(self, symbol: str, window_seconds: int, value: Decimal, ts_ms: int) -> None:
        with self._lock:
            if symbol in self._points and window_seconds in self._points[symbol]:
                self._points[symbol][window_seconds] = TwapPoint(
                    value=value, observed_ts_ms=ts_ms
                )

    def get(self, symbol: str) -> dict:
        with self._lock:
            pts = self._points.get(symbol)
            if pts is None:
                return {}
            return {
                "symbol": symbol,
                "window_30": str(pts[30].value) if pts[30].value is not None else None,
                "window_60": str(pts[60].value) if pts[60].value is not None else None,
                "observed_ts_ms": max(p.observed_ts_ms for p in pts.values()),
            }

    def symbols(self) -> list[str]:
        return list(self._points.keys())


def _subscriber_loop(hub: TwapHub, symbols: Sequence[str], stop: threading.Event) -> None:
    """后台线程:跑 SDK 订阅循环,断线重连(5s 退避)。"""

    async def _run() -> None:
        from polymarket import AsyncPublicClient
        from polymarket.streams import CryptoPricesChainlinkTwapSpec

        client = AsyncPublicClient()
        specs = [
            CryptoPricesChainlinkTwapSpec(window_seconds=w, symbols=list(symbols))
            for w in WINDOWS
        ]
        try:
            hub.connected = True
            async with await client.subscribe(specs) as stream:
                async for event in stream:
                    p = event.payload
                    hub.update(p.symbol, p.window_seconds, p.value, p.timestamp)
        finally:
            hub.connected = False
            await client.close()

    while not stop.is_set():
        try:
            asyncio.run(_run())
        except Exception as e:  # noqa: BLE001 —— 订阅循环必须自愈,任何异常都重连
            print(f"twap subscriber error: {e}", file=sys.stderr, flush=True)
        stop.wait(5.0)


def start_subscriber(hub: TwapHub, symbols: Sequence[str]) -> threading.Thread:
    stop = threading.Event()
    t = threading.Thread(target=_subscriber_loop, args=(hub, symbols, stop), daemon=True)
    t.start()
    return t


def create_twap_app(hub: TwapHub, underlyings: Sequence[str] | None = None) -> FastAPI:
    """FastAPI app。symbols 用 sdk 形式(btc/usd),端点用 underlying 形式(btc)。"""
    underlyings = list(underlyings or DEFAULT_UNDERLYINGS)
    sdk_set = {f"{u}/usd" for u in underlyings}

    app = FastAPI(title="twap-subscriber")

    @app.get("/health")
    def health():
        return {"ok": True, "connected": hub.connected, "symbols": hub.symbols()}

    @app.get("/twap/{underlying}")
    def twap(underlying: str):
        symbol = f"{underlying}/usd"
        if symbol not in sdk_set:
            raise HTTPException(status_code=404, detail={"error": f"unknown underlying {underlying}"})
        out = hub.get(symbol)
        if not out:
            raise HTTPException(status_code=503, detail={"error": "no twap data yet"})
        return out

    return app


def _load_underlyings() -> list[str]:
    """从 config/strategy.toml [market] underlyings 读;失败回退默认 7。"""
    try:
        import tomllib

        with open(CONFIG_PATH, "rb") as f:
            cfg = tomllib.load(f)
        return list(cfg.get("market", {}).get("underlyings", DEFAULT_UNDERLYINGS))
    except Exception:  # noqa: BLE001
        return DEFAULT_UNDERLYINGS


def main() -> int:
    parser = argparse.ArgumentParser(prog="twap")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8901)
    parser.add_argument("--symbols", default=None, help="逗号分隔 sdk 符号,如 btc/usd,eth/usd")
    args = parser.parse_args()

    if args.symbols:
        symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
        underlyings = [s.split("/")[0] for s in symbols]
    else:
        underlyings = _load_underlyings()
        symbols = [f"{u}/usd" for u in underlyings]

    hub = TwapHub(symbols)
    start_subscriber(hub, symbols)

    import uvicorn

    app = create_twap_app(hub, underlyings)
    uvicorn.run(app, host=args.host, port=args.port, log_level="info")
    return 0


if __name__ == "__main__":
    sys.exit(main())

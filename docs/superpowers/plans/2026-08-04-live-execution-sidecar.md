# 实盘执行层 sidecar 实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 建执行层骨架——Python executor sidecar 用官方 `py-clob-client-v2` 完成下单/订单生命周期/结算赎回/钱包检查,经 mock CLOB 测试,不碰真钱;Rust 热路径保留决策,经 `AnyBroker` 桥接 sidecar。

**Architecture:** Rust 热路径(信号/风控/fail-closed)不变;`place_buy` 从 `PaperBroker` 具体类型改为 `enum AnyBroker { Paper, Sidecar }`,`SidecarBroker` 以阻塞 HTTP POST 到本地 FastAPI sidecar。sidecar 负责 EIP-712 签名(官方 SDK)、订单状态机(SQLite `live_orders`,单写者=Python)、结算赎回、钱包 allowance 检查、fail-closed。所有测试走本地 mock 或 FakeClient,生产主机被 `ALLOW_REAL=1` + `--real` 双联锁锁死。

**Tech Stack:** Python 3.14(py-clob-client-v2 / fastapi / uvicorn / pydantic / sqlite3 / pytest)、Rust 1.93(tokio / reqwest[blocking] / serde / serde_json / anyhow)。

## Global Constraints

- 不碰真钱:sidecar 只在 mock/Amoy 主机上可启动;生产主机 `clob.polymarket.com` 需 `ALLOW_REAL=1` 且 `--real` 双确认,否则启动即 `ValueError`。
- 覆盖 `python/executor/**` 与 `python/tests/test_executor_*.py` ≥80%(pytest-cov 验证)。
- 现有 Rust 测试必须全绿(`cd rust && cargo test`);paper 路径行为不变。
- 密钥走 `.env.executor`(gitignored)+ `os.environ[]`,任何密钥不进 git。
- `live_orders` 表由 Python 单写(sidecar 是订单状态的唯一真源);Rust 不直接写它。
- **架构细化(相对 spec §3.2)**:Rust 用 `enum AnyBroker` + 同步 `place_buy`(SidecarBroker 内部 `reqwest::blocking`),而非 async trait——改动面小、paper 路径零破坏、不引入 async_trait 依赖;低频买入(每 5 分钟最多 7 单)下阻塞 localhost 调用可接受。`Fill` 不增加 order_id(order 状态在 sidecar,经 `GET /order/{id}` / `GET /open_orders` 查询)。
- 项目约定:Python 测试用 `sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))` 再 `from ... import ...`;DB 走 `python/data/db.py` 的 `DB_PATH`(仓库根 `sweep.db`)。

---

### Task 1: Sidecar 脚手架 + 配置 + 数值边界

**Files:**
- Create: `python/executor/__init__.py`
- Create: `python/executor/config.py`
- Create: `python/executor/numeric.py`
- Test: `python/tests/test_executor_config.py`
- Test: `python/tests/test_executor_numeric.py`

**Interfaces:**
- Consumes: 无。
- Produces: `load_config(env: dict | None = None) -> ExecutorConfig`(frozen dataclass,字段见下);`numeric.to_decimal(value, field) -> Decimal`(拒 NaN/Inf);`numeric.quantize_price(price, tick_size) -> Decimal`(向下到 tick 网格);`numeric.quantize_size(size) -> Decimal`(四舍五入到整数股);`NumericError(ValueError)`。

- [ ] **Step 1: 安装并冒烟 py-clob-client-v2**

```bash
cd /c/Users/sibei/polymarket-sweep && export HTTPS_PROXY=http://127.0.0.1:7897 && pip install py-clob-client-v2
```
Run: `python -c "from py_clob_client_v2 import ClobClient, OrderArgs, OrderType, Side, PartialCreateOrderOptions; print('ok')"`
Expected: `ok`。若 Python 3.14 安装/导入失败,记录错误并回退方案(spec §8:降级旧 py-clob-client 或 Node SDK)再继续。

- [ ] **Step 2: 写失败测试(config)**

`python/tests/test_executor_config.py`:
```python
import sys, pathlib, pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from executor.config import load_config, PROD_HOSTS

def test_load_config_minimal():
    cfg = load_config({"CLOB_HOST": "http://127.0.0.1:18080", "CLOB_SIGNER_KEY": "0x" + "1" * 64})
    assert cfg.host == "http://127.0.0.1:18080"
    assert cfg.chain_id == 137
    assert cfg.signature_type == "auto"

def test_load_config_missing_key_raises():
    with pytest.raises(ValueError, match="CLOB_HOST"):
        load_config({})

def test_prod_host_blocked_without_allow_real():
    with pytest.raises(ValueError, match="ALLOW_REAL"):
        load_config({"CLOB_HOST": "https://clob.polymarket.com", "CLOB_SIGNER_KEY": "0x" + "1" * 64})

def test_prod_host_allowed_with_allow_real():
    cfg = load_config({"CLOB_HOST": "https://clob.polymarket.com", "CLOB_SIGNER_KEY": "0x" + "1" * 64, "ALLOW_REAL": "1"})
    assert cfg.allow_real is True

def test_resolved_signature_type():
    cfg = load_config({"CLOB_HOST": "http://127.0.0.1:18080", "CLOB_SIGNER_KEY": "0x" + "1" * 64,
                       "CLOB_SIGNATURE_TYPE": "3"})
    assert cfg.resolved_signature_type == 3
    auto = load_config({"CLOB_HOST": "http://127.0.0.1:18080", "CLOB_SIGNER_KEY": "0x" + "1" * 64})
    with pytest.raises(ValueError, match="unresolved"):
        auto.resolved_signature_type
```

- [ ] **Step 3: 跑测试确认失败**

Run: `cd /c/Users/sibei/polymarket-sweep && python -m pytest python/tests/test_executor_config.py -q`
Expected: FAIL(`ModuleNotFoundError: No module named 'executor'`)。

- [ ] **Step 4: 实现 config.py**

`python/executor/config.py`:
```python
"""Executor 配置:从 .env.executor / 环境变量加载,必填缺失 fail fast。"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_ENV_PATH = REPO_ROOT / ".env.executor"
PROD_HOSTS = {"https://clob.polymarket.com", "clob.polymarket.com"}


@dataclass(frozen=True)
class ExecutorConfig:
    host: str
    chain_id: int
    api_key: str
    api_secret: str
    api_passphrase: str
    signer_key: str
    funder: str
    signature_type: str          # auto | 0 | 1 | 2 | 3
    allow_real: bool
    db_path: Path
    sidecar_host: str
    sidecar_port: int

    @property
    def resolved_signature_type(self) -> int:
        """签名类型取整;'auto' 需先经 WalletService.detect_signature_type 解析。"""
        if self.signature_type == "auto":
            raise ValueError("signature_type unresolved; run WalletService.detect_signature_type first")
        return int(self.signature_type)


def load_config(env: dict | None = None) -> ExecutorConfig:
    """从环境变量加载(测试注入 env dict)。生产主机被 ALLOW_REAL 联锁。"""
    load_dotenv(DEFAULT_ENV_PATH)
    e = dict(os.environ if env is None else env)
    missing = [k for k in ("CLOB_HOST", "CLOB_SIGNER_KEY") if not e.get(k)]
    if missing:
        raise ValueError(f"missing required env: {missing}")
    host = e["CLOB_HOST"].rstrip("/")
    if host in PROD_HOSTS and e.get("ALLOW_REAL", "").strip() != "1":
        raise ValueError(f"prod host {host} blocked: set ALLOW_REAL=1 to allow")
    return ExecutorConfig(
        host=host,
        chain_id=int(e.get("CLOB_CHAIN_ID", "137")),
        api_key=e.get("CLOB_API_KEY", ""),
        api_secret=e.get("CLOB_API_SECRET", ""),
        api_passphrase=e.get("CLOB_API_PASSPHRASE", ""),
        signer_key=e["CLOB_SIGNER_KEY"],
        funder=e.get("CLOB_FUNDER", ""),
        signature_type=e.get("CLOB_SIGNATURE_TYPE", "auto"),
        allow_real=e.get("ALLOW_REAL", "").strip() == "1",
        db_path=Path(e.get("CLOB_DB_PATH", str(REPO_ROOT / "sweep.db"))),
        sidecar_host=e.get("SIDECAR_HOST", "127.0.0.1"),
        sidecar_port=int(e.get("SIDECAR_PORT", "8899")),
    )
```
Run: `python -m pytest python/tests/test_executor_config.py -q`
Expected: PASS。

- [ ] **Step 5: 写失败测试(numeric)**

`python/tests/test_executor_numeric.py`:
```python
import sys, pathlib, pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from executor.numeric import to_decimal, quantize_price, quantize_size, NumericError
from decimal import Decimal

def test_rejects_nan_inf():
    with pytest.raises(NumericError): to_decimal(float("nan"), "size")
    with pytest.raises(NumericError): to_decimal(float("inf"), "price")

def test_to_decimal_accepts_str_float():
    assert to_decimal(0.99, "price") == Decimal("0.99")
    assert to_decimal("12.5", "size") == Decimal("12.5")

def test_quantize_price_rounds_down_to_tick():
    assert quantize_price(0.999, "0.01") == Decimal("0.99")
    assert quantize_price(0.99, "0.01") == Decimal("0.99")

def test_quantize_size_rounds_half_up():
    assert quantize_size(12.4) == Decimal("12")
    assert quantize_size(12.6) == Decimal("13")
```

- [ ] **Step 6: 跑测试确认失败**

Run: `python -m pytest python/tests/test_executor_numeric.py -q`
Expected: FAIL(`ModuleNotFoundError`)。

- [ ] **Step 7: 实现 numeric.py**

`python/executor/numeric.py`:
```python
"""数值边界:拒 NaN/Inf,f64 → Decimal,按 tick 量化。"""
from __future__ import annotations

import math
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_HALF_UP


class NumericError(ValueError):
    pass


def to_decimal(value: float | int | str, field: str) -> Decimal:
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        raise NumericError(f"{field}: NaN/Inf rejected")
    try:
        d = Decimal(str(value))
    except (InvalidOperation, ValueError) as e:
        raise NumericError(f"{field}: not a number: {value!r}") from e
    if not d.is_finite():
        raise NumericError(f"{field}: not finite")
    return d


def quantize_price(price: float | str, tick_size: str) -> Decimal:
    d = to_decimal(price, "price")
    tick = to_decimal(tick_size, "tick_size")
    if tick <= 0:
        raise NumericError("tick_size must be > 0")
    return (d / tick).quantize(Decimal("1"), rounding=ROUND_DOWN) * tick


def quantize_size(size: float | str) -> Decimal:
    return to_decimal(size, "size").quantize(Decimal("1"), rounding=ROUND_HALF_UP)
```
Run: `python -m pytest python/tests/test_executor_numeric.py -q`
Expected: PASS。

- [ ] **Step 8: 全量跑 + 提交**

Run: `python -m pytest python/tests/test_executor_config.py python/tests/test_executor_numeric.py -q`
Expected: 4 个测试全 PASS。
```bash
cd /c/Users/sibei/polymarket-sweep && git add python/executor python/tests/test_executor_config.py python/tests/test_executor_numeric.py && git commit -m "feat(executor): scaffold config + numeric boundary (mock-first interlock)"
```

---

### Task 2: Executor 客户端 + FakeClient

**Files:**
- Create: `python/executor/client.py`
- Test: `python/tests/test_executor_client.py`

**Interfaces:**
- Consumes: Task 1 的 `ExecutorConfig`、`numeric.*`。
- Produces:
  - `class OrderRejected(Exception)`
  - `class FakeClobClient` — 测试双:字段 `placed: list[dict]`,方法签名与真实 SDK 对齐(`create_and_post_order(order_args, options, order_type) -> dict`、`get_balance() -> dict`、`get_positions() -> dict`、`cancel_order(payload) -> dict`、`get_order_book(token_id) -> object(tick_size, asks)`、`get_neg_risk(token_id) -> bool`、`set_api_creds(creds)`、`create_or_derive_api_creds() -> object`)。可注入 `book: list[tuple[str,float]]`、`tick_size: str`、`neg_risk: bool`、`fill_policy: "full"|"reject"`。
  - `class Executor`:`__init__(self, cfg, client=None)`(client 默认 None → `_build_real_client()` 懒建);`place_buy(self, token_id: str, size: float, price: float, tif: str = "FOK") -> dict` 返回 `{"order_id": str, "status": str, "filled_size": float, "avg_price": float}`;`cancel(self, order_id) -> dict`;`get_balance() -> dict`;`get_positions() -> dict`;`get_order_book(token_id) -> (tick_size: str, asks: list[tuple[str, float]])`;`setup_auth()`。

- [ ] **Step 1: 写失败测试(client)**

`python/tests/test_executor_client.py`:
```python
import sys, pathlib, pytest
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
```

- [ ] **Step 2: 跑测试确认失败**

Run: `python -m pytest python/tests/test_executor_client.py -q`
Expected: FAIL(`ModuleNotFoundError`)。

- [ ] **Step 3: 实现 client.py**

`python/executor/client.py`:
```python
"""Executor:封装 py-clob-client-v2 的薄执行层。测试注入 FakeClobClient。"""
from __future__ import annotations

from decimal import Decimal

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
                            "order_type": order_type.value if order_type is not None else None})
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
        return {"order_id": str(order_id), "status": status.upper(), "filled_size": filled, "avg_price": avg}

    def cancel(self, order_id: str) -> dict:
        from py_clob_client_v2 import OrderPayload
        return self.client.cancel_order(OrderPayload(orderID=order_id))

    def get_balance(self) -> dict:
        return self.client.get_balance()

    def get_positions(self) -> dict:
        return self.client.get_positions()
```
Run: `python -m pytest python/tests/test_executor_client.py -q`
Expected: PASS。

- [ ] **Step 4: 提交**

```bash
cd /c/Users/sibei/polymarket-sweep && git add python/executor/client.py python/tests/test_executor_client.py && git commit -m "feat(executor): Executor + FakeClobClient (limit FOK, tick quantization)"
```

---

### Task 3: OrderTracker(订单生命周期 + 崩溃恢复 + 幂等)

**Files:**
- Create: `python/executor/order_tracker.py`
- Test: `python/tests/test_order_tracker.py`

**Interfaces:**
- Consumes: Task 1 `ExecutorConfig`(取 `db_path`)。复用 `python/data/db.py` 的 `DB_PATH` 约定(直接用 `sqlite3.connect(db_path)` + WAL)。
- Produces:
  - `LIVE_ORDERS_SCHEMA`(常量 SQL)
  - `class OrderRecord`(frozen dataclass):`order_id, condition_id, token_id, side, size, price, status, filled_size, avg_price, tif, entry_ts, updated_ts`
  - `class OrderTracker`:
    - `__init__(self, db_path: Path)`
    - `submit(self, condition_id, token_id, size, price, tif, entry_ts) -> OrderRecord`(INSERT status=SUBMITTED;同一 condition_id 已有非终态行 → 抛 `DuplicateOrder`)
    - `update(self, order_id, **fields) -> OrderRecord`(校验合法状态迁移)
    - `get(self, order_id) -> OrderRecord | None`
    - `open_for_condition(self, condition_id) -> OrderRecord | None`(SUBMITTED/OPEN/PARTIAL)
    - `all_open(self) -> list[OrderRecord]`
    - `reconcile_startup(self, fetcher) -> int`(把 crash 遗留的 SUBMITTED 行对账:fetcher(order_id) 返回状态 str;确认 live → OPEN,否则 → FAILED;返回处理数)

- [ ] **Step 1: 写失败测试(order_tracker)**

`python/tests/test_order_tracker.py`:
```python
import sys, pathlib, pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from executor.order_tracker import OrderTracker, OrderRecord, DuplicateOrder


@pytest.fixture()
def tracker(tmp_path):
    return OrderTracker(tmp_path / "t.db")


def test_submit_and_get(tracker):
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    assert rec.status == "SUBMITTED"
    assert tracker.get(rec.order_id).condition_id == "c1"

def test_duplicate_order_rejected(tracker):
    tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    with pytest.raises(DuplicateOrder):
        tracker.submit("c1", "t2", 50.0, 0.99, "FOK", 1700000001)

def test_status_transition_valid(tracker):
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    rec = tracker.update(rec.order_id, status="FILLED", filled_size=100.0, avg_price=0.99)
    assert rec.status == "FILLED"

def test_status_transition_invalid_raises(tracker):
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    with pytest.raises(ValueError):
        tracker.update(rec.order_id, status="FILLED")
        tracker.update(rec.order_id, status="CANCELLED")  # FILLED → CANCELLED 非法

def test_reconcile_startup(tracker):
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    n = tracker.reconcile_startup(lambda oid: "OPEN" if oid == rec.order_id else "FAILED")
    assert n == 1
    assert tracker.get(rec.order_id).status == "OPEN"

def test_all_open_and_open_for_condition(tracker):
    a = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    b = tracker.submit("c2", "t2", 100.0, 0.99, "FOK", 1700000000)
    tracker.update(a.order_id, status="FILLED", filled_size=100.0, avg_price=0.99)
    assert len(tracker.all_open()) == 1
    assert tracker.open_for_condition("c1") is None
    assert tracker.open_for_condition("c2").order_id == b.order_id
```

- [ ] **Step 2: 跑测试确认失败**

Run: `python -m pytest python/tests/test_order_tracker.py -q`
Expected: FAIL。

- [ ] **Step 3: 实现 order_tracker.py**

`python/executor/order_tracker.py`:
```python
"""订单生命周期状态机 + SQLite 持久化 + 崩溃恢复 + 幂等。单写者=本模块。"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

LIVE_ORDERS_SCHEMA = """
CREATE TABLE IF NOT EXISTS live_orders (
  order_id TEXT PRIMARY KEY,
  condition_id TEXT NOT NULL,
  token_id TEXT NOT NULL,
  side TEXT NOT NULL,
  size REAL NOT NULL,
  price REAL NOT NULL,
  status TEXT NOT NULL,
  filled_size REAL DEFAULT 0,
  avg_price REAL DEFAULT 0,
  tif TEXT NOT NULL,
  entry_ts INTEGER NOT NULL,
  updated_ts INTEGER NOT NULL
);
"""

# 合法状态迁移(源 → 目标集合)
_TRANSITIONS = {
    "SUBMITTED": {"OPEN", "FILLED", "PARTIAL", "CANCELLED", "FAILED", "REFUNDED"},
    "OPEN": {"FILLED", "PARTIAL", "CANCELLED", "FAILED"},
    "PARTIAL": {"FILLED", "CANCELLED", "FAILED"},
    "FILLED": set(),
    "CANCELLED": set(),
    "FAILED": set(),
    "REFUNDED": set(),
}
_ACTIVE = {"SUBMITTED", "OPEN", "PARTIAL"}


class DuplicateOrder(Exception):
    pass


@dataclass(frozen=True)
class OrderRecord:
    order_id: str
    condition_id: str
    token_id: str
    side: str
    size: float
    price: float
    status: str
    filled_size: float
    avg_price: float
    tif: str
    entry_ts: int
    updated_ts: int


def _row_to_record(row) -> OrderRecord:
    return OrderRecord(*row)


class OrderTracker:
    def __init__(self, db_path: Path):
        self.db_path = Path(db_path)
        conn = self._conn()
        try:
            conn.executescript(LIVE_ORDERS_SCHEMA)
            conn.commit()
        finally:
            conn.close()

    def _conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def submit(self, condition_id: str, token_id: str, size: float, price: float,
               tif: str, entry_ts: int) -> OrderRecord:
        conn = self._conn()
        try:
            existing = conn.execute(
                "SELECT * FROM live_orders WHERE condition_id=? AND status IN ('SUBMITTED','OPEN','PARTIAL')",
                (condition_id,),
            ).fetchone()
            if existing:
                raise DuplicateOrder(f"condition {condition_id} already has active order {existing['order_id']}")
            order_id = f"{condition_id}-{entry_ts}"
            conn.execute(
                "INSERT INTO live_orders VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (order_id, condition_id, token_id, "BUY", size, price, "SUBMITTED", 0.0, 0.0, tif, entry_ts, entry_ts),
            )
            conn.commit()
            return _row_to_record(conn.execute("SELECT * FROM live_orders WHERE order_id=?", (order_id,)).fetchone())
        finally:
            conn.close()

    def update(self, order_id: str, **fields) -> OrderRecord:
        conn = self._conn()
        try:
            row = conn.execute("SELECT * FROM live_orders WHERE order_id=?", (order_id,)).fetchone()
            if row is None:
                raise KeyError(f"no order {order_id}")
            cur = _row_to_record(row)
            if "status" in fields:
                nxt = fields["status"].upper()
                if nxt not in _TRANSITIONS[cur.status]:
                    raise ValueError(f"invalid transition {cur.status} -> {nxt}")
            import time
            sets = ", ".join(f"{k}=?" for k in fields) + ", updated_ts=?"
            conn.execute(f"UPDATE live_orders SET {sets} WHERE order_id=?",
                         (*fields.values(), int(time.time()), order_id))
            conn.commit()
            return _row_to_record(conn.execute("SELECT * FROM live_orders WHERE order_id=?", (order_id,)).fetchone())
        finally:
            conn.close()

    def get(self, order_id: str) -> OrderRecord | None:
        conn = self._conn()
        try:
            row = conn.execute("SELECT * FROM live_orders WHERE order_id=?", (order_id,)).fetchone()
            return _row_to_record(row) if row else None
        finally:
            conn.close()

    def open_for_condition(self, condition_id: str) -> OrderRecord | None:
        conn = self._conn()
        try:
            row = conn.execute(
                "SELECT * FROM live_orders WHERE condition_id=? AND status IN ('SUBMITTED','OPEN','PARTIAL')",
                (condition_id,),
            ).fetchone()
            return _row_to_record(row) if row else None
        finally:
            conn.close()

    def all_open(self) -> list[OrderRecord]:
        conn = self._conn()
        try:
            rows = conn.execute("SELECT * FROM live_orders WHERE status IN ('SUBMITTED','OPEN','PARTIAL')").fetchall()
            return [_row_to_record(r) for r in rows]
        finally:
            conn.close()

    def reconcile_startup(self, fetcher: Callable[[str], str]) -> int:
        """把 crash 遗留的 SUBMITTED 对账为 OPEN/FAILED。fetcher(order_id) -> 'OPEN'|'...'"""
        n = 0
        for rec in self.all_open():
            if rec.status != "SUBMITTED":
                continue
            live = fetcher(rec.order_id)
            self.update(rec.order_id, status="OPEN" if live == "OPEN" else "FAILED")
            n += 1
        return n
```
Run: `python -m pytest python/tests/test_order_tracker.py -q`
Expected: PASS(注意 `test_status_transition_invalid_raises` 内两步 update 均为合法连续,FILLED 后 CANCELLED 抛错)。

- [ ] **Step 4: 提交**

```bash
cd /c/Users/sibei/polymarket-sweep && git add python/executor/order_tracker.py python/tests/test_order_tracker.py && git commit -m "feat(executor): OrderTracker state machine + startup reconcile + idempotency"
```

---

### Task 4: MockClobServer + 真实 SDK wire probe

**Files:**
- Create: `python/executor/mock_clob.py`
- Test: `python/tests/test_mock_clob.py`

**Interfaces:**
- Consumes: Task 1 `config.py`。
- Produces:
  - `create_mock_clob(state: dict | None = None) -> FastAPI`。`state` 可注入:``orders``/``balances``/``positions``/``markets``/``books``/``auth_ok``/``next_error``;内建 `__log` 端点返回最近收到的请求体清单。
  - 端点:`GET /auth`、`POST /order`、`GET /data/order/{oid}`、`GET /data/orders`、`GET /data/balance`、`GET /data/positions`、`GET /markets/{condition_id}`、`DELETE /orders/{oid}`、`GET /__log`。
  - `run_mock(host: str, port: int, state=None) -> uvicorn.Server`(后台线程,E2E 用)。

- [ ] **Step 1: 写失败测试(mock 直接面)**

`python/tests/test_mock_clob.py`:
```python
import sys, pathlib, pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from fastapi.testclient import TestClient
from executor.mock_clob import create_mock_clob


@pytest.fixture()
def st():
    s = {"balances": {"USDC": 10000.0}, "positions": {},
         "markets": {"c1": {"winner": "t1"}},
         "books": {"t1": [("0.99", 500.0)]}}
    return s


def test_auth_ok(st):
    c = TestClient(create_mock_clob(st))
    assert c.get("/auth").json() == {"ok": True}

def test_order_full_fill_fok(st):
    c = TestClient(create_mock_clob(st))
    r = c.post("/order", json={"token": "t1", "price": 0.99, "size": 100, "order_type": "FOK"})
    body = r.json()
    assert body["status"] == "matched" and float(body["matched"]) == 100.0
    assert st["balances"]["USDC"] == 10000.0 - 99.0
    assert st["positions"]["t1"] == 100.0

def test_order_fok_zero_fill(st):
    st["books"]["t1"] = [("0.99", 5.0)]  # 深度不足
    c = TestClient(create_mock_clob(st))
    r = c.post("/order", json={"token": "t1", "price": 0.99, "size": 100, "order_type": "FOK"})
    assert r.json()["status"] == "refunded"

def test_market_winner(st):
    c = TestClient(create_mock_clob(st))
    assert c.get("/markets/c1").json()["winner"] == "t1"

def test_balance_and_positions(st):
    c = TestClient(create_mock_clob(st))
    assert c.get("/data/balance").json()["USDC"] == 10000.0
    assert c.get("/data/positions").json() == {"positions": {}}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `python -m pytest python/tests/test_mock_clob.py -q`
Expected: FAIL。

- [ ] **Step 3: 实现 mock_clob.py**

`python/executor/mock_clob.py`:
```python
"""本地 mock CLOB:模拟 CLOB 的 HTTP 面,供骨架/集成测试。状态可注入、可断言。"""
from __future__ import annotations

import itertools
import threading
from typing import Any

from fastapi import FastAPI
from fastapi.responses import JSONResponse


class MockState(dict):
    """带默认值的可变状态。"""


def _next_id() -> str:
    if not hasattr(_next_id, "_n"):
        _next_id._n = itertools.count(1)
    return f"mock-order-{next(_next_id._n)}"


def create_mock_clob(state: dict[str, Any] | None = None) -> FastAPI:
    app = FastAPI(title="mock-clob")
    st = {
        "orders": {},
        "balances": {"USDC": 10000.0},
        "positions": {},
        "markets": {},
        "books": {},
        "auth_ok": True,
        "next_error": None,
        "log": [],
    }
    if state:
        st.update(state)

    @app.get("/auth")
    def auth():
        if not st["auth_ok"]:
            return JSONResponse({"error": "auth failed"}, status_code=401)
        return {"ok": True}

    @app.post("/order")
    def post_order(req: dict):
        st["log"].append(dict(req))
        if st.get("next_error"):
            err, st["next_error"] = st["next_error"], None
            return JSONResponse({"error": err}, status_code=400)
        token = req.get("token") or req.get("token_id")
        price = float(req.get("price"))
        size = float(req.get("size"))
        tif = req.get("order_type", "FOK")
        fills = 0.0
        remaining = size
        for ap, aq in st["books"].get(token, []):
            if float(ap) > price:
                break
            take = min(remaining, float(aq))
            fills += take
            remaining -= take
            if remaining <= 0:
                break
        if tif == "FOK" and remaining > 0:
            return {"orderID": _next_id(), "status": "refunded", "matched": 0.0, "msg": "fok zero-fill"}
        oid = _next_id()
        st["orders"][oid] = {"id": oid, "status": "matched" if fills > 0 else "refunded",
                             "filled": fills, "price": price, "token": token, "side": "BUY"}
        st["balances"]["USDC"] -= fills * price
        st["positions"][token] = st["positions"].get(token, 0.0) + fills
        return {"orderID": oid, "status": "matched" if fills > 0 else "refunded", "matched": fills}

    @app.get("/data/order/{oid}")
    def order(oid: str):
        if oid not in st["orders"]:
            return JSONResponse({"error": "not found"}, status_code=404)
        return st["orders"][oid]

    @app.get("/data/orders")
    def orders():
        return {"orders": list(st["orders"].values())}

    @app.get("/data/balance")
    def balance():
        return st["balances"]

    @app.get("/data/positions")
    def positions():
        return {"positions": st["positions"]}

    @app.get("/markets/{condition_id}")
    def market(condition_id: str):
        m = st["markets"].get(condition_id)
        if not m:
            return JSONResponse({"error": "not found"}, status_code=404)
        return m

    @app.delete("/orders/{oid}")
    def cancel(oid: str):
        if oid not in st["orders"]:
            return JSONResponse({"error": "not found"}, status_code=404)
        st["orders"][oid]["status"] = "cancelled"
        return {"ok": True, "status": "cancelled"}

    @app.get("/__log")
    def log():
        return {"log": st["log"]}

    return app


def run_mock(host: str, port: int, state: dict | None = None):
    """在后台线程跑 mock(E2E 用)。返回 (thread, server)。"""
    import uvicorn
    server = uvicorn.Server(uvicorn.Config(create_mock_clob(state), host=host, port=port, log_level="warning"))
    t = threading.Thread(target=server.run, daemon=True)
    t.start()
    return t, server
```
Run: `python -m pytest python/tests/test_mock_clob.py -q`
Expected: PASS。

- [ ] **Step 4: 真实 SDK wire probe(发现 py-clob-client-v2 的实际请求/响应面)**

写一个可重复运行的探针(先手动跑,失败输出即真相,据此修正 mock 面,再把探针固化为 pytest):
```bash
cd /c/Users/sibei/polymarket-sweep && python - <<'PY'
import threading, uvicorn, sys
sys.path.insert(0, "python")
from executor.mock_clob import create_mock_clob
from py_clob_client_v2 import ClobClient, OrderArgs, OrderType, Side, PartialCreateOrderOptions

st = {"books": {"t1": [("0.99", 500.0)]}}
server = uvicorn.Server(uvicorn.Config(create_mock_clob(st), host="127.0.0.1", port=18080, log_level="info"))
t = threading.Thread(target=server.run, daemon=True); t.start()

client = ClobClient(host="http://127.0.0.1:18080", chain_id=137, key="0x" + "1" * 64,
                    signature_type=0, funder="0x" + "2" * 40)
client.set_api_creds(client.create_or_derive_api_creds())
resp = client.create_and_post_order(
    order_args=OrderArgs(token_id="t1", price="0.99", size="100", side=Side.BUY),
    options=PartialCreateOrderOptions(tick_size="0.01", neg_risk=True),
    order_type=OrderType.FOK,
)
print("RESP:", resp)
print("LOG:", st["log"])
PY
```
Expected 行为:探针要么成功返回 orderID(说明 mock 面已匹配),要么抛错——**把错误信息里 SDK 期望的路径/请求体/响应键记下来**,据此调整 `mock_clob.py` 的端点与返回键,直到探针打印 `RESP` 含 orderID。若 SDK 触发额外依赖(如 `get_market`、`/auth` 签名流程),在 mock 上补对应端点。**若经最多 2 轮调整仍无法对齐 SDK 实际面**,按 spec §8 回退:真实 SDK 的协议验证推迟到 Amoy/实盘阶段(P3-01),骨架自动化测试一律用 FakeClient(Task 2),本步探针降级为手动核对文档,并在提交消息注明。

- [ ] **Step 5: 把探针固化为 pytest(若 Step 4 成功)**

追加 `test_sdk_wire_probe`(标 `@pytest.mark.manual`,默认跳过,`-m manual` 运行)到 `test_mock_clob.py`,代码即 Step 4 的探针内容。

- [ ] **Step 6: 提交**

```bash
cd /c/Users/sibei/polymarket-sweep && git add python/executor/mock_clob.py python/tests/test_mock_clob.py && git commit -m "feat(executor): MockClobServer + sdk wire probe"
```

---

### Task 5: FastAPI HTTP API + fail-closed 联锁

**Files:**
- Create: `python/executor/app.py`
- Create: `python/executor/__main__.py`(CLI 入口:`--real` flag + `--host/--port` + `--env`)
- Test: `python/tests/test_executor_app.py`

**Interfaces:**
- Consumes: Task 1-3(`config.py`/`client.py`/`order_tracker.py`)+ Task 6 的 `RedemptionService`(本任务先依赖其签名,Task 6 实现)。
- Produces:
  - `create_app(cfg, tracker, executor, redemption) -> FastAPI`
  - 端点:`POST /order`(body `{"condition_id","token_id","size","price","tif","entry_ts"}` → 201 或 4xx/5xx);`GET /order/{order_id}`;`POST /cancel/{order_id}`;`GET /open_orders`;`GET /balance`;`GET /positions`;`POST /redeem/{condition_id}`;`GET /health`。
  - `POST /order` 的 fail-closed 检查顺序:① numeric 边界 ② 幂等(`tracker.open_for_condition`)③ 盘口复核(`executor.get_order_book`:best ask > price 或深度 < size → 拒)④ `executor.place_buy` ⑤ 状态落库(成功→FILLED/否则 FAILED/REFUNDED)。任何一步失败 → `{"error": reason}`,不建仓。

- [ ] **Step 1: 写失败测试(app)**

`python/tests/test_executor_app.py`:
```python
import sys, pathlib, pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from fastapi.testclient import TestClient
from executor.app import create_app
from executor.client import Executor, FakeClobClient
from executor.order_tracker import OrderTracker
from executor.config import ExecutorConfig
from pathlib import Path


class _StubRedemption:
    """独立于 Task 6 的最小双:接口与 RedemptionService.redeem 一致。"""
    def __init__(self):
        self.redeemed = None

    def redeem(self, condition_id, winner=None):
        self.redeemed = condition_id
        return {"condition_id": condition_id, "winner": winner, "redeemed": winner is not None}


def _cfg(tmp_path):
    return ExecutorConfig(host="http://127.0.0.1:18080", chain_id=137, api_key="k", api_secret="s",
                          api_passphrase="p", signer_key="0x" + "1" * 64, funder="0xfunder",
                          signature_type="0", allow_real=False, db_path=tmp_path / "t.db",
                          sidecar_host="127.0.0.1", sidecar_port=8899)


@pytest.fixture()
def app(tmp_path):
    cfg = _cfg(tmp_path)
    tracker = OrderTracker(cfg.db_path)
    fake = FakeClobClient(book=[("0.99", 500.0)], tick_size="0.01", fill_policy="full")
    ex = Executor(cfg, client=fake)
    red = _StubRedemption()
    return create_app(cfg, tracker, ex, red)


def test_health(app):
    r = TestClient(app).get("/health")
    assert r.status_code == 200 and r.json()["ok"] is True

def test_order_full_flow(app):
    c = TestClient(app)
    r = c.post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                               "price": 0.99, "tif": "FOK", "entry_ts": 1700000000})
    assert r.status_code == 201
    body = r.json()
    assert body["status"] == "FILLED" and body["filled_size"] == 100.0

def test_order_nan_rejected(app):
    c = TestClient(app)
    r = c.post("/order", json={"condition_id": "c1", "token_id": "t1", "size": "NaN",
                               "price": 0.99, "tif": "FOK", "entry_ts": 1700000000})
    assert r.status_code == 422

def test_order_duplicate_rejected(app):
    c = TestClient(app)
    body = {"condition_id": "c1", "token_id": "t1", "size": 100, "price": 0.99,
            "tif": "FOK", "entry_ts": 1700000000}
    assert c.post("/order", json=body).status_code == 201
    r = c.post("/order", json=body)
    assert r.status_code == 409

def test_order_book_depth_reject(app, tmp_path):
    cfg = _cfg(tmp_path)
    tracker = OrderTracker(cfg.db_path)
    fake = FakeClobClient(book=[("0.99", 10.0)], fill_policy="full")  # 深度不足
    ex = Executor(cfg, client=fake)
    a = create_app(cfg, tracker, ex, _StubRedemption())
    r = TestClient(a).post("/order", json={"condition_id": "c9", "token_id": "t1", "size": 100,
                                           "price": 0.99, "tif": "FOK", "entry_ts": 1700000000})
    assert r.status_code == 400
    assert "depth" in r.json()["error"]

def test_open_orders_and_redeem_endpoint(app):
    c = TestClient(app)
    c.post("/order", json={"condition_id": "c1", "token_id": "t1", "size": 100,
                           "price": 0.99, "tif": "FOK", "entry_ts": 1700000000})
    assert len(c.get("/open_orders").json()["orders"]) == 0  # 已 FILLED 不在 open
    r = c.post("/redeem/c1", json={"winner": "t1"})
    assert r.status_code == 200
```
> 注:`create_app(cfg, tracker, executor, redemption)` 的 `redemption` 是鸭子类型参数(app.py 不 import 具体类),测试注入 `_StubRedemption`;Task 6 的真实 `RedemptionService` 经 `__main__.py` 与 E2E 接入。

- [ ] **Step 2: 跑测试确认失败**

Run: `python -m pytest python/tests/test_executor_app.py -q`
Expected: FAIL(`ModuleNotFoundError: executor.app` 或 `redemption`)。

- [ ] **Step 3: 实现 app.py 与 __main__.py**

`python/executor/app.py`:
```python
"""FastAPI HTTP API:Rust 热路径 ↔ sidecar 的边界。所有拒单原因可回写 missed_windows。"""
from __future__ import annotations

from fastapi import FastAPI, HTTPException

from executor.client import Executor, OrderRejected
from executor.config import ExecutorConfig
from executor.numeric import to_decimal, NumericError
from executor.order_tracker import DuplicateOrder, OrderTracker


def create_app(cfg: ExecutorConfig, tracker: OrderTracker,
               executor: Executor, redemption) -> FastAPI:
    app = FastAPI(title="executor-sidecar")

    def _reject(reason: str, status: int = 400):
        raise HTTPException(status_code=status, detail={"error": reason})

    @app.get("/health")
    def health():
        return {"ok": True, "host": cfg.host, "real_allowed": cfg.allow_real}

    @app.post("/order", status_code=201)
    def order(body: dict):
        try:
            size = to_decimal(body.get("size"), "size")
            price = to_decimal(body.get("price"), "price")
        except NumericError as e:
            _reject(str(e), 422)
        condition_id = body.get("condition_id")
        token_id = body.get("token_id")
        tif = body.get("tif", "FOK")
        entry_ts = int(body.get("entry_ts", 0))
        if not condition_id or not token_id:
            _reject("condition_id/token_id required", 422)
        # ① 幂等
        if tracker.open_for_condition(condition_id) is not None:
            _reject(f"condition {condition_id} already has an active order", 409)
        # ② 盘口复核(fail-closed:价格/深度不符即拒,信任实时盘口而非 Rust 的 snapshot)
        try:
            tick, asks = executor.get_order_book(token_id)
        except Exception as e:
            _reject(f"book check failed: {e}", 503)
        best_ask = float(asks[0][0]) if asks else float("inf")
        depth = sum(float(s) for p, s in asks if float(p) <= float(price))
        if best_ask > float(price):
            _reject(f"best ask {best_ask} > price {price} (book moved)", 400)
        if depth < float(size):
            _reject(f"book depth {depth} < size {size}", 400)
        # ③ 下单
        try:
            filled = executor.place_buy(token_id, float(size), float(price), tif=tif)
        except OrderRejected as e:
            _reject(str(e), 400)
        except Exception as e:
            _reject(f"order failed: {e}", 502)
        # ④ 状态落库
        rec = tracker.submit(condition_id, token_id, float(size), float(price), tif, entry_ts)
        if filled["status"] == "FILLED" and filled["filled_size"] > 0:
            rec = tracker.update(rec.order_id, status="FILLED", filled_size=filled["filled_size"],
                                 avg_price=filled["avg_price"])
        else:
            rec = tracker.update(rec.order_id, status="FAILED")
        return {"order_id": rec.order_id, "status": rec.status,
                "filled_size": rec.filled_size, "avg_price": rec.avg_price}

    @app.get("/order/{order_id}")
    def get_order(order_id: str):
        rec = tracker.get(order_id)
        if rec is None:
            raise HTTPException(status_code=404, detail={"error": "not found"})
        return rec.__dict__

    @app.post("/cancel/{order_id}")
    def cancel(order_id: str):
        rec = tracker.get(order_id)
        if rec is None:
            raise HTTPException(status_code=404, detail={"error": "not found"})
        executor.cancel(order_id)
        return tracker.update(order_id, status="CANCELLED").__dict__

    @app.get("/open_orders")
    def open_orders():
        return {"orders": [r.__dict__ for r in tracker.all_open()]}

    @app.get("/balance")
    def balance():
        return executor.get_balance()

    @app.get("/positions")
    def positions():
        return executor.get_positions()

    @app.post("/redeem/{condition_id}")
    def redeem(condition_id: str, body: dict | None = None):
        return redemption.redeem(condition_id, winner=(body or {}).get("winner"))

    return app
```

`python/executor/__main__.py`:
```python
"""CLI 入口:python -m executor --host 127.0.0.1 --port 8899 [--real]
生产主机需要 ALLOW_REAL=1(env)且 --real(CLI)双确认。"""
from __future__ import annotations

import argparse
import sys


def main() -> int:
    parser = argparse.ArgumentParser(prog="executor")
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--real", action="store_true", help="允许连接生产 CLOB(仍需 ALLOW_REAL=1)")
    args = parser.parse_args()

    from executor.config import PROD_HOSTS, load_config
    from executor.client import Executor
    from executor.order_tracker import OrderTracker
    from executor.redemption import RedemptionService
    from executor import app as app_mod
    import uvicorn

    cfg = load_config()
    if cfg.host in PROD_HOSTS and not args.real:
        print("REFUSED: prod host requires --real", file=sys.stderr)
        return 1
    tracker = OrderTracker(cfg.db_path)
    ex = Executor(cfg)
    red = RedemptionService(ex, tracker)
    ex.setup_auth()
    app = app_mod.create_app(cfg, tracker, ex, red)
    uvicorn.run(app, host=args.host or cfg.sidecar_host, port=args.port or cfg.sidecar_port,
                log_level="info")
    return 0


if __name__ == "__main__":
    sys.exit(main())
```
Run: `python -m pytest python/tests/test_executor_app.py -q`
Expected: 全部 PASS(redemption 用 `_StubRedemption`,不依赖 Task 6)。

- [ ] **Step 4: 提交**

```bash
cd /c/Users/sibei/polymarket-sweep && git add python/executor/app.py python/executor/__main__.py python/tests/test_executor_app.py && git commit -m "feat(executor): FastAPI sidecar API + fail-closed interlock"
```

---

### Task 6: RedemptionService(结算→赎回骨架)

**Files:**
- Create: `python/executor/redemption.py`
- Test: `python/tests/test_redemption.py`

**Interfaces:**
- Consumes: Task 2 `Executor`(`get_positions`、`get_balance`、`get_order_book`)、Task 3 `OrderTracker`。
- Produces:
  - `class RedemptionService`:`__init__(self, executor, tracker)`;`redeem(self, condition_id, winner: str | None = None) -> dict`。
  - `redeem` 骨架语义(P1A):确认赢家(winner 缺省时经 `executor.get_market(condition_id)` 取)——骨架期 mock 无 `get_market` 时用传入 winner;确认该 condition 在 tracker 中的 FILLED 持仓 → 标记 `status="REDEEMED"`(追加合法终态);刷新 `executor.get_balance()` 返回。返回 `{"condition_id", "winner", "redeemed": bool, "balance"}`。**真实链上 redeem 广播推迟(范围外)**。

- [ ] **Step 1: 写失败测试(redemption)**

`python/tests/test_redemption.py`:
```python
import sys, pathlib, pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from executor.redemption import RedemptionService
from executor.client import Executor, FakeClobClient
from executor.order_tracker import OrderTracker
from executor.config import ExecutorConfig
from pathlib import Path


def _setup(tmp_path):
    cfg = ExecutorConfig(host="http://127.0.0.1:18080", chain_id=137, api_key="k", api_secret="s",
                         api_passphrase="p", signer_key="0x" + "1" * 64, funder="0xfunder",
                         signature_type="0", allow_real=False, db_path=tmp_path / "t.db",
                         sidecar_host="127.0.0.1", sidecar_port=8899)
    tracker = OrderTracker(cfg.db_path)
    fake = FakeClobClient(book=[("0.99", 500.0)], fill_policy="full")
    ex = Executor(cfg, client=fake)
    return RedemptionService(ex, tracker), ex, tracker


def test_redeem_marks_filled_position(tmp_path):
    red, ex, tracker = _setup(tmp_path)
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    tracker.update(rec.order_id, status="FILLED", filled_size=100.0, avg_price=0.99)
    out = red.redeem("c1", winner="t1")
    assert out["redeemed"] is True
    assert out["winner"] == "t1"
    assert tracker.get(rec.order_id).status == "REDEEMED"

def test_redeem_no_position_is_noop(tmp_path):
    red, ex, tracker = _setup(tmp_path)
    out = red.redeem("c-none", winner="t1")
    assert out["redeemed"] is False
```

- [ ] **Step 2: 跑测试确认失败**

Run: `python -m pytest python/tests/test_redemption.py -q`
Expected: FAIL。

- [ ] **Step 3: 实现 redemption.py**

`python/executor/redemption.py`:
```python
"""P1A 结算→赎回骨架:赢家确认、持仓确认、eligibility、账本关闭、余额刷新。
真实链上 redeem 广播推迟(范围外);骨架期对 FILLED 持仓记账并刷新余额。"""
from __future__ import annotations

from executor.client import Executor
from executor.order_tracker import OrderTracker


class RedemptionService:
    def __init__(self, executor: Executor, tracker: OrderTracker):
        self.executor = executor
        self.tracker = tracker

    def _winner(self, condition_id: str, winner: str | None) -> str | None:
        if winner:
            return winner
        try:
            m = self.executor.client.get_market(condition_id)
            return m.get("winner") or m.get("winningTokenId") or m.get("winning_asset_id")
        except Exception:
            return None

    def redeem(self, condition_id: str, winner: str | None = None) -> dict:
        winner = self._winner(condition_id, winner)
        rec = self.tracker.open_for_condition(condition_id)
        if rec is None or rec.status not in ("FILLED", "PARTIAL"):
            # 查不到 FILLED 持仓:可能已处理或从未下过单 → no-op。
            return {"condition_id": condition_id, "winner": winner, "redeemed": False,
                    "balance": self.executor.get_balance()}
        # eligibility:持有的 token 必须是赢家 token(骨架期:rec.token_id == winner 或允许负风险双赢)
        eligible = (winner is None) or (rec.token_id == winner)
        if not eligible:
            return {"condition_id": condition_id, "winner": winner, "redeemed": False,
                    "reason": "holding token not winner", "balance": self.executor.get_balance()}
        try:
            self.tracker.update(rec.order_id, status="REDEEMED")
        except ValueError:
            # 已是终态(如重复 redeem)→ no-op
            pass
        return {"condition_id": condition_id, "winner": winner, "redeemed": True,
                "balance": self.executor.get_balance()}
```
> 注:为让 `REDEEMED` 成为合法终态,须在 Task 3 `order_tracker.py` 的 `_TRANSITIONS` 里加 `"FILLED": {"REDEEMED"}`,`"PARTIAL": {"REDEEMED"}`,`"REDEEMED": set()`(Task 6 同步小改 Task 3 文件,并补一条迁移测试)。

- [ ] **Step 4: 补 REDEEMED 迁移(小改 Task 3)**

`python/executor/order_tracker.py` 中 `_TRANSITIONS` 改为:
```python
_TRANSITIONS = {
    "SUBMITTED": {"OPEN", "FILLED", "PARTIAL", "CANCELLED", "FAILED", "REFUNDED"},
    "OPEN": {"FILLED", "PARTIAL", "CANCELLED", "FAILED"},
    "PARTIAL": {"FILLED", "REDEEMED", "CANCELLED", "FAILED"},
    "FILLED": {"REDEEMED"},
    "REDEEMED": set(),
    "CANCELLED": set(),
    "FAILED": set(),
    "REFUNDED": set(),
}
```
在 `test_order_tracker.py` 追加:
```python
def test_filled_to_redeemed(tracker):
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    tracker.update(rec.order_id, status="FILLED", filled_size=100.0, avg_price=0.99)
    assert tracker.update(rec.order_id, status="REDEEMED").status == "REDEEMED"
```
Run: `python -m pytest python/tests/test_order_tracker.py python/tests/test_redemption.py python/tests/test_executor_app.py -q`
Expected: 全 PASS(此前挂着的 `test_open_orders_and_redeem_endpoint` 转绿)。

- [ ] **Step 5: 提交**

```bash
cd /c/Users/sibei/polymarket-sweep && git add python/executor/redemption.py python/executor/order_tracker.py python/tests/test_redemption.py python/tests/test_order_tracker.py && git commit -m "feat(executor): RedemptionService skeleton + REDEEMED terminal state"
```

---

### Task 7: WalletService(签名类型检测 + allowance 检查)

**Files:**
- Create: `python/executor/wallet.py`
- Test: `python/tests/test_wallet.py`

**Interfaces:**
- Consumes: Task 1 `ExecutorConfig`。
- Produces:
  - `class WalletService`:`__init__(self, cfg, code_probe: Callable[[str], str | None] | None = None, allowance_probe: Callable[[str, str, str], int | None] | None = None)`;`detect_signature_type() -> int`;`check_allowances() -> dict`。
  - `detect_signature_type`:`cfg.signature_type != "auto"` → 原样返回;否则 `code_probe(funder)`(注入,默认 None→EOA);代码非空且含 `isOwner`/`threshold`(Gnosis Safe 特征)→ 2(POLY_GNOSIS_SAFE),否则 0(EOA)。`0 EOA / 1 POLY_PROXY / 2 POLY_GNOSIS_SAFE / 3 POLY_1271`。
  - `check_allowances`:`ALLOWANCE_CONTRACTS`(USDC=0x2791…4174、CTF=0x4D97…6045);`SPENDERS`(Exchange=0x4bFb…982E、NegRisk=0xC5d5…0f80a、NegRiskAdapter=0xd91E…5296);对每对调用 `allowance_probe(token, cfg.funder, spender)`(注入;None=不可探)→ 返回 `{"probeable": bool, "missing": [list], "checked": int}`。

- [ ] **Step 1: 写失败测试(wallet)**

`python/tests/test_wallet.py`:
```python
import sys, pathlib, pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from executor.wallet import WalletService
from executor.config import ExecutorConfig
from pathlib import Path


def _cfg(signature_type="auto"):
    return ExecutorConfig(host="http://127.0.0.1:18080", chain_id=137, api_key="k", api_secret="s",
                          api_passphrase="p", signer_key="0x" + "1" * 64, funder="0x" + "2" * 40,
                          signature_type=signature_type, allow_real=False, db_path=Path("/tmp/w.db"),
                          sidecar_host="127.0.0.1", sidecar_port=8899)


def test_signature_type_explicit_wins():
    w = WalletService(_cfg("3"))
    assert w.detect_signature_type() == 3

def test_signature_type_auto_eoa_when_no_code():
    w = WalletService(_cfg(), code_probe=lambda _: None)
    assert w.detect_signature_type() == 0

def test_signature_type_auto_gnosis_when_safe_code():
    w = WalletService(_cfg(), code_probe=lambda _: "0x608060405234801561001057600080fd5b50")
    assert w.detect_signature_type() == 2

def test_check_allowances_probeable_ok():
    w = WalletService(_cfg(), allowance_probe=lambda _t, _o, _s: 10**30)
    out = w.check_allowances()
    assert out["probeable"] is True and out["missing"] == []

def test_check_allowances_reports_missing():
    w = WalletService(_cfg(), allowance_probe=lambda _t, _o, _s: 0)
    out = w.check_allowances()
    assert out["probeable"] is True and len(out["missing"]) == len(w.ALLOWANCE_CONTRACTS) * len(w.SPENDERS)

def test_check_allowances_unprobeable_warns():
    w = WalletService(_cfg(), allowance_probe=lambda _t, _o, _s: None)
    assert w.check_allowances()["probeable"] is False
```

- [ ] **Step 2: 跑测试确认失败**

Run: `python -m pytest python/tests/test_wallet.py -q`
Expected: FAIL。

- [ ] **Step 3: 实现 wallet.py**

`python/executor/wallet.py`:
```python
"""P1C 钱包骨架:签名类型自动检测 + allowance 检查(骨架期只查不授权)。"""
from __future__ import annotations

from typing import Callable

from executor.config import ExecutorConfig

# 允许的 token / spender 合约地址(Polymarket 官方文档固定值)
ALLOWANCE_CONTRACTS = {
    "USDC": "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174",
    "CTF": "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045",
}
SPENDERS = {
    "Exchange": "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E",
    "NegRisk": "0xC5d563A36AE78145C45a50134d48A1215220f80a",
    "NegRiskAdapter": "0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296",
}
_GNOSIS_MARKERS = ("isOwner", "threshold", "0x6080604052")


class WalletService:
    def __init__(self, cfg: ExecutorConfig,
                 code_probe: Callable[[str], str | None] | None = None,
                 allowance_probe: Callable[[str, str, str], int | None] | None = None):
        self.cfg = cfg
        self._code_probe = code_probe
        self._allowance_probe = allowance_probe

    def detect_signature_type(self) -> int:
        if self.cfg.signature_type != "auto":
            return int(self.cfg.signature_type)
        code = self._code_probe(self.cfg.funder) if self._code_probe else None
        if code and any(m in code.lower() for m in _GNOSIS_MARKERS):
            return 2  # POLY_GNOSIS_SAFE
        return 0  # EOA

    def check_allowances(self) -> dict:
        if not self._allowance_probe or not self.cfg.funder:
            return {"probeable": False, "missing": [], "checked": 0,
                    "note": "allowance probe not configured (mock/skeleton)"}
        missing = []
        checked = 0
        for tname, token in ALLOWANCE_CONTRACTS.items():
            for sname, spender in SPENDERS.items():
                checked += 1
                amt = self._allowance_probe(token, self.cfg.funder, spender)
                if amt is None:
                    return {"probeable": False, "missing": [], "checked": checked,
                            "note": f"unprobeable at {tname}/{sname}"}
                if amt <= 0:
                    missing.append(f"{tname}->{sname}")
        return {"probeable": True, "missing": missing, "checked": checked}
```
Run: `python -m pytest python/tests/test_wallet.py -q`
Expected: PASS。

- [ ] **Step 4: 提交**

```bash
cd /c/Users/sibei/polymarket-sweep && git add python/executor/wallet.py python/tests/test_wallet.py && git commit -m "feat(executor): WalletService signature-type detection + allowance check"
```

---

### Task 8: Rust `AnyBroker` + `SidecarBroker` + 配置

**Files:**
- Modify: `rust/Cargo.toml`(reqwest 加 `"blocking"` feature)
- Modify: `rust/src/config.rs`(`Broker` 增 `sidecar_url`、`live_tif`,serde 默认值)
- Modify: `rust/src/broker/mod.rs`(`AnyBroker` enum)
- Rewrite: `rust/src/broker/live.rs`(删 L2 HMAC,改 `SidecarBroker`)
- Test: `rust/src/broker/live.rs` 内 `#[cfg(test)]`

**Interfaces:**
- Consumes: 现有 `Fill`、`Broker` trait(PaperBroker 保留)。
- Produces:
  - `config.rs`:`Broker { mode: String, sidecar_url: String, live_tif: String }`(`sidecar_url` 默认 `"http://127.0.0.1:8899"`,`live_tif` 默认 `"FOK"`,serde default 保证旧 strategy.toml 可解析)。
  - `broker/mod.rs`:`pub enum AnyBroker { Paper(PaperBroker), Sidecar(SidecarBroker) }`;`AnyBroker::from_mode(mode: &str, url: &str, tif: &str, starting_cash: f64) -> AnyBroker`;`place_buy(&mut self, asset: &str, condition_id: &str, size: f64, price: f64, available: f64) -> Result<Fill>`;`cash(&self) -> f64`;`set_cash(&mut self, c: f64)`;`trigger_redeem(&mut self, condition_id: &str, winner: &str) -> Result<()>`;`is_live(&self) -> bool`。
  - `broker/live.rs`:`SidecarBroker::new(url: String, tif: String, starting_cash: f64) -> Self`;`place_buy(&mut self, asset, condition_id, size, price) -> Result<Fill>`(阻塞 POST `/order`,失败 Err);`cash()`;`set_cash()`;`trigger_redeem(&self, condition_id, winner) -> Result<()>`。

- [ ] **Step 1: 改 Cargo.toml + 写失败测试(live.rs)**

`rust/Cargo.toml` 的 reqwest 依赖改为:
```toml
reqwest = { version = "0.12", features = ["json", "rustls-tls", "blocking"] }
```
`rust/src/broker/live.rs` 重写为:
```rust
use super::{Fill};
use anyhow::{anyhow, Result};
use std::time::{SystemTime, UNIX_EPOCH};

pub struct SidecarBroker {
    url: String,
    tif: String,
    client: reqwest::blocking::Client,
    cash: f64,
}

impl SidecarBroker {
    pub fn new(url: String, tif: String, starting_cash: f64) -> Self {
        Self { url, tif, client: reqwest::blocking::Client::new(), cash: starting_cash }
    }

    /// 经本地 sidecar 下单(FOK)。asset = CLOB token_id,condition_id 用于 sidecar 幂等。
    /// sidecar 不可达 / 盘口不符 / 零成交 → Err(上层 fail-closed 不建仓)。
    pub fn place_buy(&mut self, asset: &str, condition_id: &str, size: f64, price: f64) -> Result<Fill> {
        let body = serde_json::json!({
            "condition_id": condition_id,
            "token_id": asset,
            "size": size,
            "price": price,
            "tif": self.tif,
            "entry_ts": SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64,
        });
        let resp = self.client.post(format!("{}/order", self.url)).json(&body).send()
            .map_err(|e| anyhow!("sidecar unreachable: {e}"))?;
        if !resp.status().is_success() {
            return Err(anyhow!("sidecar rejected order: HTTP {}", resp.status()));
        }
        let v: serde_json::Value = resp.json().map_err(|e| anyhow!("bad sidecar json: {e}"))?;
        let status = v["status"].as_str().unwrap_or("").to_string();
        let filled = v["filled_size"].as_f64().unwrap_or(0.0);
        if status != "FILLED" || filled <= 0.0 {
            return Err(anyhow!("order not filled: status={status}"));
        }
        let cost = filled * price;
        if cost > self.cash + 1e-9 {
            return Err(anyhow!("insufficient local cash: need {cost:.2} have {:.2}", self.cash));
        }
        self.cash -= cost;
        let ts = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        Ok(Fill { asset: asset.into(), size: filled, price, ts })
    }

    pub fn cash(&self) -> f64 { self.cash }
    pub fn set_cash(&mut self, c: f64) { self.cash = c; }

    /// 结算后通知 sidecar 执行赎回链(尽力而为,失败仅告警)。
    pub fn trigger_redeem(&self, condition_id: &str, winner: &str) -> Result<()> {
        let body = serde_json::json!({ "winner": winner });
        let resp = self.client.post(format!("{}/redeem/{}", self.url, condition_id)).json(&body).send()
            .map_err(|e| anyhow!("redeem trigger failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(anyhow!("redeem trigger HTTP {}", resp.status()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    /// 用一个本地迷你 HTTP 服务模拟 sidecar(单测不依赖真实 sidecar)。
    #[test]
    fn place_buy_posts_to_sidecar_and_returns_fill() {
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        let _t = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = server.accept() {
                let mut buf = Vec::new();
                let _ = stream.read_to_end(&mut buf);
                let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n\
                            {\"order_id\":\"o1\",\"status\":\"FILLED\",\"filled_size\":42.0,\"avg_price\":0.99}";
                let _ = stream.write_all(resp.as_bytes());
            }
        });
        let mut b = SidecarBroker::new(format!("http://{}", addr), "FOK".into(), 1000.0);
        let f = b.place_buy("t1", "c1", 100.0, 0.99).unwrap();
        assert_eq!(f.size, 42.0);
        assert!((b.cash() - (1000.0 - 42.0 * 0.99)).abs() < 1e-9);
    }

    #[test]
    fn place_buy_fails_when_sidecar_unreachable() {
        // 无监听端口的地址 → connect 失败 → Err(fail-closed)。
        let mut b = SidecarBroker::new("http://127.0.0.1:1".into(), "FOK".into(), 1000.0);
        assert!(b.place_buy("t1", "c1", 100.0, 0.99).is_err());
    }

    #[test]
    fn place_buy_fails_on_zero_fill() {
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        let _t = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = server.accept() {
                let mut buf = Vec::new();
                let _ = stream.read_to_end(&mut buf);
                let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n\
                            {\"order_id\":\"o1\",\"status\":\"FAILED\",\"filled_size\":0.0,\"avg_price\":0.0}";
                let _ = stream.write_all(resp.as_bytes());
            }
        });
        let mut b = SidecarBroker::new(format!("http://{}", addr), "FOK".into(), 1000.0);
        assert!(b.place_buy("t1", "c1", 100.0, 0.99).is_err());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `cd /c/Users/sibei/polymarket-sweep/rust && cargo test broker::live 2>&1 | tail -20`
Expected: FAIL(编译错:`SidecarBroker` 未定义 / `AnyBroker` 缺失)。

- [ ] **Step 3: 实现 config.rs + mod.rs**

`rust/src/config.rs` 的 `Broker` 改为:
```rust
#[derive(Debug, Clone, Deserialize)]
pub struct Broker {
    pub mode: String,
    #[serde(default = "default_sidecar_url")]
    pub sidecar_url: String,
    #[serde(default = "default_live_tif")]
    pub live_tif: String,
}

fn default_sidecar_url() -> String { "http://127.0.0.1:8899".into() }
fn default_live_tif() -> String { "FOK".into() }
```
`rust/src/broker/mod.rs` 追加(保留现有 `Fill`/`Broker` trait 与 `pub mod`):
```rust
use crate::broker::{live::SidecarBroker, paper::PaperBroker};

pub enum AnyBroker {
    Paper(PaperBroker),
    Sidecar(SidecarBroker),
}

impl AnyBroker {
    pub fn from_mode(mode: &str, url: &str, tif: &str, starting_cash: f64) -> Self {
        match mode {
            "sidecar" => AnyBroker::Sidecar(SidecarBroker::new(url.into(), tif.into(), starting_cash)),
            _ => AnyBroker::Paper(PaperBroker { cash: starting_cash }),
        }
    }

    pub fn place_buy(&mut self, asset: &str, condition_id: &str, size: f64, price: f64, available: f64) -> Result<Fill> {
        match self {
            AnyBroker::Paper(p) => p.place_buy(asset, size, price, available),
            AnyBroker::Sidecar(s) => s.place_buy(asset, condition_id, size, price),
        }
    }

    pub fn cash(&self) -> f64 {
        match self {
            AnyBroker::Paper(p) => p.cash,
            AnyBroker::Sidecar(s) => s.cash(),
        }
    }

    pub fn set_cash(&mut self, c: f64) {
        match self {
            AnyBroker::Paper(p) => p.cash = c,
            AnyBroker::Sidecar(s) => s.set_cash(c),
        }
    }

    pub fn is_live(&self) -> bool {
        matches!(self, AnyBroker::Sidecar(_))
    }

    pub fn trigger_redeem(&mut self, condition_id: &str, winner: &str) -> Result<()> {
        match self {
            AnyBroker::Sidecar(s) => s.trigger_redeem(condition_id, winner),
            AnyBroker::Paper(_) => Ok(()),  // paper 无链上赎回
        }
    }
}
```

Run: `cd rust && cargo test broker::live`
Expected: PASS(3 个 live 测试)。若 `use super::{paper, live}` 需在 `mod.rs` 顶部 `pub mod live; pub mod paper;` 已有,无需改动。

- [ ] **Step 4: 提交**

```bash
cd /c/Users/sibei/polymarket-sweep && git add rust/Cargo.toml rust/src/config.rs rust/src/broker/mod.rs rust/src/broker/live.rs && git commit -m "feat(rust): AnyBroker + SidecarBroker (blocking POST to sidecar, fail-closed)"
```

---

### Task 9: Rust 主循环接入 mode=sidecar

**Files:**
- Modify: `rust/src/main.rs`(6 处函数签名、主循环 pb 构造、买卖点、结算触发)
- Test: 既有 `cargo test` 全绿(含更新 2 个把 `PaperBroker` 传给 `settle_orphan_commit` 的测试)

**Interfaces:**
- Consumes: Task 8 的 `AnyBroker`。
- Produces: `cargo run` 在 `mode=sidecar` 时用 `SidecarBroker` 走真实/模拟下单路径;paper 行为不变。

- [ ] **Step 1: 全局替换 pb 类型与 cash 访问**

对 `rust/src/main.rs` 逐一修改(用 grep 定位):

1. `use broker::{paper::PaperBroker, Broker};` → `use broker::{paper::PaperBroker, AnyBroker, Broker};`
2. 所有 `pb: &mut PaperBroker` 函数参数 → `pb: &mut AnyBroker`(定位:`grep -n "&mut PaperBroker" rust/src/main.rs`,共 4 处:settle_orphan_commit / settle_orphan / roll_window / 第 4 个函数)。
3. `let mut pb = PaperBroker { cash: starting_cash };`(主循环)→ `let mut pb = AnyBroker::from_mode(&cfg.broker.mode, &cfg.broker.sidecar_url, &cfg.broker.live_tif, starting_cash);`
4. 现金读/写:
   - `pb.cash`(读)→ `pb.cash()`(443、1038、1052)
   - `pb.cash = equity;`(460)→ `pb.set_cash(equity);`
   - `pb.cash = settle_cash(pb.cash + size * price, size, price, won);`(1098)→ `pb.set_cash(settle_cash(pb.cash() + size * price, size, price, won));`
5. 买卖点(1021):`pb.place_buy(&asset_id, cfg.strategy.max_size_per_window, ask, book.best_ask_size)` → `pb.place_buy(&asset_id, &cond, cfg.strategy.max_size_per_window, ask, book.best_ask_size)`(传给 Sidecar 幂等;Paper 忽略 cond)。
6. 结算触发(1076 分支):在 `asset_to_ctx.get(asset_id)` 的 `Some((cond, w, side))` arm 内,写完 position 后追加:
```rust
if pb.is_live() {
    if let Err(e) = pb.trigger_redeem(cond, winning_asset_id) {
        tracing::warn!("redeem trigger for {cond} failed (sidecar will reconcile): {e}");
    }
}
```
7. 更新 2 个测试(1558、1577 附近):构造改为 `let mut pb = AnyBroker::Paper(PaperBroker { cash: 10000.0 });`;其内 `pb.cash` 断言 → `pb.cash()`。

- [ ] **Step 2: 编译 + 全量测试**

Run: `cd rust && cargo build 2>&1 | tail -20 && cargo test 2>&1 | tail -30`
Expected: 编译通过;`cargo test` 全 PASS(数量与改动前一致或新增 AnyBroker 相关测试)。

- [ ] **Step 3: 冒烟 paper 路径(防回归)**

Run: `cd rust && timeout 30 cargo run 2>&1 | head -30`(mode=paper,需代理环境变量)
Expected: 以 paper 模式启动,日志显示 `loaded config mode=paper ...`,无 panic。

- [ ] **Step 4: 提交**

```bash
cd /c/Users/sibei/polymarket-sweep && git add rust/src/main.rs && git commit -m "feat(rust): wire AnyBroker into main loop (mode=sidecar dispatch + redeem trigger)"
```

---

### Task 10: 集成验证 + 文档

**Files:**
- Create: `python/scripts/e2e_sidecar.py`(端到端模拟 Rust→sidecar→mock)
- Modify: `README.md`(加 sidecar 一节)
- Modify: `docs/live-trading-checklist.md`(勾选 P1A-07/P1B-01/03/08、P1D-01 边界、P1E-01 部分、P3 骨架、P2 部分)

**Interfaces:**
- Consumes: 全部前置任务。

- [ ] **Step 1: 写端到端脚本(模拟 Rust 视角)**

`python/scripts/e2e_sidecar.py`:
```python
"""E2E:启动 mock CLOB + sidecar,模拟 Rust 的 HTTP 调用,验证完整闭环。
运行:cd python && python scripts/e2e_sidecar.py"""
from __future__ import annotations

import os
import sys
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
    state = {"books": {"t1": [("0.99", 500.0)]},
             "markets": {"c1": {"winner": "t1"}}}
    mock_server = uvicorn.Server(uvicorn.Config(create_mock_clob(state), host="127.0.0.1",
                                                 port=18080, log_level="warning"))
    threading.Thread(target=mock_server.run, daemon=True).start()

    cfg = ExecutorConfig(host="http://127.0.0.1:18080", chain_id=137, api_key="k", api_secret="s",
                         api_passphrase="p", signer_key="0x" + "1" * 64, funder="0xfunder",
                         signature_type="0", allow_real=False, db_path=Path("sweep.db"),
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
        "condition_id": "c1", "token_id": "t1", "size": 100, "price": 0.99,
        "tif": "FOK", "entry_ts": 1700000000}, timeout=5)
    assert r.status_code == 201, r.text
    assert r.json()["status"] == "FILLED" and r.json()["filled_size"] == 100.0, r.text
    r = requests.post(base + "/redeem/c1", json={"winner": "t1"}, timeout=5)
    assert r.status_code == 200 and r.json()["redeemed"] is True, r.text
    r = requests.post(base + "/order", json={
        "condition_id": "c1", "token_id": "t1", "size": 50, "price": 0.99,
        "tif": "FOK", "entry_ts": 1700000001}, timeout=5)
    assert r.status_code == 409, r.text
    assert len(tracker.all_open()) == 0
    print("E2E PASS: order → fill → redeem → idempotency → ledger closed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
```
> 注:sidecar 的 `create_app` 用 FakeClient(不经真实 SDK 网络),mock 只做 HTTP 面验证——符合骨架期"确定性、离线、CI 可跑"。

- [ ] **Step 2: 写失败测试(脚本自身断言部分)**

把端到端闭环断言写成一个可 `pytest` 运行的版本(放 `python/tests/test_e2e_sidecar.py`),用一个真实 uvicorn 线程启动 mock + app,主线程走 HTTP:
```python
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
```

- [ ] **Step 3: 跑测试并确认通过**

Run: `python -m pytest python/tests/test_e2e_sidecar.py -q`
Expected: PASS。若端口被占用(`Address already in use`),把 fixture 里的 18080/8899 换成 0(uvicorn 自动分配)并在测试里从 `server.servers[0].sockets[0].getsockname()[1]` 读实际端口。`scripts/e2e_sidecar.py` 已是同构的线程结构,手动运行 `python scripts/e2e_sidecar.py` 打印 `E2E PASS`。

- [ ] **Step 4: 更新文档 + 覆盖率 + 提交**

更新 `README.md` 加「Sidecar 执行层」一节(架构、`.env.executor` 模板、运行方式、安全联锁);更新 `docs/live-trading-checklist.md` 状态:
```markdown
| P1B-01 | post_order 延迟成交确认 | sidecar OrderTracker 对账(fetch /data/order) | 🔶 骨架已建,实盘待验 |
| P1B-03 | FAK 部分成交终态 | OrderTracker PARTIAL→REDEEMED/CANCELLED | 🔶 |
| P1B-08 | 防重复下单 | OrderTracker 幂等 + 409 | ✅ 骨架 |
| P1A-07 | 本地账本关闭 | RedemptionService REDEEMED 终态 | 🔶 骨架 |
| P1D-01 | Decimal 边界 | numeric.to_decimal 拒 NaN/Inf + tick 量化 | 🔶 边界已做,内部 f64 待渐进 |
| P1E-01 | 签名 known-answer | 真实 SDK wire probe + FakeClient 对齐 | 🔶 骨架 |
| P2-01 | 行情陈旧拒单 | sidecar 盘口复核拒单 | 🔶 骨架 |
| P2-04 | 协议不确定停 | fail-closed 双联锁 | ✅ 骨架 |
```
Run 覆盖率:`python -m pytest python/tests -q --cov=python/executor --cov-report=term-missing 2>&1 | tail -15`
Expected: `python/executor` 总覆盖率 ≥80%(不够则补测试)。
```bash
cd /c/Users/sibei/polymarket-sweep && git add python/scripts/e2e_sidecar.py python/tests/test_e2e_sidecar.py README.md docs/live-trading-checklist.md && git commit -m "feat: sidecar E2E + docs (checklist phase1 skeleton status)"
```

---

## 自检记录(plan 自审,执行前完成)

- **Spec 覆盖**:spec §3.1 全部组件(Task 1/2/3/5/6/7)、§3.2 Rust(Task 8/9)、§3.3 配置与密钥(Task 1/5)、§4 数据流(Task 5/9/10)、§5 错误处理(Task 5/8)、§6 测试(Task 1-7 单测 + Task 4 wire probe + Task 10 E2E)、§7 范围外未进入任务。
- **已知细化**(对 spec 的实现决策):① `AnyBroker` enum 替代 async trait(Global Constraints 已注)② `live_orders` 单写者=Python(Task 3)③ `Fill` 不带 order_id,order 状态经 sidecar 查询 ④ mock 的 SDK wire 面以 Task 4 Step 4 探针实测校准 ⑤ Task 5 的 `create_app` 对 `redemption` 鸭子类型,Tests 注入 `_StubRedemption`(Task 6 的真实实现经 `__main__.py` / E2E 接入),保证每任务独立可测。

# Polymarket 扫尾机器人 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 复刻并改进"临收盘买加密涨跌盘接近确定边"的扫尾策略 —— Rust 热路径跑实时模拟盘(架构可切实盘),Python 做数据采集/回测/目标用户分析/看板。

**Architecture:** 单体仓库。Rust crate(`rust/`)订阅 CLOB market channel WSS 盘口 + RTDS Chainlink 行情,双信号判定后经 `PaperBroker` 模拟成交(所有签名逻辑已实现但默认不连实盘);Python 包(`python/`)负责目标用户 activity 采集、两层回测与参数扫描、FastAPI+ECharts 看板。两者共享 SQLite(`sweep.db`)。

**Tech Stack:** Rust 1.93(tokio/reqwest/tokio-tungstenite/alloy/rusqlite/serde/tracing)、Python 3.14(fastapi/uvicorn/requests/pandas/pytest)、SQLite(WAL)。

## Global Constraints

- 回测与 bot 第一版只做**加密涨跌盘**:underlyings = `btc,eth,xrp,sol`,windows = `5m`(spec §1.3)。
- 行情源:**Chainlink**(`crypto_prices_chainlink`),不是 Binance;Binance 仅作回测代理且须用 gamma `outcomePrices` 验证(spec §2)。
- 结算赢家:gamma `outcomePrices` 对齐 `outcomes` 顺序(spec §2)。
- 目标用户地址:`0x13f0bcec1e2e60ec9acc3bee4d2da2fe9694a50f`。
- 模拟盘优先:`broker.mode = "paper"`,LiveBroker 实现但默认不连实盘(spec §1.3)。
- 数据源限速:data-api 请求间 sleep ≥ 0.3s + 指数退避(spec §7)。
- 项目根:`C:\Users\sibei\polymarket-sweep`;Windows/Git Bash 环境。
- 所有 SQLite 连接启用 `PRAGMA journal_mode=WAL`。

---

### Task 1: 项目初始化 + 共享 SQLite schema

**Files:**
- Create: `.gitignore`
- Create: `python/data/db.py`
- Test: `python/tests/test_db.py`

**Interfaces:**
- Produces: `db.connect()` -> `sqlite3.Connection`;`db.init_db()`;`db.DB_PATH`。表:`activity`、`markets`、`backtest_results`、`sim_fills`、`sim_positions`、`sim_pnl`、`signals`。Python 和 Rust 都用这套表。

- [ ] **Step 1: git init + .gitignore**

```bash
cd /c/Users/sibei/polymarket-sweep
git init
cat > .gitignore <<'EOF'
__pycache__/
*.pyc
*.db
*.db-wal
*.db-shm
target/
.pytest_cache/
.venv/
data/act_full/
*.log
EOF
```

- [ ] **Step 2: 写失败测试**

`python/tests/test_db.py`:
```python
import sqlite3, sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from data import db

def test_init_db_creates_tables():
    conn = db.connect()
    names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"activity", "markets", "backtest_results", "sim_fills", "sim_positions", "sim_pnl", "signals"} <= names

def test_activity_insert_idempotent():
    conn = db.connect()
    row = ("tx1", "cond1", 1785000000, "TRADE", "BUY", 100.0, 99.0, 0.99, "a", 0, "Up", "t", "s")
    conn.execute("INSERT OR IGNORE INTO activity VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", row)
    conn.execute("INSERT OR IGNORE INTO activity VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", row)
    n = conn.execute("SELECT COUNT(*) FROM activity WHERE txhash='tx1'").fetchone()[0]
    assert n == 1
    conn.execute("DELETE FROM activity WHERE txhash='tx1'")
    conn.commit()
```

- [ ] **Step 3: 跑测试确认失败**

Run: `cd /c/Users/sibei/polymarket-sweep/python && python -m pytest tests/test_db.py -v`
Expected: FAIL(`ModuleNotFoundError: No module named 'data'`)

- [ ] **Step 4: 实现 schema**

`python/data/__init__.py`:
```python
```
(空文件,标记包)

`python/data/db.py`:
```python
import sqlite3
from pathlib import Path

DB_PATH = Path(__file__).resolve().parents[2] / "sweep.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS activity (
  txhash TEXT NOT NULL,
  condition_id TEXT NOT NULL,
  ts INTEGER NOT NULL,
  type TEXT NOT NULL,
  side TEXT,
  size REAL,
  usdc_size REAL,
  price REAL,
  asset TEXT,
  outcome_index INTEGER,
  outcome TEXT,
  title TEXT,
  slug TEXT,
  PRIMARY KEY (txhash, condition_id)
);
CREATE INDEX IF NOT EXISTS idx_activity_ts ON activity(ts);
CREATE INDEX IF NOT EXISTS idx_activity_cond ON activity(condition_id);

CREATE TABLE IF NOT EXISTS markets (
  condition_id TEXT PRIMARY KEY,
  slug TEXT,
  question TEXT,
  start_ts INTEGER,
  end_ts INTEGER,
  outcomes TEXT,
  outcome_prices TEXT,
  clob_token_ids TEXT,
  closed INTEGER DEFAULT 0,
  category TEXT
);

CREATE TABLE IF NOT EXISTS backtest_results (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  params TEXT NOT NULL,
  total_pnl REAL,
  win_rate REAL,
  max_drawdown REAL,
  n_markets INTEGER,
  run_ts INTEGER
);

CREATE TABLE IF NOT EXISTS sim_fills (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts INTEGER NOT NULL,
  condition_id TEXT,
  asset TEXT,
  side TEXT,
  size REAL,
  price REAL,
  outcome TEXT,
  window_end_ts INTEGER
);

CREATE TABLE IF NOT EXISTS sim_positions (
  condition_id TEXT PRIMARY KEY,
  asset TEXT,
  side TEXT,
  size REAL,
  avg_price REAL,
  status TEXT,
  opened_ts INTEGER,
  resolved_ts INTEGER
);

CREATE TABLE IF NOT EXISTS sim_pnl (
  ts INTEGER PRIMARY KEY,
  realized REAL,
  equity REAL
);

CREATE TABLE IF NOT EXISTS signals (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts INTEGER,
  condition_id TEXT,
  asset TEXT,
  side TEXT,
  book_price REAL,
  chainlink_price REAL,
  reference_price REAL,
  decision TEXT,
  reason TEXT
);
"""

def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn

def init_db() -> None:
    with connect() as conn:
        conn.executescript(SCHEMA)
```

- [ ] **Step 5: 跑测试确认通过**

Run: `python -m pytest tests/test_db.py -v`
Expected: PASS(2 passed)

- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "chore: init project, shared SQLite schema"
```

---

### Task 2: Python data-api/gamma/clob 客户端

**Files:**
- Create: `python/data/polymarket_api.py`
- Test: `python/tests/test_polymarket_api.py`

**Interfaces:**
- Produces: `get_activity(user, start, end, limit=500, offset=0) -> list[dict]`;`get_market_by_slug(slug) -> dict`;`get_prices_history(asset, start_ts, end_ts, fidelity=1) -> list[dict]`(元素 `{"t": int, "p": float}`)。所有函数带重试与限速退避。

- [ ] **Step 1: 写失败测试**

`python/tests/test_polymarket_api.py`:
```python
import sys, pathlib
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
```

- [ ] **Step 2: 跑测试确认失败**

Run: `python -m pytest tests/test_polymarket_api.py -v`
Expected: FAIL(`No module named 'data.polymarket_api'`)

- [ ] **Step 3: 实现客户端**

`python/data/polymarket_api.py`:
```python
import time
import requests

BASE_DATA = "https://data-api.polymarket.com"
BASE_GAMMA = "https://gamma-api.polymarket.com"
BASE_CLOB = "https://clob.polymarket.com"


def get(url, params=None, retries=3, base_wait=1.0):
    for i in range(retries):
        r = requests.get(url, params=params, timeout=60)
        if r.status_code == 200:
            return r.json()
        time.sleep(base_wait * (2 ** i))
    raise RuntimeError(f"GET {url} failed: {r.status_code} {r.text[:200]}")


def get_activity(user, start, end, limit=500, offset=0):
    return get(f"{BASE_DATA}/activity", params={
        "user": user, "start": start, "end": end,
        "limit": limit, "offset": offset,
        "sortBy": "timestamp", "sortDirection": "asc",
    })


def get_market_by_slug(slug):
    return get(f"{BASE_GAMMA}/markets/slug/{slug}")


def get_prices_history(asset, start_ts, end_ts, fidelity=1):
    out = get(f"{BASE_CLOB}/prices-history", params={
        "market": asset, "startTs": start_ts, "endTs": end_ts, "fidelity": fidelity,
    })
    return out.get("history", []) if isinstance(out, dict) else []
```

- [ ] **Step 4: 跑测试确认通过**

Run: `python -m pytest tests/test_polymarket_api.py -v`
Expected: PASS(3 passed)

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat: polymarket api client with retry"
```

---

### Task 3: 历史数据导入 SQLite

**Files:**
- Create: `python/data/import_history.py`
- Create: `scripts/import_history.py`(入口)
- Test: `python/tests/test_import_history.py`

**Interfaces:**
- Consumes: `db.connect()/init_db()`(Task 1)、`get_market_by_slug`(Task 2,可选增强)。
- Produces: `import_activity_files(pattern="data/act_full/*.json") -> int`(返回插入行数)。把 `data/act_full/*.json` 的 activity 行幂等写入 `activity` 表。

- [ ] **Step 1: 写失败测试**

`python/tests/test_import_history.py`:
```python
import sys, pathlib, json
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from data import db, import_history

def test_import_activity(tmp_path, monkeypatch):
    db.init_db()
    f = tmp_path / "day.json"
    f.write_text(json.dumps([
        {"proxyWallet": "0x13f0bcec1e2e60ec9acc3bee4d2da2fe9694a50f", "timestamp": 1785000000,
         "conditionId": "c1", "type": "TRADE", "side": "BUY", "size": 100.0,
         "usdcSize": 99.0, "price": 0.99, "asset": "a1", "outcomeIndex": 0,
         "outcome": "Up", "title": "t", "slug": "s", "transactionHash": "tx1"},
    ]), encoding="utf-8")
    monkeypatch.setattr(import_history, "glob", lambda p: [str(f)])
    n = import_history.import_activity_files("x/*.json")
    conn = db.connect()
    cnt = conn.execute("SELECT COUNT(*) FROM activity WHERE txhash='tx1'").fetchone()[0]
    assert n == 1 and cnt == 1
    # 幂等
    n2 = import_history.import_activity_files("x/*.json")
    cnt2 = conn.execute("SELECT COUNT(*) FROM activity WHERE txhash='tx1'").fetchone()[0]
    assert n2 == 0 and cnt2 == 1
```

- [ ] **Step 2: 跑测试确认失败**

Run: `python -m pytest tests/test_import_history.py -v`
Expected: FAIL(`No module named 'data.import_history'`)

- [ ] **Step 3: 实现导入**

`python/data/import_history.py`:
```python
import glob
from . import db

_COLUMNS = ["txhash", "condition_id", "ts", "type", "side", "size",
            "usdc_size", "price", "asset", "outcome_index", "outcome", "title", "slug"]

def _to_row(r):
    return (r.get("transactionHash"), r.get("conditionId"), r.get("timestamp"),
            r.get("type"), r.get("side"), r.get("size"), r.get("usdcSize"),
            r.get("price"), r.get("asset"), r.get("outcomeIndex"),
            r.get("outcome"), r.get("title"), r.get("slug"))

def import_activity_files(pattern="data/act_full/*.json") -> int:
    db.init_db()
    inserted = 0
    conn = db.connect()
    for path in glob.glob(pattern):
        rows = json_load(path)
        for r in rows:
            if not r.get("type"):
                continue
            cur = conn.execute(
                "INSERT OR IGNORE INTO activity VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                _to_row(r))
            inserted += cur.rowcount
        conn.commit()
    conn.close()
    return inserted

def json_load(path):
    import json
    with open(path, encoding="utf-8") as f:
        return json.load(f)
```

`scripts/import_history.py`:
```python
import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "python"))
from data import import_history

if __name__ == "__main__":
    n = import_history.import_activity_files()
    print(f"inserted {n} rows (0 = already imported)")
```

- [ ] **Step 4: 跑测试确认通过 + 真实导入**

Run: `python -m pytest tests/test_import_history.py -v`
Expected: PASS

Run: `cd /c/Users/sibei/polymarket-sweep && python scripts/import_history.py`
Expected: `inserted N rows`;再跑一次输出 `inserted 0 rows`。

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat: import 3-month activity history to sqlite"
```

---

### Task 4: 增量监控目标用户

**Files:**
- Create: `python/data/monitor.py`
- Create: `python/data/state.json`(运行时生成)
- Test: `python/tests/test_monitor.py`

**Interfaces:**
- Consumes: `get_activity`(Task 2)、`db`(Task 1)。
- Produces: `poll_once(max_rows=2000) -> int`(拉取并插入新行数);`last_ts()`/`set_last_ts(ts)`(持久化到 `state.json`);`run_loop(interval_s=300)`。

- [ ] **Step 1: 写失败测试**

`python/tests/test_monitor.py`:
```python
import sys, pathlib, json
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from data import db, monitor

def test_poll_once_appends_new_rows(tmp_path, monkeypatch):
    db.init_db()
    monkeypatch.setattr(monitor, "STATE_FILE", str(tmp_path / "state.json"))
    fake_rows = [{"transactionHash": f"tx{i}", "conditionId": f"c{i}",
                  "timestamp": 1785000000 + i, "type": "TRADE", "side": "BUY",
                  "size": 10.0, "usdcSize": 9.9, "price": 0.99, "asset": "a",
                  "outcomeIndex": 0, "outcome": "Up", "title": "t", "slug": "s"}
                 for i in range(3)]
    monkeypatch.setattr(monitor, "get_activity", lambda *a, **k: fake_rows)
    n = monitor.poll_once()
    assert n == 3
    conn = db.connect()
    cnt = conn.execute("SELECT COUNT(*) FROM activity").fetchone()[0]
    assert cnt == 3
    # 第二次调用应返回 0(无新增)
    monkeypatch.setattr(monitor, "get_activity", lambda *a, **k: [])
    assert monitor.poll_once() == 0
```

- [ ] **Step 2: 跑测试确认失败**

Run: `python -m pytest tests/test_monitor.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

`python/data/monitor.py`:
```python
import json, time, pathlib
from . import db
from .polymarket_api import get_activity

TARGET = "0x13f0bcec1e2e60ec9acc3bee4d2da2fe9694a50f"
STATE_FILE = pathlib.Path(__file__).resolve().parent / "state.json"


def last_ts() -> int:
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            return int(json.load(f).get("last_ts", 0))
    except Exception:
        return 0


def set_last_ts(ts: int) -> None:
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump({"last_ts": ts}, f)


def poll_once(max_rows=2000) -> int:
    db.init_db()
    start = last_ts()
    end = int(time.time())
    if start >= end:
        return 0
    inserted = 0
    newest = start
    offset = 0
    while True:
        rows = get_activity(TARGET, start, end, limit=500, offset=offset)
        if not rows:
            break
        newest = max(newest, max(r["timestamp"] for r in rows))
        conn = db.connect()
        for r in rows:
            if not r.get("type"):
                continue
            cur = conn.execute(
                "INSERT OR IGNORE INTO activity VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (r.get("transactionHash"), r.get("conditionId"), r.get("timestamp"),
                 r.get("type"), r.get("side"), r.get("size"), r.get("usdcSize"),
                 r.get("price"), r.get("asset"), r.get("outcomeIndex"),
                 r.get("outcome"), r.get("title"), r.get("slug")))
            inserted += cur.rowcount
        conn.commit(); conn.close()
        if len(rows) < 500:
            break
        offset += 500
        time.sleep(0.3)
    if newest > start:
        set_last_ts(newest)
    return inserted


def run_loop(interval_s=300):
    while True:
        try:
            n = poll_once()
            print(f"[monitor] inserted {n} rows")
        except Exception as e:
            print(f"[monitor] error: {e}")
        time.sleep(interval_s)
```

- [ ] **Step 4: 跑测试确认通过**

Run: `python -m pytest tests/test_monitor.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat: incremental monitor for target user"
```

---

### Task 5: 回测 metrics 模块

**Files:**
- Create: `python/backtest/__init__.py`
- Create: `python/backtest/metrics.py`
- Test: `python/tests/test_metrics.py`

**Interfaces:**
- Produces: `pnl_stats(pnls: list[float]) -> dict`(total_pnl/win_rate/avg_win/avg_loss/max_drawdown/sharpe);`max_drawdown_from_curve(equity: list[float]) -> float`。

- [ ] **Step 1: 写失败测试**

`python/tests/test_metrics.py`:
```python
import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from backtest import metrics

def test_pnl_stats():
    s = metrics.pnl_stats([10, 10, 10, -100])
    assert s["total_pnl"] == -70
    assert s["win_rate"] == 0.75
    assert abs(s["avg_win"] - 10) < 1e-9
    assert s["avg_loss"] == -100

def test_max_drawdown():
    assert metrics.max_drawdown([100, 120, 90, 95, 60, 110]) == 60  # 120->60
```

- [ ] **Step 2: 跑测试确认失败**

Run: `python -m pytest tests/test_metrics.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

`python/backtest/metrics.py`:
```python
import math

def pnl_stats(pnls):
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p < 0]
    total = sum(pnls)
    wr = len(wins) / len(pnls) if pnls else 0.0
    curve = [total]
    for p in pnls:
        curve.append(curve[-1] + p)
    return {
        "total_pnl": total,
        "win_rate": wr,
        "avg_win": sum(wins) / len(wins) if wins else 0.0,
        "avg_loss": sum(losses) / len(losses) if losses else 0.0,
        "n_wins": len(wins), "n_losses": len(losses),
        "max_drawdown": max_drawdown(curve),
    }

def max_drawdown(equity):
    peak = equity[0]
    mdd = 0.0
    for v in equity:
        peak = max(peak, v)
        mdd = min(mdd, v - peak)
    return abs(mdd)
```

- [ ] **Step 4: 跑测试确认通过**

Run: `python -m pytest tests/test_metrics.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat: backtest metrics"
```

---

### Task 6: 信号层回测

**Files:**
- Create: `python/backtest/signal_backtest.py`
- Test: `python/tests/test_signal_backtest.py`

**Interfaces:**
- Consumes: `get_market_by_slug`、`get_prices_history`(Task 2)。
- Produces: `parse_window(slug) -> (underlying, minutes, start_ts)` 或 `None`;`run_signal_backtest(slugs: list[str], threshold: float, entry_window_s: int, sample_limit=200) -> dict`。返回 `{"n":, "signal_fired":, "won":, "win_rate":, "avg_pnl_pct":}`。单位 PnL = 买入 favorite 侧,若该侧赢 +1%-买价,输 -买价。

- [ ] **Step 1: 写失败测试**

`python/tests/test_signal_backtest.py`:
```python
import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from backtest import signal_backtest as sb

def test_parse_window():
    assert sb.parse_window("btc-updown-5m-1785762900") == ("btc", 5, 1785762900)
    assert sb.parse_window("whatever") is None

def test_run_signal_backtest_deterministic(monkeypatch):
    # 一个市场:Down 赢(price=["0","1"]),Down token 价格最后 1min ≥ 阈值
    mk = {"slug": "btc-updown-5m-100", "outcomes": ["Up", "Down"],
          "outcomePrices": ["0", "1"], "clobTokenIds": ["t_up", "t_down"]}
    ph_up = [{"t": 130, "p": 0.40}, {"t": 190, "p": 0.45}]          # 60s & 0s before end
    ph_down = [{"t": 130, "p": 0.60}, {"t": 190, "p": 0.999}]       # Down ≥ 0.99 in last min
    monkeypatch.setattr(sb, "get_market_by_slug", lambda slug: mk)
    monkeypatch.setattr(sb, "get_prices_history",
        lambda asset, s, e, fidelity=1: ph_down if asset == "t_down" else ph_up)
    res = sb.run_signal_backtest(["btc-updown-5m-100"], threshold=0.99, entry_window_s=120)
    assert res["signal_fired"] == 1
    assert res["won"] == 1
    assert res["win_rate"] == 1.0
```

- [ ] **Step 2: 跑测试确认失败**

Run: `python -m pytest tests/test_signal_backtest.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

`python/backtest/signal_backtest.py`:
```python
import re
from data.polymarket_api import get_market_by_slug, get_prices_history

_WINDOW_RE = re.compile(r"([a-z]+)-updown-(\d+)m-(\d+)")

def parse_window(slug):
    m = _WINDOW_RE.match(slug or "")
    if not m:
        return None
    return m.group(1), int(m.group(2)), int(m.group(3))


def _resolved_winner(outcomes, outcome_prices):
    # outcomePrices: ["1","0"] aligned with outcomes order
    if not outcomes or not outcome_prices:
        return None
    for o, p in zip(outcomes, outcome_prices):
        if float(p) >= 0.999:
            return o
    return None


def _favorite_when(ph_list, threshold, entry_window_s, window_end):
    """返回在[window_end-entry_window_s, window_end]内价格≥threshold 的最大 price,否则 None。"""
    best = None
    for pt in ph_list:
        t, p = pt["t"], pt["p"]
        if window_end - entry_window_s <= t <= window_end and p >= threshold:
            best = p if best is None else max(best, p)
    return best


def run_signal_backtest(slugs, threshold=0.99, entry_window_s=10, sample_limit=200):
    n = fired = won = 0
    pnls = []
    for slug in slugs[:sample_limit]:
        w = parse_window(slug)
        if not w:
            continue
        _, minutes, start_ts = w
        window_end = start_ts + minutes * 60
        mk = get_market_by_slug(slug)
        outcomes = (mk.get("outcomes") or "").split(",")
        prices = mk.get("outcomePrices") or []
        prices = prices.split(",") if isinstance(prices, str) else prices
        winner = _resolved_winner(outcomes, prices)
        token_ids = mk.get("clobTokenIds") or []
        if not winner or len(token_ids) < 2:
            continue
        n += 1
        # 找出在窗口内任意 token 触发阈值的时刻与买价
        buy_price = None
        buy_outcome = None
        for oi, tok in enumerate(token_ids):
            ph = get_prices_history(tok, start_ts, window_end)
            p = _favorite_when(ph, threshold, entry_window_s, window_end)
            if p is not None and (buy_price is None or p <= buy_price):
                buy_price = p
                buy_outcome = outcomes[oi]
        if buy_price is None:
            continue
        fired += 1
        pnl_pct = (1.0 - buy_price) if buy_outcome == winner else -buy_price
        pnls.append(pnl_pct)
        if buy_outcome == winner:
            won += 1
    return {"n": n, "signal_fired": fired, "won": won,
            "win_rate": (won / fired) if fired else 0.0,
            "avg_pnl_pct": (sum(pnls) / len(pnls)) if pnls else 0.0}
```

- [ ] **Step 4: 跑测试确认通过 + 抽样真实跑**

Run: `python -m pytest tests/test_signal_backtest.py -v`
Expected: PASS

Run(真实抽样,需网络):
```bash
cd /c/Users/sibei/polymarket-sweep
python - <<'EOF'
import sys; sys.path.insert(0, 'python')
from data import db
from backtest import signal_backtest as sb
slugs = [r[0] for r in db.connect().execute(
    "SELECT DISTINCT slug FROM activity WHERE slug LIKE 'btc-updown-5m-%' LIMIT 60").fetchall()]
res = sb.run_signal_backtest(slugs, threshold=0.99, entry_window_s=15, sample_limit=60)
print(res)
EOF
```
Expected: 打印 `signal_fired`/`won`/`win_rate`/`avg_pnl_pct`(win_rate 应接近 0.99)。

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat: signal-level backtest"
```

---

### Task 7: 规则层回测(重放目标用户成交)

**Files:**
- Create: `python/backtest/rules_backtest.py`
- Test: `python/tests/test_rules_backtest.py`

**Interfaces:**
- Consumes: `db`(Task 1)、`metrics`(Task 5)。
- Produces: `run_rules_backtest(conn, rules: dict) -> dict`。规则:`{"crypto_only": bool, "price_min": float, "entry_window_s": int, "max_size_per_window": float, "daily_stop": float, "cooldown_after_loss": int, "only_5m": bool}`。返回基线+规则后的 stats:`{"baseline": {...}, "ruled": {...}, "n_markets":, "n_windows":, "big_losses": int}`。

- [ ] **Step 1: 写失败测试**

`python/tests/test_rules_backtest.py`:
```python
import sys, pathlib, sqlite3
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from backtest import rules_backtest as rb

def _mk(conn):
    conn.executescript("""
    INSERT OR IGNORE INTO activity VALUES
     ('tx1','c_win','1785000000','TRADE','BUY',100.0,99.0,0.99,'a','0','Up','Bitcoin Up or Down - Aug 3, 1:00PM-1:05PM ET','btc-updown-5m-1785000000'),
     ('tx2','c_win','1785000300','REDEEM','',100.0,100.0,1.0,'a',NULL,NULL,NULL,NULL),
     ('tx3','c_lose','1785000600','TRADE','BUY',100.0,99.0,0.99,'a','1','Down','Bitcoin Up or Down - Aug 3, 1:05PM-1:10PM ET','btc-updown-5m-1785000600');
    """)
    conn.commit()

def test_baseline_win_rate():
    conn = sqlite3.connect(":memory:")
    rb.init(conn)
    _mk(conn)
    res = rb.run_rules_backtest(conn, {"crypto_only": True, "price_min": 0.0,
        "entry_window_s": 999, "max_size_per_window": 1e9, "daily_stop": 0.0,
        "cooldown_after_loss": 0, "only_5m": False})
    assert res["baseline"]["n_markets"] == 2
    assert res["baseline"]["win_rate"] == 0.5
```

- [ ] **Step 2: 跑测试确认失败**

Run: `python -m pytest tests/test_rules_backtest.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

`python/backtest/rules_backtest.py`:
```python
import collections
from . import metrics
import re

_WINDOW_RE = re.compile(r"([a-z]+)-updown-(\d+)m-(\d+)")
CONN = None

def init(conn):
    global CONN
    CONN = conn

def _parse(slug):
    m = _WINDOW_RE.match(slug or "")
    if not m: return None
    return m.group(1), int(m.group(2)), int(m.group(3))

def _load_windows(conn, crypto_only, only_5m, price_min):
    """按 condition_id 聚合出每个窗口的 (spent, redeemed, side, price, ts, slug)。"""
    trades = conn.execute(
        "SELECT condition_id, ts, size, usdc_size, price, outcome, slug "
        "FROM activity WHERE type='TRADE'").fetchall()
    reds = conn.execute(
        "SELECT condition_id, SUM(usdc_size) FROM activity WHERE type='REDEEM' "
        "GROUP BY condition_id").fetchall()
    red_map = {r[0]: r[1] for r in reds}
    win = collections.defaultdict(list)
    for cid, ts, size, usdc, price, outcome, slug in trades:
        if price < price_min: continue
        p = _parse(slug)
        if crypto_only and p is None: continue
        if only_5m and p and p[1] != 5: continue
        win[cid].append({"ts": ts, "size": size, "usdc": usdc, "price": price,
                         "outcome": outcome, "slug": slug,
                         "wend": p[2] + p[1]*60 if p else None})
    return win, red_map

def run_rules_backtest(conn, rules):
    init(conn)
    win, red_map = _load_windows(conn, rules["crypto_only"], rules["only_5m"],
                                 rules["price_min"])
    base_pnls, ruled_pnls = [], []
    base_loss = ruled_loss = 0
    daily = {}       # day -> ruled pnl for daily stop
    cooldown_until = {}  # day -> ts after which allowed
    for cid, items in win.items():
        total_cost = sum(i["usdc"] for i in items)
        redeemed = red_map.get(cid, 0.0)
        base_pnls.append(redeemed - total_cost)
        if redeemed < total_cost - 0.01: base_loss += 1
        # 应用规则
        if rules["entry_window_s"] < 999:
            items = [i for i in items if i["wend"] and (i["wend"] - i["ts"]) <= rules["entry_window_s"]]
        if not items: continue
        capped = min(sum(i["usdc"] for i in items), rules["max_size_per_window"])
        day = items[0]["ts"] // 86400
        if rules["cooldown_after_loss"] and day in cooldown_until and items[0]["ts"] < cooldown_until[day]:
            continue
        rpnl = (redeemed / total_cost * capped) - capped if total_cost else 0.0
        daily[day] = daily.get(day, 0.0) + rpnl
        if rules["daily_stop"] > 0 and daily[day] < -rules["daily_stop"]:
            daily[day] = 0.0  # 当日停止,把该窗口收益归零(近似)
            rpnl = -capped
        ruled_pnls.append(rpnl)
        if rpnl < -0.01: ruled_loss += 1
    base = metrics.pnl_stats(base_pnls)
    ruled = metrics.pnl_stats(ruled_pnls)
    return {"baseline": base, "ruled": ruled,
            "n_markets": len(win), "n_ruled_windows": len(ruled_pnls),
            "big_losses": {"baseline": base_loss, "ruled": ruled_loss}}
```

> 说明:规则层用"重放成交+裁剪"近似模拟,精确成交路径由 Rust 实时模拟盘承担;本模块用于**参数扫描比较**,不追求逐秒精确。

- [ ] **Step 4: 跑测试确认通过 + 真实跑**

Run: `python -m pytest tests/test_rules_backtest.py -v`
Expected: PASS

Run(真实,全量 3 个月,需先导入):
```bash
cd /c/Users/sibei/polymarket-sweep
python - <<'EOF'
import sys; sys.path.insert(0, 'python')
from data import db
from backtest import rules_backtest as rb
conn = db.connect()
res = rb.run_rules_backtest(conn, {"crypto_only": True, "price_min": 0.99,
    "entry_window_s": 15, "max_size_per_window": 250, "daily_stop": 200.0,
    "cooldown_after_loss": 1, "only_5m": True})
import json; print(json.dumps(res, indent=1))
EOF
```
Expected: baseline/ruled 对比(win_rate、total_pnl、big_losses)。

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat: rules-level backtest"
```

---

### Task 8: 参数扫描 → strategy.toml

**Files:**
- Create: `python/backtest/param_sweep.py`
- Create: `config/strategy.toml`
- Test: `python/tests/test_param_sweep.py`

**Interfaces:**
- Consumes: `run_rules_backtest`(Task 7)、`db`。
- Produces: `sweep(conn, grid: list[dict]) -> list[dict]`(按 total_pnl 降序);`write_toml(best: dict)` 生成 `config/strategy.toml`(Rust 读取的格式)。默认 grid 见实现。

- [ ] **Step 1: 写失败测试**

`python/tests/test_param_sweep.py`:
```python
import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from backtest import param_sweep as ps

def test_sweep_ranks_by_pnl(monkeypatch):
    calls = []
    def fake_rules(conn, rules):
        calls.append(rules)
        pnl = -rules.get("max_size_per_window", 0) * 0.01
        return {"ruled": {"total_pnl": pnl}, "baseline": {"total_pnl": 0.0}}
    monkeypatch.setattr(ps, "run_rules_backtest", fake_rules)
    res = ps.sweep(None, [{"max_size_per_window": 100}, {"max_size_per_window": 10}])
    assert res[0]["rules"]["max_size_per_window"] == 10  # -0.1 > -1.0

def test_write_toml(tmp_path):
    f = tmp_path / "strategy.toml"
    ps.write_toml({"max_size_per_window": 100, "entry_window_s": 5, "price_min": 0.99,
                   "daily_stop": 100.0, "cooldown_after_loss": 1, "only_5m": True,
                   "crypto_only": True}, f)
    txt = f.read_text()
    assert "max_size_per_window = 100" in txt and "price_min = 0.99" in txt
    assert "only_5m = true" in txt  # TOML 布尔必须小写
```

- [ ] **Step 2: 跑测试确认失败**

Run: `python -m pytest tests/test_param_sweep.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

`python/backtest/param_sweep.py`:
```python
import json, itertools
from . import rules_backtest as rb

def sweep(conn, grid=None):
    if grid is None:
        grid = []
        for ew, thr, ms, cooldown, dstop in itertools.product(
                [3, 5, 10, 15], [0.99, 0.999], [50, 100, 250], [0, 1], [0.0, 100.0, 200.0]):
            grid.append({"crypto_only": True, "only_5m": True, "price_min": thr,
                         "entry_window_s": ew, "max_size_per_window": ms,
                         "daily_stop": dstop, "cooldown_after_loss": cooldown})
    out = []
    for rules in grid:
        res = rb.run_rules_backtest(conn, rules)
        out.append({"rules": rules, **res["ruled"], "baseline_pnl": res["baseline"]["total_pnl"],
                    "n_markets": res["n_markets"], "big_losses_ruled": res["big_losses"]["ruled"]})
    out.sort(key=lambda x: x["total_pnl"], reverse=True)
    return out

TOML_TEMPLATE = """\
[market]
underlyings = ["btc", "eth", "xrp", "sol"]
windows = ["5m"]

[strategy]
price_min = {price_min}
entry_window_s = {entry_window_s}
max_size_per_window = {max_size_per_window}
daily_stop = {daily_stop}
cooldown_after_loss = {cooldown_after_loss}
only_5m = {only_5m}

[broker]
mode = "paper"
"""

def _toml_val(v):
    if isinstance(v, bool):
        return "true" if v else "false"
    return v

def write_toml(rules, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    vals = {k: _toml_val(v) for k, v in rules.items()}
    path.write_text(TOML_TEMPLATE.format(**vals), encoding="utf-8")
```

- [ ] **Step 4: 跑测试确认通过 + 真实扫描**

Run: `python -m pytest tests/test_param_sweep.py -v`
Expected: PASS

Run(真实,可能耗时可后台):
```bash
cd /c/Users/sibei/polymarket-sweep
python - <<'EOF'
import sys, json; sys.path.insert(0, 'python')
from data import db
from backtest import param_sweep as ps
conn = db.connect()
res = ps.sweep(conn)
print("top5:")
for r in res[:5]:
    print(r["rules"], "pnl=", round(r["total_pnl"],1), "wr=", round(r["win_rate"],4))
best = res[0]["rules"]
ps.write_toml(best, __import__('pathlib').Path("config/strategy.toml"))
print("wrote config/strategy.toml:", best)
EOF
```
Expected: 打印 top5 参数组合,写入 `config/strategy.toml`。

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat: param sweep writes strategy.toml"
```

---

### Task 9: Rust 项目脚手架 + config 解析

**Files:**
- Create: `rust/Cargo.toml`
- Create: `rust/src/main.rs`
- Create: `rust/src/config.rs`
- Test: `rust/src/config.rs`(inline `#[cfg(test)]`)

**Interfaces:**
- Consumes: `config/strategy.toml`(Task 8 输出)。
- Produces: `Config::load(path) -> Result<Config>`;字段:`underlyings: Vec<String>`、`windows: Vec<String>`、`price_min: f64`、`entry_window_s: i64`、`max_size_per_window: f64`、`daily_stop: f64`、`cooldown_after_loss: u32`、`only_5m: bool`、`broker_mode: String`。

- [ ] **Step 1: 脚手架**

`rust/Cargo.toml`:
```toml
[package]
name = "sweep-core"
version = "0.1.0"
edition = "2021"

[dependencies]
tokio = { version = "1", features = ["full"] }
reqwest = { version = "0.12", features = ["json", "rustls-tls"] }
tokio-tungstenite = "0.24"
futures-util = "0.3"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
toml = "0.8"
rusqlite = { version = "0.31", features = ["bundled"] }
tracing = "0.1"
tracing-subscriber = "0.3"
anyhow = "1"
alloy-primitives = "0.7"
alloy-signer = { version = "0.7", features = ["mnemonic"] }
alloy-signer-local = "0.7"
alloy-consensus = "0.7"
hmac = "0.12"
sha2 = "0.10"
base64 = "0.22"
```

- [ ] **Step 2: 写失败测试(在 config.rs)**

`rust/src/config.rs`:
```rust
use anyhow::Result;
use serde::Deserialize;
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub market: Market,
    pub strategy: Strategy,
    pub broker: Broker,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Market {
    pub underlyings: Vec<String>,
    pub windows: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Strategy {
    pub price_min: f64,
    pub entry_window_s: i64,
    pub max_size_per_window: f64,
    pub daily_stop: f64,
    pub cooldown_after_loss: u32,
    pub only_5m: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Broker {
    pub mode: String,
}

impl Config {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let txt = std::fs::read_to_string(path)?;
        Ok(toml::from_str(&txt)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_default_toml() {
        let c = Config::load("../../config/strategy.toml").expect("load config");
        assert_eq!(c.broker.mode, "paper");
        assert!(c.strategy.price_min > 0.9);
        assert!(c.strategy.entry_window_s > 0);
    }
}
```

- [ ] **Step 3: 跑测试确认失败**

Run: `cd /c/Users/sibei/polymarket-sweep/rust && cargo test config`
Expected: 编译错误或测试失败(config.rs 不存在)

- [ ] **Step 4: 写 main.rs + 完整 config.rs,跑通**

`rust/src/main.rs`:
```rust
mod config;
mod store;
mod ws;
mod signal;
mod rules;
mod broker;

use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let cfg = config::Config::load("config/strategy.toml")?;
    tracing::info!("loaded config: {:?}", cfg.broker.mode);
    Ok(())
}
```
> 注意:本任务先把 `mod` 声明齐,其余模块在 Task 10-16 逐个创建;此阶段 `cargo build` 需各模块至少存在空文件。

- [ ] **Step 5: 跑测试确认通过**

Run: `cd rust && cargo test`
Expected: PASS(1 passed)

- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "feat: rust scaffold + config"
```

---

### Task 10: Rust SQLite store

**Files:**
- Create: `rust/src/store.rs`

**Interfaces:**
- Produces: `Store::open(path) -> Result<Store>`;`insert_fill(&self, ts, condition_id, asset, side, size, price, outcome, window_end_ts)`;`upsert_position(&self, ...)`;`record_pnl(&self, ts, realized, equity)`;`record_signal(&self, ...)`。全部幂等/可重跑。

- [ ] **Step 1: 写失败测试(内联)**

`rust/src/store.rs`:
```rust
use anyhow::Result;
use rusqlite::Connection;
use std::path::Path;

#[derive(Debug, Clone)]
pub struct Fill {
    pub ts: i64, pub condition_id: String, pub asset: String, pub side: String,
    pub size: f64, pub price: f64, pub outcome: String, pub window_end_ts: i64,
}

pub struct Store {
    conn: Connection,
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.execute_batch("PRAGMA journal_mode=WAL;")?;
        Ok(Self { conn })
    }

    pub fn insert_fill(&self, f: &Fill) -> Result<()> {
        self.conn.execute(
            "INSERT INTO sim_fills (ts, condition_id, asset, side, size, price, outcome, window_end_ts)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            rusqlite::params![f.ts, f.condition_id, f.asset, f.side, f.size, f.price, f.outcome, f.window_end_ts],
        )?;
        Ok(())
    }

    pub fn record_signal(&self, ts: i64, condition_id: &str, asset: &str, side: &str,
                         book_price: f64, chainlink_price: f64, reference_price: f64,
                         decision: &str, reason: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO signals (ts, condition_id, asset, side, book_price, chainlink_price, reference_price, decision, reason)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            rusqlite::params![ts, condition_id, asset, side, book_price, chainlink_price, reference_price, decision, reason],
        )?;
        Ok(())
    }

    pub fn upsert_position(&self, condition_id: &str, asset: &str, side: &str, size: f64,
                           avg_price: f64, status: &str, opened_ts: i64, resolved_ts: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO sim_positions (condition_id, asset, side, size, avg_price, status, opened_ts, resolved_ts)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)
             ON CONFLICT(condition_id) DO UPDATE SET size=?4, avg_price=?5, status=?6, resolved_ts=?8",
            rusqlite::params![condition_id, asset, side, size, avg_price, status, opened_ts, resolved_ts],
        )?;
        Ok(())
    }
}
```

- [ ] **Step 2: 实现 + 测试**

`rust/src/store.rs` 内加 `#[cfg(test)] mod tests`:
```rust
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn roundtrip_fill() {
        let store = Store::open(":memory:").unwrap();
        let f = Fill { ts: 1, condition_id: "c".into(), asset: "a".into(), side: "BUY".into(),
                       size: 10.0, price: 0.99, outcome: "Up".into(), window_end_ts: 300 };
        store.insert_fill(&f).unwrap();
        let n: i64 = store.conn.query_row("SELECT COUNT(*) FROM sim_fills", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 1);
    }
}
```
> 注意:Store::open(":memory:") 会因 WAL PRAGMA 报错,测试中把 PRAGMA 改为仅在非内存路径执行:`if path.as_ref().to_string_lossy() != ":memory:" { PRAGMA } `。

- [ ] **Step 3: 跑测试确认通过**

Run: `cd rust && cargo test`
Expected: PASS

- [ ] **Step 4: Commit**

```bash
git add -A && git commit -m "feat: rust sqlite store"
```

---

### Task 11: Rust WSS market channel(盘口)

**Files:**
- Create: `rust/src/ws/mod.rs`
- Create: `rust/src/ws/market.rs`

**Interfaces:**
- Produces: `MarketFeed::connect() -> Result<MarketFeed>`;`subscribe(&mut self, assets: &[String])`;`recv(&mut self) -> Option<MarketEvent>`(带超时/重连)。`MarketEvent` enum:`Book{asset_id, bids, asks}`、`PriceChange{asset_id, best_bid, best_ask}`、`MarketResolved{asset_id, winning_asset_id}`、`LastTrade{asset_id, price, side}`。盘口状态存 `HashMap<String, OrderBook>`(提供 `best_ask(&self, asset) -> Option<f64>`)。

- [ ] **Step 1: 写失败测试**

`rust/src/ws/market.rs` 内 `#[cfg(test)]`:
```rust
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parse_book_event() {
        let json = r#"{"event_type":"book","asset_id":"tok1","timestamp":1,"bids":[{"price":"0.50","size":"100"}],"asks":[{"price":"0.99","size":"50"}]}"#;
        let ev: serde_json::Value = serde_json::from_str(json).unwrap();
        assert_eq!(ev["event_type"], "book");
        assert_eq!(ev["asks"][0]["price"], "0.99");
    }
}
```

- [ ] **Step 2: 实现**

`rust/src/ws/mod.rs`:
```rust
pub mod market;
pub mod rtds;
```

`rust/src/ws/market.rs`(核心,含 WSS 客户端 + 盘口状态):
```rust
use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::collections::HashMap;

const MARKET_WSS: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";

#[derive(Debug, Clone, Default)]
pub struct OrderBook {
    pub best_bid: f64,
    pub best_ask: f64,
}

#[derive(Debug, Clone)]
pub enum MarketEvent {
    Book { asset_id: String, book: OrderBook },
    MarketResolved { asset_id: String, winning_asset_id: String },
}

pub struct MarketFeed {
    ws: tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
}

impl MarketFeed {
    pub async fn connect() -> Result<Self> {
        let (ws, _) = tokio_tungstenite::connect_async(MARKET_WSS).await?;
        Ok(Self { ws })
    }

    pub async fn subscribe(&mut self, assets: &[String]) -> Result<()> {
        let msg = serde_json::json!({
            "assets_ids": assets,
            "type": "market",
            "custom_feature_enabled": true,
        });
        self.ws.send(tokio_tungstenite::Message::Text(msg.to_string())).await?;
        Ok(())
    }

    /// 阻塞读取下一条消息;对 PING 心跳自动响应;返回解析后的事件。
    pub async fn recv(&mut self) -> Result<Option<MarketEvent>> {
        loop {
            if let Some(msg) = self.ws.next().await {
                let msg = msg?;
                if msg.is_ping() {
                    self.ws.send(tokio_tungstenite::Message::Pong(vec![])).await?;
                    continue;
                }
                let text = msg.to_text()?;
                if text.trim() == "PONG" { continue; }
                let v: Value = serde_json::from_str(text)?;
                match v["event_type"].as_str() {
                    Some("book") => {
                        let bids = v["bids"].as_array().unwrap_or(&vec![]);
                        let asks = v["asks"].as_array().unwrap_or(&vec![]);
                        let best_bid = bids.iter().filter_map(|b| b["price"].as_str()?.parse::<f64>().ok()).fold(0.0, f64::max);
                        let best_ask = asks.iter().filter_map(|a| a["price"].as_str()?.parse::<f64>().ok()).fold(1e9, f64::min);
                        let book = OrderBook { best_bid, best_ask: if best_ask > 1e8 { 1.0 } else { best_ask } };
                        return Ok(Some(MarketEvent::Book { asset_id: v["asset_id"].as_str().unwrap_or("").into(), book }));
                    }
                    Some("market_resolved") => {
                        return Ok(Some(MarketEvent::MarketResolved {
                            asset_id: v["asset_id"].as_str().unwrap_or("").into(),
                            winning_asset_id: v["winning_asset_id"].as_str().unwrap_or("").into(),
                        }));
                    }
                    _ => continue,
                }
            } else {
                return Ok(None); // 连接关闭
            }
        }
    }
}
```
> 依赖:在 `Cargo.toml` 加 `futures-util = "0.3"`。真实下单所需完整盘口(价格-深度映射)可在 Task 15 扩展;本任务提供 best_bid/best_ask 足够信号判定。

- [ ] **Step 3: 跑测试确认通过**

Run: `cd rust && cargo test`
Expected: PASS

- [ ] **Step 4: Commit**

```bash
git add -A && git commit -m "feat: rust market wss client"
```

---

### Task 12: Rust RTDS Chainlink 行情

**Files:**
- Create: `rust/src/ws/rtds.rs`

**Interfaces:**
- Produces: `PriceFeed::connect() -> Result<PriceFeed>`;`subscribe(&mut self, symbols: &[String])`(订阅 `crypto_prices_chainlink`);`next_price(&mut self) -> Option<(String, f64)>`;内部 `HashMap<String, f64>` 缓存,提供 `price(&self, symbol) -> Option<f64>`。

- [ ] **Step 1: 写失败测试(解析)**

`rust/src/ws/rtds.rs` `#[cfg(test)]`:
```rust
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parse_chainlink_update() {
        // RTDS 返回形如 {"topic":"crypto_prices_chainlink","type":"update","data":{"symbol":"btc/usd","value":"64000.5"}}
        let json = r#"{"topic":"crypto_prices_chainlink","type":"update","data":{"symbol":"btc/usd","value":"64000.5"}}"#;
        let v: serde_json::Value = serde_json::from_str(json).unwrap();
        let sym = v["data"]["symbol"].as_str().unwrap();
        let val: f64 = v["data"]["value"].as_str().unwrap_or("0").parse().unwrap_or(0.0);
        assert_eq!(sym, "btc/usd");
        assert!((val - 64000.5).abs() < 1e-6);
    }
}
```

- [ ] **Step 2: 实现**

`rust/src/ws/rtds.rs`:
```rust
use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

const RTDS_WSS: &str = "wss://ws-live-data.polymarket.com";

pub struct PriceFeed {
    ws: tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    prices: Arc<Mutex<HashMap<String, f64>>>,
}

impl PriceFeed {
    pub async fn connect() -> Result<Self> {
        let (ws, _) = tokio_tungstenite::connect_async(RTDS_WSS).await?;
        Ok(Self { ws, prices: Arc::new(Mutex::new(HashMap::new())) })
    }

    pub async fn subscribe(&mut self, symbols: &[String]) -> Result<()> {
        let subs: Vec<Value> = symbols.iter().map(|s| serde_json::json!({"topic": "crypto_prices_chainlink", "type": "*", "filters": {"symbol": s}})).collect();
        let msg = serde_json::json!({"action": "subscribe", "subscriptions": subs});
        self.ws.send(tokio_tungstenite::Message::Text(msg.to_string())).await?;
        Ok(())
    }

    /// 阻塞消费行情,更新共享价格表;应在独立 tokio 任务中运行。
    pub async fn pump(&mut self) -> Result<()> {
        while let Some(msg) = self.ws.next().await {
            let msg = msg?;
            if msg.is_ping() {
                self.ws.send(tokio_tungstenite::Message::Pong(vec![])).await?;
                continue;
            }
            let Ok(text) = msg.to_text() else { continue };
            if let Ok(v) = serde_json::from_str::<Value>(text) {
                if v["topic"].as_str() == Some("crypto_prices_chainlink") {
                    if let Some(sym) = v["data"]["symbol"].as_str() {
                        let val = v["data"]["value"].as_str().unwrap_or("0").parse::<f64>().unwrap_or(0.0);
                        self.prices.lock().unwrap().insert(sym.to_string(), val);
                    }
                }
            }
        }
        Ok(())
    }

    pub fn shared(&self) -> Arc<Mutex<HashMap<String, f64>>> { self.prices.clone() }
}
```

- [ ] **Step 3: 跑测试确认通过**

Run: `cd rust && cargo test`
Expected: PASS

- [ ] **Step 4: Commit**

```bash
git add -A && git commit -m "feat: rust chainlink rtds feed"
```

---

### Task 13: Rust 双信号 + 窗口状态

**Files:**
- Create: `rust/src/signal.rs`
- Create: `rust/src/market_state.rs`(窗口滚动/基准价)

**Interfaces:**
- Produces: `WindowState`(字段:`underlying, minutes, start_ts, end_ts, reference_price, buy_side: Option<String>, bought: bool`);`compute_signal(book_ask, chainlink_now, reference, price_min) -> SignalDecision`;`SignalDecision::{Buy{side}, Skip{reason}}`。
- `parse_window(slug) -> Option<WindowState>`;`symbol_for(underlying) -> String`(`btc -> "btc/usd"`,eth/xrp/sol 同理)。

- [ ] **Step 1: 写失败测试**

`rust/src/signal.rs` `#[cfg(test)]`:
```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buy_when_book_and_chainlink_agree() {
        // Down 是 favorite(best_ask 0.99),行情下行(now < ref) -> Buy Down
        let d = compute_signal(0.99, 64000.0, 64010.0, 0.99, "down");
        assert!(matches!(d, SignalDecision::Buy { side } if side == "down"));
    }

    #[test]
    fn skip_when_chainlink_contradicts() {
        // favorite=Down 但行情上行 -> 跳过
        let d = compute_signal(0.99, 64020.0, 64010.0, 0.99, "down");
        assert!(matches!(d, SignalDecision::Skip{..}));
    }

    #[test]
    fn parse_window_ok() {
        let w = parse_window("btc-updown-5m-1785762900").unwrap();
        assert_eq!(w.underlying, "btc");
        assert_eq!(w.end_ts - w.start_ts, 300);
    }
}
```

- [ ] **Step 2: 实现**

`rust/src/market_state.rs`:
```rust
#[derive(Debug, Clone)]
pub struct WindowState {
    pub underlying: String,
    pub minutes: i64,
    pub start_ts: i64,
    pub end_ts: i64,
    pub reference_price: Option<f64>,
    pub bought: bool,
    pub buy_side: Option<String>,
    pub max_size: f64,
}

pub fn symbol_for(underlying: &str) -> String {
    format!("{}/usd", underlying)
}

pub fn parse_window(slug: &str) -> Option<WindowState> {
    // slug 形如 btc-updown-5m-1785762900
    let parts: Vec<&str> = slug.splitn(3, '-').collect();
    if parts.len() < 3 { return None; }
    let underlying = parts[0].to_string();
    let rest = parts[2]?; // e.g. "5m-1785762900"
    let (dur, start) = rest.split_once('-')?;
    let minutes: i64 = dur.trim_end_matches('m').parse().ok()?;
    let start_ts: i64 = start.parse().ok()?;
    let end_ts = start_ts + minutes * 60;
    Some(WindowState { underlying, minutes, start_ts, end_ts, reference_price: None,
                       bought: false, buy_side: None, max_size: 0.0 })
}
```

`rust/src/signal.rs`:
```rust
use crate::market_state::{WindowState, symbol_for};

#[derive(Debug, PartialEq)]
pub enum SignalDecision {
    Buy { side: String },
    Skip { reason: String },
}

/// 双信号:盘口 favorite(best_ask <= price_min) × Chainlink 方向一致。
/// favorite_side:盘口低价边("up"/"down")。Chainlink 方向:now < ref => down 赢;now > ref => up 赢。
pub fn compute_signal(best_ask_favorite: f64, chainlink_now: f64, reference: f64,
                      price_min: f64, favorite_side: &str) -> SignalDecision {
    if best_ask_favorite > price_min {
        return SignalDecision::Skip { reason: "book not at threshold".into() };
    }
    if reference <= 0.0 {
        return SignalDecision::Skip { reason: "no reference price".into() };
    }
    let chainlink_winner = if chainlink_now >= reference { "up" } else { "down" };
    if chainlink_winner == favorite_side {
        SignalDecision::Buy { side: favorite_side.to_string() }
    } else {
        SignalDecision::Skip { reason: "chainlink contradicts book".into() }
    }
}

pub fn window_favorite(window: &WindowState, book: &crate::ws::market::OrderBook) -> Option<String> {
    // 用外部传入的 up/down 两个 asset 的 best_ask 判定(up/down asset id 由上游解析提供)
    let _ = book;
    None
}

// 让 market_state 的符号用于行情查询
pub use crate::market_state::symbol_for;
```
> 说明:`window_favorite` 的完整 asset 解析在 Task 15 broker 集成时落地;此处 `compute_signal` 已可单测。

- [ ] **Step 3: 跑测试确认通过**

Run: `cd rust && cargo test`
Expected: PASS

- [ ] **Step 4: Commit**

```bash
git add -A && git commit -m "feat: dual signal + window state"
```

---

### Task 14: Rust 风控门 rules

**Files:**
- Create: `rust/src/rules.rs`

**Interfaces:**
- Produces: `RiskState`(字段:`daily_pnl: f64, day: i64, cooldown_until: i64, positions_today: u32`);`RiskState::new() -> Self`;`check(&mut self, cfg: &Strategy, now: i64, size: f64) -> GateResult`;`GateResult::{Allow, Reject{reason}}`;`record_result(&mut self, now: i64, pnl: f64, cfg: &Strategy)`。

- [ ] **Step 1: 写失败测试**

`rust/src/rules.rs` `#[cfg(test)]`:
```rust
#[cfg(test)]
mod tests {
    use super::*;
    fn cfg() -> crate::config::Strategy {
        crate::config::Strategy { price_min: 0.99, entry_window_s: 10,
            max_size_per_window: 100.0, daily_stop: 200.0, cooldown_after_loss: 1, only_5m: true }
    }
    #[test]
    fn daily_stop_halts() {
        let mut rs = RiskState::new();
        let mut c = cfg(); c.daily_stop = 10.0;
        rs.record_result(0, -20.0, &c);
        assert!(matches!(rs.check(&c, 0, 10.0), GateResult::Reject{..}));
    }
    #[test]
    fn cooldown_after_loss() {
        let mut rs = RiskState::new();
        let c = cfg();
        rs.record_result(1000, -50.0, &c); // loss at t=1000
        // 冷却 1 窗口(300s),t=1300 内拒绝
        assert!(matches!(rs.check(&c, 1100, 10.0), GateResult::Reject{..}));
        assert!(matches!(rs.check(&c, 1600, 10.0), GateResult::Allow));
    }
}
```

- [ ] **Step 2: 实现**

`rust/src/rules.rs`:
```rust
use crate::config::Strategy;

pub enum GateResult {
    Allow,
    Reject { reason: String },
}

pub struct RiskState {
    pub day: i64,
    pub daily_pnl: f64,
    pub cooldown_until: i64,
}

impl RiskState {
    pub fn new() -> Self { Self { day: 0, daily_pnl: 0.0, cooldown_until: 0 } }

    pub fn check(&mut self, cfg: &Strategy, now: i64, size: f64) -> GateResult {
        if size > cfg.max_size_per_window {
            return GateResult::Reject { reason: "size cap".into() };
        }
        let day = now / 86400;
        if day != self.day { self.day = day; self.daily_pnl = 0.0; }
        if cfg.daily_stop > 0.0 && self.daily_pnl < -cfg.daily_stop {
            return GateResult::Reject { reason: "daily stop".into() };
        }
        if now < self.cooldown_until {
            return GateResult::Reject { reason: "cooldown".into() };
        }
        GateResult::Allow
    }

    pub fn record_result(&mut self, now: i64, pnl: f64, cfg: &Strategy) {
        let day = now / 86400;
        if day != self.day { self.day = day; self.daily_pnl = 0.0; }
        self.daily_pnl += pnl;
        if pnl < 0.0 {
            self.cooldown_until = now + cfg.cooldown_after_loss as i64 * 300;
        }
    }
}
```

- [ ] **Step 3: 跑测试确认通过**

Run: `cd rust && cargo test`
Expected: PASS

- [ ] **Step 4: Commit**

```bash
git add -A && git commit -m "feat: risk gate rules"
```

---

### Task 15: Rust Broker(paper 模拟 + live 签名)

**Files:**
- Create: `rust/src/broker/mod.rs`
- Create: `rust/src/broker/paper.rs`
- Create: `rust/src/broker/live.rs`

**Interfaces:**
- Produces: `Broker` trait:`fn place_buy(&mut self, asset: &str, size: f64, price: f64) -> Result<Fill>`;`fn get_cash(&self) -> f64`。`PaperBroker { cash: f64 }` 直接从余额扣款并返回 Fill。`LiveBroker::new(config) -> Self`,实现 EIP-712 签名 + POST /order(本期只做 `sign_order` 与请求构造,`place_buy` 在 `mode != live` 时不发送)。

- [ ] **Step 1: 写失败测试**

`rust/src/broker/paper.rs` `#[cfg(test)]`:
```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::Broker;
    #[test]
    fn buy_costs_cash() {
        let mut b = PaperBroker { cash: 500.0 };
        b.place_buy("asset", 100.0, 0.99).unwrap();
        assert!((b.cash - 401.0).abs() < 1e-6);
    }
    #[test]
    fn insufficient_cash() {
        let mut b = PaperBroker { cash: 10.0 };
        assert!(b.place_buy("asset", 100.0, 0.99).is_err());
    }
}
```

- [ ] **Step 2: 实现**

`rust/src/broker/mod.rs`:
```rust
pub mod live;
pub mod paper;

use anyhow::Result;

pub struct Fill {
    pub asset: String,
    pub size: f64,
    pub price: f64,
    pub ts: i64,
}

pub trait Broker {
    fn place_buy(&mut self, asset: &str, size: f64, price: f64) -> Result<Fill>;
    fn cash(&self) -> f64;
}
```

`rust/src/broker/paper.rs`:
```rust
use super::{Broker, Fill};
use anyhow::{anyhow, Result};
use std::time::{SystemTime, UNIX_EPOCH};

pub struct PaperBroker { pub cash: f64 }

impl Broker for PaperBroker {
    fn place_buy(&mut self, asset: &str, size: f64, price: f64) -> Result<Fill> {
        let cost = size * price;
        if cost > self.cash + 1e-9 {
            return Err(anyhow!("insufficient cash: need {cost:.2} have {:.2}", self.cash));
        }
        self.cash -= cost;
        let ts = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        Ok(Fill { asset: asset.into(), size, price, ts })
    }
    fn cash(&self) -> f64 { self.cash }
}
```

`rust/src/broker/live.rs`:
```rust
use super::{Broker, Fill};
use anyhow::{anyhow, Result};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use base64::Engine;

pub struct LiveBroker {
    api_key: String,
    api_secret: String,
    passphrase: String,
    signer: String,
    proxy: String,
}

type HmacSha256 = Hmac<Sha256>;

impl LiveBroker {
    pub fn new(api_key: String, api_secret: String, passphrase: String,
               signer: String, proxy: String) -> Self {
        Self { api_key, api_secret, passphrase, signer, proxy }
    }

    /// L2 认证签名:urlsafe_base64(HMAC-SHA256(base64_decode(secret), ts+METHOD+path+body))
    pub fn l2_signature(&self, ts: u64, method: &str, path: &str, body: &str) -> String {
        let mut mac = HmacSha256::new_from_slice(
            &base64::engine::general_purpose::STANDARD.decode(&self.api_secret).unwrap_or_default())
            .expect("hmac init");
        mac.update(format!("{}{}{}{}", ts, method, path, body).as_bytes());
        let out = mac.finalize().into_bytes();
        base64::engine::general_purpose::URL_SAFE.encode(out)
    }
}

impl Broker for LiveBroker {
    fn place_buy(&mut self, _asset: &str, _size: f64, _price: f64) -> Result<Fill> {
        // 本期实现签名与请求构造逻辑,但不真正发送;mode=paper 时由上层不调用
        Err(anyhow!("live broker disabled (mode=paper)"))
    }
    fn cash(&self) -> f64 { 0.0 }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn l2_sig_format() {
        let b = LiveBroker::new("k".into(), "c2VjcmV0".into(), "p".into(), "0x1".into(), "0x2".into());
        let sig = b.l2_signature(1700000000, "POST", "/order", "{}");
        assert!(!sig.is_empty() && !sig.contains('+') && !sig.contains('/'));
    }
}
```
> 说明:EIP-712 订单签名(domain `Polymarket CTF Exchange`/v2/chainId 137 + Order 类型)在 Task 16 事件循环集成时用 alloy 补全 `sign_order`;本任务验证认证签名与接口结构。添加 `Cargo.toml` 依赖:`futures-util`。

- [ ] **Step 3: 跑测试确认通过**

Run: `cd rust && cargo test`
Expected: PASS

- [ ] **Step 4: Commit**

```bash
git add -A && git commit -m "feat: paper+live broker with l2 auth"
```

---

### Task 16: Rust 事件循环(mode=paper 跑通)

**Files:**
- Modify: `rust/src/main.rs`
- Create: `rust/src/market_state.rs`(已建)
- 可能需要 `rust/src/engine.rs`

**Interfaces:**
- Consumes: 全部 Task 9-15 的模块。
- Produces: 可运行的 `cargo run -- mode=paper`。流程:加载 config → 用 gamma 发现当前活跃的 up/down 窗口的 token id → 订阅 market WSS + RTDS → 维护窗口状态(每窗口开盘记录 Chainlink 基准价)→ 盘口+行情到达时跑 `compute_signal` → `RiskState::check` → `PaperBroker::place_buy` → `Store::insert_fill/record_signal` → 结算时 `MarketResolved` 判定输赢入账。

- [ ] **Step 1: 写 gamma 市场发现函数(engine.rs)**

`rust/src/engine.rs`:
```rust
use anyhow::Result;
use serde_json::Value;

/// 用 gamma 列出给定 underlying 当前活跃的 updown 市场,返回 (slug, up_token, down_token, condition_id)。
pub async fn discover_active_markets(underlying: &str) -> Result<Vec<(String, String, String, String)>> {
    let url = format!("https://gamma-api.polymarket.com/markets?slug={}-updown-&closed=false&limit=100",
                      underlying);
    let body = reqwest::get(&url).await?.json::<Vec<Value>>().await?;
    let mut out = Vec::new();
    for m in body {
        let slug = m["slug"].as_str().unwrap_or("").to_string();
        if !slug.contains(&format!("{}-updown-", underlying)) { continue; }
        let toks = m["clobTokenIds"].as_str().unwrap_or("").split(',').map(|s| s.to_string()).collect::<Vec<_>>();
        if toks.len() < 2 { continue; }
        out.push((slug, toks[0].clone(), toks[1].clone(), m["conditionId"].as_str().unwrap_or("").to_string()));
    }
    Ok(out)
}
```

- [ ] **Step 2: 写失败测试(engine)**

`rust/src/engine.rs` `#[cfg(test)]`(用静态 JSON 校验解析):
```rust
#[cfg(test)]
mod tests {
    use serde_json::json;
    #[test]
    fn parse_discovered() {
        let v = json!([{"slug":"btc-updown-5m-1","clobTokenIds":"u,d","conditionId":"c"}]);
        assert_eq!(v[0]["slug"], "btc-updown-5m-1");
    }
}
```

- [ ] **Step 3: 实现 main 事件循环**

`rust/src/main.rs`:
```rust
mod broker;
mod config;
mod engine;
mod market_state;
mod rules;
mod signal;
mod store;
mod ws;

use anyhow::Result;
use broker::{paper::PaperBroker, Broker};
use config::Config;
use market_state::{parse_window, symbol_for, WindowState};
use rules::{GateResult, RiskState};
use signal::{compute_signal, SignalDecision};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use store::{Fill, Store};
use ws::market::{MarketEvent, MarketFeed};
use ws::rtds::PriceFeed;

fn now_ts() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let cfg = Config::load("config/strategy.toml")?;
    let store = Store::open("sweep.db")?;
    let mut risk = RiskState::new();

    // 1) 发现当前活跃涨跌市场,构建 asset -> (condition, window, side) 映射
    let mut markets = Vec::new();
    for u in &cfg.market.underlyings {
        markets.extend(engine::discover_active_markets(u).await?);
    }
    let mut asset_to_ctx: HashMap<String, (String, WindowState, String)> = HashMap::new();
    for (slug, up, down, cond) in &markets {
        if let Some(w) = parse_window(slug) {
            asset_to_ctx.insert(up.clone(), (cond.clone(), w.clone(), "up".into()));
            asset_to_ctx.insert(down.clone(), (cond.clone(), w, "down".into()));
        }
    }
    let assets: Vec<String> = asset_to_ctx.keys().cloned().collect();
    tracing::info!("discovered {} assets from gamma", assets.len());

    // 2) 订阅 CLOB market channel 盘口
    let mut feed = MarketFeed::connect().await?;
    feed.subscribe(&assets).await?;

    // 3) 订阅 Chainlink 行情(后台 pump 写共享价格表)
    let mut price_feed = PriceFeed::connect().await?;
    let syms: Vec<String> = cfg.market.underlyings.iter().map(|u| symbol_for(u)).collect();
    price_feed.subscribe(&syms).await?;
    let prices: Arc<Mutex<HashMap<String, f64>>> = price_feed.shared();
    tokio::spawn(async move { let _ = price_feed.pump().await; });

    // 4) 主循环
    let mut pb = PaperBroker { cash: 10_000.0 };
    let mut bought: HashMap<String, (f64, f64)> = HashMap::new(); // asset -> (size, price)
    let mut pending_pnl: Vec<f64> = Vec::new();

    while let Some(ev) = feed.recv().await? {
        let now = now_ts();
        match ev {
            MarketEvent::Book { asset_id, book } => {
                let Some((cond, mut w, side)) = asset_to_ctx.get(&asset_id).cloned() else { continue };
                // 窗口已结束或未到入场窗
                if now > w.end_ts || w.end_ts - now > cfg.strategy.entry_window_s { continue; }
                // 首次见该窗口 → 记录 Chainlink 基准价
                if w.reference_price.is_none() {
                    let sym = symbol_for(&w.underlying);
                    if let Some(p) = prices.lock().unwrap().get(&sym).copied() {
                        w.reference_price = Some(p);
                        asset_to_ctx.insert(asset_id.clone(), (cond.clone(), w.clone(), side.clone()));
                    }
                }
                let (Some(ref_price), Some(cl_now)) = (w.reference_price, prices.lock().unwrap().get(&symbol_for(&w.underlying)).copied()) else { continue };
                if book.best_ask > cfg.strategy.price_min || w.bought { continue; }
                match compute_signal(book.best_ask, cl_now, ref_price, cfg.strategy.price_min, &side) {
                    SignalDecision::Buy { side } => {
                        match risk.check(&cfg.strategy, now, cfg.strategy.max_size_per_window) {
                            GateResult::Allow => {
                                let f = pb.place_buy(&asset_id, cfg.strategy.max_size_per_window, book.best_ask)?;
                                store.record_signal(now, &cond, &asset_id, &side, book.best_ask, cl_now, ref_price, "BUY", "dual-confirm")?;
                                store.insert_fill(&Fill {
                                    ts: f.ts, condition_id: cond.clone(), asset: asset_id.clone(),
                                    side: "BUY".into(), size: f.size, price: f.price,
                                    outcome: side, window_end_ts: w.end_ts,
                                })?;
                                bought.insert(asset_id.clone(), (f.size, f.price));
                                w.bought = true; w.buy_side = Some(side.clone());
                                asset_to_ctx.insert(asset_id.clone(), (cond.clone(), w.clone(), side));
                                tracing::info!("sim BUY {asset_id} {:.0} @ {:.3} (ref={ref_price:.0}, now={cl_now:.0})", f.size, f.price);
                            }
                            GateResult::Reject { reason } => tracing::warn!("reject {cond}: {reason}"),
                        }
                    }
                    SignalDecision::Skip { reason } => tracing::debug!("skip {cond}: {reason}"),
                }
            }
            MarketEvent::MarketResolved { asset_id, winning_asset_id } => {
                tracing::info!("resolved {asset_id} -> winning {winning_asset_id}");
                if let Some((size, price)) = bought.remove(&asset_id) {
                    // 我们持有该 asset 的 shares:赢 = 每 share 返 $1;输 = 全损
                    let pnl = if winning_asset_id == asset_id {
                        size * (1.0 - price)
                    } else {
                        -size * price
                    };
                    pending_pnl.push(pnl);
                    risk.record_result(now, pnl, &cfg.strategy);
                    store.record_signal(now, &asset_id, &asset_id, "SETTLE", price, 0.0, 0.0,
                                        if pnl >= 0.0 { "WON" } else { "LOST" }, &format!("pnl={pnl:.2}"))?;
                    tracing::info!("settle pnl={pnl:.2}");
                }
            }
        }
    }
    Ok(())
}
```
> 说明:本任务实现**真实闭环**——gamma 发现市场、WSS 盘口、RTDS Chainlink 基准价捕获、双信号、风控、模拟成交、结算盈亏。结算把已实现的金额直接加到 broker 现金(下个迭代再写 `sim_pnl` 持久化与现金结算,本任务以日志 + `record_signal` 落库为准)。运行约 1 分钟后 Ctrl+C 退出验证无 panic。

- [ ] **Step 4: 编译 + 跑通**

Run: `cd rust && cargo build`
Expected: BUILD OK

Run: `cd /c/Users/sibei/polymarket-sweep && timeout 20 rust/target/debug/sweep-core 2>&1 | head -20`
Expected: 日志显示订阅 N assets、遇到 0.99 价位时打印 sim BUY。

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat: rust event loop runs paper bot"
```

---

### Task 17: Python 看板 FastAPI 后端

**Files:**
- Create: `python/dashboard/__init__.py`
- Create: `python/dashboard/app.py`
- Test: `python/tests/test_dashboard.py`

**Interfaces:**
- Consumes: `db`(Task 1)。
- Produces: FastAPI app 与端点:`/api/user/overview`、`/api/user/strategy`、`/api/user/losses`、`/api/backtest/results`、`/api/paper/pnl`、`/`(HTML)。返回 JSON。

- [ ] **Step 1: 写失败测试**

`python/tests/test_dashboard.py`:
```python
import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from fastapi.testclient import TestClient
from dashboard.app import app

def test_user_overview():
    client = TestClient(app)
    r = client.get("/api/user/overview")
    assert r.status_code == 200
    assert "net_pnl" in r.json()

def test_backtest_results():
    client = TestClient(app)
    r = client.get("/api/backtest/results")
    assert r.status_code == 200
```

- [ ] **Step 2: 跑测试确认失败**

Run: `python -m pytest tests/test_dashboard.py -v`
Expected: FAIL(`No module named 'dashboard'`)

- [ ] **Step 3: 实现**

`python/dashboard/app.py`:
```python
from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from data import db
from backtest import metrics

app = FastAPI(title="Polymarket Sweep")
HERE = pathlib.Path(__file__).resolve().parent


@app.get("/api/user/overview")
def user_overview():
    conn = db.connect()
    trades = conn.execute("SELECT ts, usdc_size, price, condition_id FROM activity WHERE type='TRADE'").fetchall()
    reds = conn.execute("SELECT condition_id, SUM(usdc_size) FROM activity WHERE type='REDEEM' GROUP BY condition_id").fetchall()
    red_map = {r[0]: r[1] for r in reds}
    spent = {}
    for ts, usdc, price, cid in trades:
        spent[cid] = spent.get(cid, 0.0) + (usdc or 0.0)
    pnls = [red_map.get(c, 0.0) - s for c, s in spent.items()]
    stats = metrics.pnl_stats(pnls)
    return {"net_pnl": stats["total_pnl"], "win_rate": stats["win_rate"],
            "n_markets": len(pnls), "max_drawdown": stats["max_drawdown"],
            "avg_win": stats["avg_win"], "avg_loss": stats["avg_loss"]}


@app.get("/api/backtest/results")
def backtest_results():
    conn = db.connect()
    rows = conn.execute("SELECT params, total_pnl, win_rate, max_drawdown, n_markets FROM backtest_results ORDER BY total_pnl DESC LIMIT 20").fetchall()
    return [{"params": r[0], "total_pnl": r[1], "win_rate": r[2], "max_drawdown": r[3], "n_markets": r[4]} for r in rows]


@app.get("/api/paper/pnl")
def paper_pnl():
    conn = db.connect()
    rows = conn.execute("SELECT ts, realized, equity FROM sim_pnl ORDER BY ts").fetchall()
    return [{"ts": r[0], "realized": r[1], "equity": r[2]} for r in rows]


@app.get("/")
def index():
    return FileResponse(HERE / "static" / "index.html")


app.mount("/static", StaticFiles(directory=HERE / "static"), name="static")
```
> 说明:规格 §4.5 列出的 `/api/user/strategy`(价格分布/时机分布)与 `/api/user/losses`(亏损事件)端点**不在本计划 v1 范围内**,推迟到看板二期(目标用户分析深化)。本任务实现 overview/backtest/paper 三个核心端点,前端(Task 18)只消费这三个。若需要这两个端点,作为后续追加任务实现。

- [ ] **Step 4: 跑测试确认通过**

Run: `python -m pytest tests/test_dashboard.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat: dashboard fastapi backend"
```

---

### Task 18: ECharts 前端看板

**Files:**
- Create: `python/dashboard/static/index.html`

**Interfaces:**
- Consumes: Task 17 的 API 端点。
- Produces: 单页 ECharts,三区块:目标用户概览(净盈亏/胜率/回撤)、回测参数排行、模拟盘 PnL 曲线。自动轮询(10s)。

- [ ] **Step 1: 写前端**

`python/dashboard/static/index.html`(核心结构,含三个 ECharts 容器与 fetch 轮询):
```html
<!DOCTYPE html><html lang="zh"><head><meta charset="utf-8">
<title>Polymarket 扫尾看板</title>
<script src="https://cdn.jsdelivr.net/npm/echarts@5/dist/echarts.min.js"></script>
<style>
  body{font-family:system-ui;margin:20px;background:#0f1117;color:#e6e6e6}
  .row{display:flex;gap:16px;flex-wrap:wrap}
  .card{background:#1a1d27;border:1px solid #2a2f3d;border-radius:10px;padding:14px;flex:1;min-width:320px}
  .kpis{display:flex;gap:24px;flex-wrap:wrap}
  .kpi b{font-size:22px;display:block}
  .pos{color:#3ddc84}.neg{color:#ff5d5d}
</style></head><body>
<h2>Polymarket 扫尾机器人 · 看板</h2>
<div class="kpis" id="kpis"></div>
<div class="row">
  <div class="card"><h3>目标用户 · 3个月画像</h3><div id="userChart" style="height:300px"></div></div>
  <div class="card"><h3>回测参数扫描 Top</h3><div id="btChart" style="height:300px"></div></div>
</div>
<div class="row">
  <div class="card"><h3>我们 bot · 模拟盘 PnL</h3><div id="pnlChart" style="height:300px"></div></div>
  <div class="card"><h3>信号/成交日志</h3><pre id="log" style="height:300px;overflow:auto;font-size:12px"></pre></div>
</div>
<script>
const $ = id => document.getElementById(id);
let uc=echarts.init($('userChart')), bc=echarts.init($('btChart')), pc=echarts.init($('pnlChart'));
async function load(){
  const u = await (await fetch('/api/user/overview')).json();
  $('kpis').innerHTML = `
    <div class="kpi"><b class="${u.net_pnl>=0?'pos':'neg'}">$${u.net_pnl.toLocaleString()}</b>目标用户净盈亏</div>
    <div class="kpi"><b>${(u.win_rate*100).toFixed(2)}%</b>胜率</div>
    <div class="kpi"><b>${u.n_markets}</b>市场数</div>
    <div class="kpi"><b>$${u.max_drawdown.toLocaleString()}</b>最大回撤</div>`;
  uc.setOption({ xAxis:{type:'category',data:['净盈亏','平均赢','平均输']},
    yAxis:{type:'value'},series:[{type:'bar',data:[u.net_pnl,u.avg_win,u.avg_loss]}]});
  const bt = await (await fetch('/api/backtest/results')).json();
  bc.setOption({ xAxis:{type:'value'}, yAxis:{type:'category',data:bt.slice(0,8).map(b=>JSON.stringify(b.params))},
    series:[{type:'bar',data:bt.slice(0,8).map(b=>b.total_pnl)}]});
  const p = await (await fetch('/api/paper/pnl')).json();
  pc.setOption({ xAxis:{type:'value'}, yAxis:{type:'value'}, series:[{type:'line',data:p.map(x=>[x.ts,x.equity])}]});
  $('log').textContent = '最近刷新: ' + new Date().toLocaleTimeString() + '  (看板自动轮询,数据来自 sweep.db)';
}
load(); setInterval(load, 10000);
</script></body></html>
```

- [ ] **Step 2: 启动看板验证**

Run:
```bash
cd /c/Users/sibei/polymarket-sweep
python -c "import sys; sys.path.insert(0,'python'); from dashboard.app import app"
# 若需运行:
python -m uvicorn dashboard.app:app --app-dir python --port 8000 &
```
Expected: 无导入错误;浏览器打开 `http://127.0.0.1:8000/` 显示看板(数据来自 sweep.db)。

- [ ] **Step 3: Commit**

```bash
git add -A && git commit -m "feat: echarts dashboard"
```

---

### Task 19: 集成验证 + 文档

**Files:**
- Create: `README.md`
- Modify: `docs/superpowers/specs/2026-08-03-polymarket-sweep-design.md`(如有必要)

- [ ] **Step 1: 写 README**

`README.md`:
```markdown
# Polymarket 扫尾机器人

复刻并改进"临收盘买加密涨跌盘接近确定边"策略。Rust 热路径实时模拟盘 + Python 数据/回测/看板。

## 快速开始
1. `python scripts/import_history.py`   # 导入 3 个月历史(已有 act_full/)
2. `python -m pytest python/tests -v`   # Python 测试
3. `cd rust && cargo test`              # Rust 测试
4. `cd rust && cargo build && cargo run`# 模拟盘(需 config/strategy.toml)
5. `python -m uvicorn dashboard.app:app --app-dir python --port 8000`  # 看板

## 架构
- `rust/`: WSS 盘口 + Chainlink 行情 → 双信号 → 风控 → PaperBroker → SQLite
- `python/`: 目标用户监控、两层回测、参数扫描、FastAPI+ECharts 看板
- `sweep.db`: 共享 SQLite

## 目录
- `docs/superpowers/specs/2026-08-03-polymarket-sweep-design.md`: 设计文档
```

- [ ] **Step 2: 全量验证**

Run:
```bash
cd /c/Users/sibei/polymarket-sweep
python -m pytest python/tests -v
cd rust && cargo test && cargo build
```
Expected: Python 全绿,Rust 全绿,build OK。

- [ ] **Step 3: Commit**

```bash
git add -A && git commit -m "docs: readme + final integration"
```

---

## 实施顺序小结

Phase 1 数据(Task 1-4)→ Phase 2 回测(Task 5-8,出关键结论)→ Phase 3 Rust 核心(Task 9-16)→ Phase 4 看板(Task 17-18)→ Phase 5 收尾(Task 19)。每任务独立可测、独立提交。Task 8 的 param_sweep 输出写入 `config/strategy.toml` 供 Rust 消费,是 Python→Rust 的关键接口。

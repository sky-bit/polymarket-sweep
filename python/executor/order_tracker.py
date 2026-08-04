"""订单生命周期状态机 + SQLite 持久化 + 崩溃恢复 + 幂等。单写者=本模块。"""
from __future__ import annotations

import sqlite3
import threading
import time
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
  updated_ts INTEGER NOT NULL,
  exchange_order_id TEXT DEFAULT ''
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_live_orders_active_cond
  ON live_orders(condition_id)
  WHERE status IN ('SUBMITTED','OPEN','PARTIAL');
"""

# 合法状态迁移(源 → 目标集合)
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
_ACTIVE = {"SUBMITTED", "OPEN", "PARTIAL"}
# update() 允许更新的列(防字段名注入:列名是拼接的,必须白名单)。
_UPDATE_FIELDS = {"status", "filled_size", "avg_price", "tif", "exchange_order_id", "size", "price"}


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
    exchange_order_id: str = ""  # 真实 CLOB 单号(cancel/reconcile 用);下单前为空


def _row_to_record(row) -> OrderRecord:
    return OrderRecord(*row)


class OrderTracker:
    def __init__(self, db_path: Path):
        self.db_path = Path(db_path)
        # 单进程多线程(FastAPI uvicorn 线程池): submit/update 的 read-modify-write 用锁串行化
        self._lock = threading.Lock()
        conn = self._conn()
        try:
            conn.executescript(LIVE_ORDERS_SCHEMA)
            # 老开发库幂等迁移:旧表无 exchange_order_id 列 → ALTER 补上(新表已含,跳过)
            cols = {r["name"] for r in conn.execute("PRAGMA table_info(live_orders)")}
            if "exchange_order_id" not in cols:
                conn.execute("ALTER TABLE live_orders ADD COLUMN exchange_order_id TEXT DEFAULT ''")
            conn.commit()
        finally:
            conn.close()

    def _conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def submit(self, condition_id: str, token_id: str, size: float, price: float,
               tif: str, entry_ts: int) -> OrderRecord:
        with self._lock:  # check-and-insert 原子化,防止同 condition 并发活单
            conn = self._conn()
            try:
                existing = conn.execute(
                    "SELECT * FROM live_orders WHERE condition_id=? AND status IN ('SUBMITTED','OPEN','PARTIAL')",
                    (condition_id,),
                ).fetchone()
                if existing:
                    raise DuplicateOrder(f"condition {condition_id} already has active order {existing['order_id']}")
                order_id = f"{condition_id}-{entry_ts}"
                try:
                    conn.execute(
                        "INSERT INTO live_orders"
                        " (order_id, condition_id, token_id, side, size, price, status, filled_size,"
                        "  avg_price, tif, entry_ts, updated_ts, exchange_order_id)"
                        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (order_id, condition_id, token_id, "BUY", size, price, "SUBMITTED", 0.0, 0.0, tif,
                         entry_ts, entry_ts, ""),
                    )
                except sqlite3.IntegrityError as exc:  # 兜底: partial unique index 捕获并发/同entry_ts重复
                    raise DuplicateOrder(f"condition {condition_id} already has active order (concurrent)") from exc
                conn.commit()
                return _row_to_record(conn.execute("SELECT * FROM live_orders WHERE order_id=?", (order_id,)).fetchone())
            finally:
                conn.close()

    def update(self, order_id: str, force: bool = False, **fields) -> OrderRecord:
        """更新订单字段。`force=True` 时跳过状态迁移校验——对账要把记录对齐到
        交易所真实状态(如 FAILED→FILLED 采纳实际成交、FAILED→REFUNDED 释放条件),这些
        不是正常生命周期路径,但必须能写。"""
        with self._lock:  # read-modify-write 原子化
            conn = self._conn()
            try:
                row = conn.execute("SELECT * FROM live_orders WHERE order_id=?", (order_id,)).fetchone()
                if row is None:
                    raise KeyError(f"no order {order_id}")
                cur = _row_to_record(row)
                unknown = [k for k in fields if k not in _UPDATE_FIELDS]
                if unknown:
                    raise ValueError(f"unknown update fields: {unknown}")
                if "status" in fields:
                    nxt = fields["status"].upper()
                    if not force and nxt not in _TRANSITIONS[cur.status]:
                        raise ValueError(f"invalid transition {cur.status} -> {nxt}")
                    fields = {**fields, "status": nxt}  # 落库前归一化,保证 DB 内 status 全大写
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

    def any_for_condition(self, condition_id: str) -> OrderRecord | None:
        """任意状态(含 FILLED/FAILED/CANCELLED)的既有记录。

        /order 预留预检用:同 condition 一旦出现过订单,串行重放或并发重复都在真实下单
        之前被拦截 → 任何失败路径都不可能建仓。
        """
        conn = self._conn()
        try:
            row = conn.execute(
                "SELECT * FROM live_orders WHERE condition_id=? ORDER BY rowid LIMIT 1",
                (condition_id,),
            ).fetchone()
            return _row_to_record(row) if row else None
        finally:
            conn.close()

    def needs_redeem(self) -> list[OrderRecord]:
        """FILLED 且未 REDEEMED 的行(对账采纳的 FILLED 也在此,周期自动赎回用)。"""
        conn = self._conn()
        try:
            rows = conn.execute("SELECT * FROM live_orders WHERE status='FILLED'").fetchall()
            return [_row_to_record(r) for r in rows]
        finally:
            conn.close()

    def all_exchange_order_ids(self) -> set[str]:
        """所有 tracker 行的真实 CLOB 单号(对账 remote 判定"已知"用)。"""
        conn = self._conn()
        try:
            rows = conn.execute(
                "SELECT exchange_order_id FROM live_orders WHERE exchange_order_id != ''"
            ).fetchall()
            return {r["exchange_order_id"] for r in rows}
        finally:
            conn.close()

    def all_open(self) -> list[OrderRecord]:
        conn = self._conn()
        try:
            rows = conn.execute("SELECT * FROM live_orders WHERE status IN ('SUBMITTED','OPEN','PARTIAL')").fetchall()
            return [_row_to_record(r) for r in rows]
        finally:
            conn.close()

    def needs_reconcile(self) -> list[OrderRecord]:
        """需对账的行:活动态 + **所有 FAILED**。
        FAILED 一律复核(不只空单号):下单响应可能误判 FAILED 但实际已成交(如市价单
        size_matched 未解析 → filled=0),带真实单号的 FAILED 也必须用 get_order 复核。
        复核后:确认零成交(refunded/expired)→ 保持 FAILED;实际成交(MATCHED)→ 采纳 FILLED。
        """
        conn = self._conn()
        try:
            rows = conn.execute(
                "SELECT * FROM live_orders WHERE status IN ('SUBMITTED','OPEN','PARTIAL','FAILED')"
            ).fetchall()
            return [_row_to_record(r) for r in rows]
        finally:
            conn.close()

    def reconcile_startup(self, fetcher: Callable[[str], str]) -> int:
        """把 crash 遗留的 SUBMITTED 对账为 OPEN/FAILED。

        fetcher(exchange_order_id) -> 'OPEN'|'...':收的是**真实 CLOB 单号**
        (exchange_order_id)。合成 id(condition_id-entry_ts)真实 CLOB 无法解析,
        会 404 → 把仍在市场上的活单误判 FAILED。老行无真实单号时回退合成 id。
        """
        n = 0
        for rec in self.all_open():
            if rec.status != "SUBMITTED":
                continue
            real_id = rec.exchange_order_id or rec.order_id
            live = fetcher(real_id)
            self.update(rec.order_id, status="OPEN" if live == "OPEN" else "FAILED")
            n += 1
        return n

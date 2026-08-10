#!/usr/bin/env python3
"""裁剪 sweep.db 中 signals 表的 SKIP 日志行,把表体积锁在可控范围。

背景(2026-08-10):comeback 引擎每 book 事件写一条 *_SKIP 信号日志,曾达 ~10 条/秒,
signals 表 44h 攒 157 万行 / 626MB,看板 N+1 全表扫退化到 ~8s。SKIP 行只喂看板
gates 面板(计数 + 最近 20 条),是纯日志。本脚本把 decision LIKE '%_SKIP%' 的行
裁剪到最近 KEEP_SKIP_ROWS 条,保留 WON/LOST/REFUND/_PEND 全部。VACUUM 压缩后
DB 从数百 MB 缩到几十 MB。

配套修复(见 git 历史 / db.py SCHEMA):
  - idx_signals_cond_side (condition_id, side):看板 stats/trades N+1 不再全表扫
  - idx_signals_ts (ts):gates 最近 N 条 + 本脚本裁剪用
  - rust main.rs 信号日志节流:每窗口每路只记一条 SKIP(源头减量 ~850K行/天→~8K行/天)

用法:
  python scripts/prune_signals.py            # 保留最近 150K 条 SKIP + VACUUM
  python scripts/prune_signals.py --keep 50000 --no-vacuum
调度:Windows 任务计划每日运行(防回归),见 README / 任务计划 prune_signals。
"""
import argparse
import sqlite3
import sys
import time
from pathlib import Path

DB_PATH = Path(__file__).resolve().parents[1] / "sweep.db"
KEEP_SKIP_ROWS = 150_000
BATCH = 50_000


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--keep", type=int, default=KEEP_SKIP_ROWS,
                    help="保留最近 N 条 SKIP 行(默认 %(default)s)")
    ap.add_argument("--no-vacuum", action="store_true", help="跳过 VACUUM")
    args = ap.parse_args()

    conn = sqlite3.connect(DB_PATH, timeout=60)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")

    # 幂等补索引(engine 用 Rust 自有 schema,不会建 python 侧索引)。
    conn.execute("CREATE INDEX IF NOT EXISTS idx_signals_cond_side ON signals(condition_id, side)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_signals_ts ON signals(ts)")

    row = conn.execute(
        "SELECT ts FROM signals WHERE decision LIKE '%_SKIP%' "
        "ORDER BY ts DESC LIMIT 1 OFFSET ?", [args.keep]
    ).fetchone()
    if row is None:
        print(f"SKIP 行不足 {args.keep} 条,无需清理")
        conn.close()
        return 0

    cutoff = row[0]
    total_skip = conn.execute(
        "SELECT COUNT(*) FROM signals WHERE decision LIKE '%_SKIP%'"
    ).fetchone()[0]
    del_n = conn.execute(
        "SELECT COUNT(*) FROM signals WHERE decision LIKE '%_SKIP%' AND ts < ?",
        [cutoff],
    ).fetchone()[0]
    print(f"SKIP 总数 {total_skip:,} · 保留 {args.keep:,}(ts>={cutoff}) · 待删 {del_n:,}")

    deleted = 0
    while True:
        cur = conn.execute(
            "DELETE FROM signals WHERE id IN ("
            "  SELECT id FROM signals WHERE decision LIKE '%_SKIP%' AND ts < ? LIMIT ?)",
            [cutoff, BATCH],
        )
        n = cur.rowcount
        if n == 0:
            break
        deleted += n
        conn.commit()
    if deleted:
        print(f"已删 {deleted:,} 行")

    if not args.no_vacuum:
        print("VACUUM ...")
        t0 = time.time()
        conn.execute("VACUUM")
        print(f"VACUUM 完成 {time.time() - t0:.1f}s")

    print(f"sweep.db = {DB_PATH.stat().st_size / 1e6:.1f} MB")
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())

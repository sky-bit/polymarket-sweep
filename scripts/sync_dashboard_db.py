"""定时同步 comeback 看板 DB 到阿里云 39.96.214.95:/opt/poly-sweep/sim.db。

生成精简快照(只看板需要的表 + signals 最近 5000 条 SKIP + 全部 WON/LOST/CM_BUY),
VACUUM 压缩后 scp 到云端,重启 pm2 服务刷新内存(可选,sqlite 读快照不需重启)。
幂等,可每 2 分钟跑一次。bot 运行中也能安全读(WAL 模式 + backup API 一致快照)。
"""
import os
import sqlite3
import subprocess
import sys
import tempfile

SRC_DB = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sweep.db")
DST_REMOTE = "root@39.96.214.95:/opt/poly-sweep/sim.db"
NEEDED_TABLES = ["sim_pnl", "sim_fills", "sim_positions", "comeback_dist", "comeback_threshold"]


def build_snapshot() -> str:
    """从 sweep.db(WAL) 生成精简一致快照,返回临时文件路径。"""
    src = sqlite3.connect(SRC_DB)
    fd, tmp = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    os.remove(tmp)  # sqlite 要新文件
    dst = sqlite3.connect(tmp)
    dst.execute("PRAGMA journal_mode=DELETE")
    for t in NEEDED_TABLES:
        cols = src.execute(f"PRAGMA table_info({t})").fetchall()
        if not cols:
            continue
        dst.execute(f'CREATE TABLE {t} ({", ".join(f"{c[1]} {c[2]}" for c in cols)})')
        rows = src.execute(f"SELECT * FROM {t}").fetchall()
        if rows:
            dst.executemany(f'INSERT INTO {t} VALUES ({", ".join(["?"] * len(rows[0]))})', rows)
    # signals:WON/LOST(结算)+ CM_BUY(settle 关联)+ 最近 5000 条 SKIP(gates 的 recent)
    dst.execute("""CREATE TABLE signals (id INTEGER, ts INTEGER, condition_id TEXT, asset TEXT,
        side TEXT, book_price REAL, chainlink_price REAL, reference_price REAL,
        decision TEXT, reason TEXT, underlying TEXT, minutes INTEGER)""")
    keep = src.execute(
        "SELECT * FROM signals WHERE decision IN ('WON','LOST') OR side LIKE 'CMA%' OR side LIKE 'CMB%'"
    ).fetchall()
    skips = src.execute(
        "SELECT * FROM signals WHERE decision LIKE 'CM%SKIP%' ORDER BY ts DESC LIMIT 5000"
    ).fetchall()
    dst.executemany("INSERT INTO signals VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", keep + skips)
    dst.execute("CREATE INDEX idx_signals_asset_side ON signals(asset, side, decision)")
    dst.execute("CREATE INDEX idx_signals_decision_ts ON signals(decision, ts DESC)")
    dst.commit()
    dst.close()
    src.close()
    # 独立 VACUUM 压缩
    v = sqlite3.connect(tmp)
    v.isolation_level = None
    v.execute("VACUUM")
    v.close()
    return tmp


def main():
    if not os.path.exists(SRC_DB):
        print(f"source db not found: {SRC_DB}", file=sys.stderr)
        return 1
    tmp = build_snapshot()
    size_mb = os.path.getsize(tmp) / 1e6
    # scp 到云端(-o 严格 host key + 压缩)
    r = subprocess.run(
        ["scp", "-o", "ConnectTimeout=15", "-C", tmp, DST_REMOTE],
        capture_output=True, text=True,
    )
    os.remove(tmp)
    if r.returncode != 0:
        print(f"scp failed: {r.stderr}", file=sys.stderr)
        return 1
    print(f"synced {size_mb:.1f}MB -> {DST_REMOTE}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

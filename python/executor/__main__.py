"""CLI 入口:python -m executor --host 127.0.0.1 --port 8899 [--real]
生产主机需要 ALLOW_REAL=1(env)且 --real(CLI)双确认。"""
from __future__ import annotations

import argparse
import sys


def main() -> int:
    parser = argparse.ArgumentParser(prog="executor")
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--env", default=None,
                        help="额外加载指定 .env 文件(默认加载项目根 .env.executor;不覆盖已有环境变量)")
    parser.add_argument("--real", action="store_true", help="允许连接生产 CLOB(仍需 ALLOW_REAL=1)")
    args = parser.parse_args()

    from dotenv import load_dotenv
    from executor.config import PROD_HOSTS, load_config
    from executor.client import Executor
    from executor.order_tracker import OrderTracker
    from executor.redemption import RedemptionService
    from executor.reconcile import ReconciliationService
    from executor import app as app_mod
    import uvicorn

    if args.env:
        load_dotenv(args.env, override=False)
    cfg = load_config()
    if cfg.host in PROD_HOSTS and not args.real:
        print("REFUSED: prod host requires --real", file=sys.stderr)
        return 1
    tracker = OrderTracker(cfg.db_path)
    ex = Executor(cfg)
    red = RedemptionService(ex, tracker)
    reconciliation = ReconciliationService(ex, tracker)
    ex.setup_auth()
    # 启动对账:崩溃遗留的 SUBMITTED/OPEN/PARTIAL + 歧义 FAILED 先对齐到 CLOB 真实状态。
    # unresolved>0 = 存在无法确认的仓位 → Rust 侧会 fail-closed 停开仓。
    try:
        report = reconciliation.reconcile_startup()
        print(f"startup reconcile: {report}", file=sys.stderr)
    except Exception as e:  # noqa: BLE001
        print(f"startup reconcile FAILED: {e}", file=sys.stderr)
    app = app_mod.create_app(cfg, tracker, ex, red, reconciliation=reconciliation)
    uvicorn.run(app, host=args.host or cfg.sidecar_host, port=args.port or cfg.sidecar_port,
                log_level="info")
    return 0


if __name__ == "__main__":
    sys.exit(main())

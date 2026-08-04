"""检查真实 Polymarket 账户余额(只读,不下单)。

用法:先填好 .env.executor(仓库根,已 gitignore),然后:
    PYTHONPATH=python python scripts/check_balance.py

signature_type=auto 时逐个试 0/1/2,取第一个成功者。
"""
import dataclasses
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "python"))

from executor.config import load_config


def _try_balance(cfg, sig_type):
    from executor.client import Executor

    c2 = dataclasses.replace(cfg, signature_type=str(sig_type))
    ex = Executor(c2)
    try:
        ex.setup_auth()
        return ex.get_balance()
    except Exception as e:  # noqa: BLE001 —— 探测多个签名类型,错误即反馈
        return f"ERR: {type(e).__name__}: {str(e)[:160]}"


def main() -> int:
    cfg = load_config()
    print(f"host={cfg.host} chain={cfg.chain_id} "
          f"funder={cfg.funder or '(EMPTY!)'} sig_type={cfg.signature_type}")
    if not cfg.signer_key:
        print("❌ .env.executor 里 CLOB_SIGNER_KEY 未填", file=sys.stderr)
        return 1
    candidates = [int(cfg.signature_type)] if cfg.signature_type != "auto" else [0, 1, 2, 3]
    best = None
    for st in candidates:
        r = _try_balance(cfg, st)
        if isinstance(r, dict):
            bal = float(r.get("balance") or 0.0)
            print(f"[sig_type={st}] balance={r.get('balance')}  (call OK)")
            if best is None or bal > best[1]:
                best = (st, bal)
        else:
            print(f"[sig_type={st}] {r}")
    if best and best[1] > 0:
        print(f"[OK] signature_type={best[0]} balance={best[1]}")
        return 0
    if best:
        print(f"[WARN] 调用成功但余额全 0(sig_type={best[0]})——资金可能在别的签名类型/账户,funder 可能不对")
        return 0
    print("[X] 全部签名类型失败——检查 .env.executor 凭证 / funder / 网络")
    return 1


if __name__ == "__main__":
    sys.exit(main())

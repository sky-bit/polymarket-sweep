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
    # 类级别名:既保留模块级常量(供方法内裸名引用),也让调用方可经实例/类访问
    ALLOWANCE_CONTRACTS = ALLOWANCE_CONTRACTS
    SPENDERS = SPENDERS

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
        # 两侧都小写再比对:"isOwner"(大写 O)在原始 code 里出现即命中,不能只查
        # code.lower() 里的原样标记(旧 bug:"isOwner" 永远匹配不上小写文本)。
        if code and any(m.lower() in code.lower() for m in _GNOSIS_MARKERS):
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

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

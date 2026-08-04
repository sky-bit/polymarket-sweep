"""Executor 配置:从 .env.executor / 环境变量加载,必填缺失 fail fast。"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_ENV_PATH = REPO_ROOT / ".env.executor"
PROD_HOSTS = {"https://clob.polymarket.com", "clob.polymarket.com"}
# 归一化后的生产主机名(联锁判定用):去 scheme/port、小写、去尾点。
PROD_HOSTNAMES = {"clob.polymarket.com"}


def normalize_hostname(raw: str) -> str:
    """把 CLOB_HOST 归一化为纯主机名:去 scheme/port、小写、去尾点。

    `http://clob.polymarket.com` / `HTTPS://CLOB.POLYMARKET.COM` /
    `clob.polymarket.com:443` 都归一到 `clob.polymarket.com` —— 精确串比对
    的变体绕过(大小写/协议/端口/尾斜杠)不再能骗过 ALLOW_REAL 联锁。
    """
    cleaned = raw.strip().rstrip("/")
    return (urlsplit(cleaned if "://" in cleaned else f"//{cleaned}").hostname or "").lower().rstrip(".")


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
    max_order_usdc: float = 25.0  # 服务端订单名义额硬上限(安全,不依赖 config/strategy.toml)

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
    if normalize_hostname(host) in PROD_HOSTNAMES and e.get("ALLOW_REAL", "").strip() != "1":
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
        max_order_usdc=float(e.get("CLOB_MAX_ORDER_USDC", "25")),
    )

"""Executor 配置:从 .env.executor / 环境变量加载,必填缺失 fail fast。"""
from __future__ import annotations

import math
import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_ENV_PATH = REPO_ROOT / ".env.executor"
PROD_HOSTS = {"https://clob.polymarket.com", "clob.polymarket.com"}
PROD_HOSTNAMES = {"clob.polymarket.com"}
HARD_MAX_ORDER_USDC = 25.0
LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost"}


def normalize_hostname(raw: str) -> str:
    """把 URL/host 规范化为小写主机名，供所有生产环境判定复用。"""
    cleaned = raw.strip().rstrip("/")
    return (
        urlsplit(cleaned if "://" in cleaned else f"//{cleaned}").hostname or ""
    ).lower().rstrip(".")


def is_production_host(host: str) -> bool:
    """唯一的生产 CLOB 判定入口，禁止调用方使用原始字符串精确比较。"""
    return normalize_hostname(host) in PROD_HOSTNAMES


def is_loopback_host(host: str) -> bool:
    """仅允许 localhost / IPv4 / IPv6 回环地址承载真实 sidecar。"""
    return normalize_hostname(host) in LOOPBACK_HOSTS


@dataclass(frozen=True)
class ExecutorConfig:
    host: str
    chain_id: int
    api_key: str
    api_secret: str
    api_passphrase: str
    signer_key: str
    funder: str
    signature_type: str
    allow_real: bool
    db_path: Path
    sidecar_host: str
    sidecar_port: int
    max_order_usdc: float = HARD_MAX_ORDER_USDC
    sidecar_auth_token: str = ""

    @property
    def resolved_signature_type(self) -> int:
        """解析为 SDK 所需整数；auto 必须在独立探测后显式写回配置。"""
        if self.signature_type == "auto":
            raise ValueError("signature_type unresolved; configure an explicit CLOB_SIGNATURE_TYPE")
        return int(self.signature_type)


def _positive_finite(raw: str, name: str) -> float:
    try:
        value = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be numeric") from exc
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be finite and > 0")
    return value


def load_config(env: dict | None = None) -> ExecutorConfig:
    """加载并验证配置；任何真实模式前置条件不满足即拒绝启动。"""
    load_dotenv(DEFAULT_ENV_PATH)
    e = dict(os.environ if env is None else env)
    missing = [k for k in ("CLOB_HOST", "CLOB_SIGNER_KEY") if not e.get(k)]
    if missing:
        raise ValueError(f"missing required env: {missing}")

    host = e["CLOB_HOST"].strip().rstrip("/")
    sidecar_host = e.get("SIDECAR_HOST", "127.0.0.1").strip()
    sidecar_token = e.get("SIDECAR_AUTH_TOKEN", "").strip()
    configured_cap = _positive_finite(
        e.get("CLOB_MAX_ORDER_USDC", str(HARD_MAX_ORDER_USDC)),
        "CLOB_MAX_ORDER_USDC",
    )
    if configured_cap > HARD_MAX_ORDER_USDC:
        raise ValueError(
            f"CLOB_MAX_ORDER_USDC may not exceed hard cap {HARD_MAX_ORDER_USDC:.2f}"
        )

    allow_real = e.get("ALLOW_REAL", "").strip() == "1"
    signature_type = e.get("CLOB_SIGNATURE_TYPE", "auto").strip()
    if signature_type not in {"auto", "0", "1", "2", "3"}:
        raise ValueError("CLOB_SIGNATURE_TYPE must be auto or one of 0, 1, 2, 3")

    if is_production_host(host):
        if not allow_real:
            raise ValueError(f"prod host {host} blocked: set ALLOW_REAL=1 to allow")
        if not is_loopback_host(sidecar_host):
            raise ValueError("production sidecar must bind a loopback SIDECAR_HOST")
        if not sidecar_token:
            raise ValueError("production sidecar requires SIDECAR_AUTH_TOKEN")
        if signature_type == "auto":
            raise ValueError("production sidecar requires explicit CLOB_SIGNATURE_TYPE")

    return ExecutorConfig(
        host=host,
        chain_id=int(e.get("CLOB_CHAIN_ID", "137")),
        api_key=e.get("CLOB_API_KEY", ""),
        api_secret=e.get("CLOB_API_SECRET", ""),
        api_passphrase=e.get("CLOB_API_PASSPHRASE", ""),
        signer_key=e["CLOB_SIGNER_KEY"],
        funder=e.get("CLOB_FUNDER", ""),
        signature_type=signature_type,
        allow_real=allow_real,
        db_path=Path(e.get("CLOB_DB_PATH", str(REPO_ROOT / "sweep.db"))),
        sidecar_host=sidecar_host,
        sidecar_port=int(e.get("SIDECAR_PORT", "8899")),
        max_order_usdc=configured_cap,
        sidecar_auth_token=sidecar_token,
    )

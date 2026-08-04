import sys, pathlib, pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from executor.wallet import WalletService
from executor.config import ExecutorConfig
from pathlib import Path


def _cfg(signature_type="auto"):
    return ExecutorConfig(host="http://127.0.0.1:18080", chain_id=137, api_key="k", api_secret="s",
                          api_passphrase="p", signer_key="0x" + "1" * 64, funder="0x" + "2" * 40,
                          signature_type=signature_type, allow_real=False, db_path=Path("/tmp/w.db"),
                          sidecar_host="127.0.0.1", sidecar_port=8899)


def test_signature_type_explicit_wins():
    w = WalletService(_cfg("3"))
    assert w.detect_signature_type() == 3

def test_signature_type_auto_eoa_when_no_code():
    w = WalletService(_cfg(), code_probe=lambda _: None)
    assert w.detect_signature_type() == 0

def test_signature_type_auto_gnosis_when_safe_code():
    w = WalletService(_cfg(), code_probe=lambda _: "0x608060405234801561001057600080fd5b50")
    assert w.detect_signature_type() == 2

def test_signature_type_auto_gnosis_when_isowner_verbatim():
    # "isOwner"(canonical 大小写,大写 O)在可读文本里原样出现 → 必须识别为 Gnosis。
    # 旧 bug:code.lower() 后查原样 "isOwner" 永远不命中 → 误判 EOA。
    w = WalletService(_cfg(), code_probe=lambda _:
                      "contract Safe { function isOwner(address) public view returns (bool); }")
    assert w.detect_signature_type() == 2

def test_check_allowances_probeable_ok():
    w = WalletService(_cfg(), allowance_probe=lambda _t, _o, _s: 10**30)
    out = w.check_allowances()
    assert out["probeable"] is True and out["missing"] == []

def test_check_allowances_reports_missing():
    w = WalletService(_cfg(), allowance_probe=lambda _t, _o, _s: 0)
    out = w.check_allowances()
    assert out["probeable"] is True and len(out["missing"]) == len(w.ALLOWANCE_CONTRACTS) * len(w.SPENDERS)

def test_check_allowances_unprobeable_warns():
    w = WalletService(_cfg(), allowance_probe=lambda _t, _o, _s: None)
    assert w.check_allowances()["probeable"] is False

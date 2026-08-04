import sys, pathlib, pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from executor.config import load_config, PROD_HOSTS

def test_load_config_minimal():
    cfg = load_config({"CLOB_HOST": "http://127.0.0.1:18080", "CLOB_SIGNER_KEY": "0x" + "1" * 64})
    assert cfg.host == "http://127.0.0.1:18080"
    assert cfg.chain_id == 137
    assert cfg.signature_type == "auto"

def test_load_config_missing_key_raises():
    with pytest.raises(ValueError, match="CLOB_HOST"):
        load_config({})

def test_prod_host_blocked_without_allow_real():
    with pytest.raises(ValueError, match="ALLOW_REAL"):
        load_config({"CLOB_HOST": "https://clob.polymarket.com", "CLOB_SIGNER_KEY": "0x" + "1" * 64})

def test_prod_host_allowed_with_allow_real():
    cfg = load_config({"CLOB_HOST": "https://clob.polymarket.com", "CLOB_SIGNER_KEY": "0x" + "1" * 64, "ALLOW_REAL": "1"})
    assert cfg.allow_real is True

def _prod_env(host):
    return {"CLOB_HOST": host, "CLOB_SIGNER_KEY": "0x" + "1" * 64}

# ---- 归一化联锁:精确串比对的变体绕过(大小写/错误 scheme/端口)全被拦 ----

def test_prod_host_mixed_case_blocked():
    with pytest.raises(ValueError, match="ALLOW_REAL"):
        load_config(_prod_env("HTTPS://CLOB.POLYMARKET.COM"))

def test_prod_host_wrong_scheme_blocked():
    with pytest.raises(ValueError, match="ALLOW_REAL"):
        load_config(_prod_env("http://clob.polymarket.com"))

def test_prod_host_with_port_blocked():
    with pytest.raises(ValueError, match="ALLOW_REAL"):
        load_config(_prod_env("clob.polymarket.com:443"))

def test_normalize_hostname_variants():
    from executor.config import normalize_hostname
    assert normalize_hostname("https://clob.polymarket.com") == "clob.polymarket.com"
    assert normalize_hostname("HTTPS://CLOB.POLYMARKET.COM") == "clob.polymarket.com"
    assert normalize_hostname("http://clob.polymarket.com") == "clob.polymarket.com"
    assert normalize_hostname("clob.polymarket.com:443") == "clob.polymarket.com"
    assert normalize_hostname("clob.polymarket.com.") == "clob.polymarket.com"
    assert normalize_hostname("https://clob.polymarket.com/") == "clob.polymarket.com"

def test_resolved_signature_type():
    cfg = load_config({"CLOB_HOST": "http://127.0.0.1:18080", "CLOB_SIGNER_KEY": "0x" + "1" * 64,
                       "CLOB_SIGNATURE_TYPE": "3"})
    assert cfg.resolved_signature_type == 3
    auto = load_config({"CLOB_HOST": "http://127.0.0.1:18080", "CLOB_SIGNER_KEY": "0x" + "1" * 64})
    with pytest.raises(ValueError, match="unresolved"):
        auto.resolved_signature_type

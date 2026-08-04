import sys, pathlib, pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from executor.numeric import to_decimal, quantize_price, quantize_size, NumericError
from decimal import Decimal

def test_rejects_nan_inf():
    with pytest.raises(NumericError): to_decimal(float("nan"), "size")
    with pytest.raises(NumericError): to_decimal(float("inf"), "price")

def test_to_decimal_accepts_str_float():
    assert to_decimal(0.99, "price") == Decimal("0.99")
    assert to_decimal("12.5", "size") == Decimal("12.5")

def test_quantize_price_rounds_down_to_tick():
    assert quantize_price(0.999, "0.01") == Decimal("0.99")
    assert quantize_price(0.99, "0.01") == Decimal("0.99")

def test_quantize_size_rounds_down():
    # ROUND_DOWN:尺寸是风控上限,ROUND_HALF_UP 会把 12.6 进到 13 超上限 → 必须向下取整
    assert quantize_size(12.4) == Decimal("12")
    assert quantize_size(12.6) == Decimal("12")

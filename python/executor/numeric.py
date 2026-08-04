"""数值边界:拒 NaN/Inf,f64 → Decimal,按 tick 量化。"""
from __future__ import annotations

import math
from decimal import Decimal, InvalidOperation, ROUND_DOWN


class NumericError(ValueError):
    pass


def to_decimal(value: float | int | str, field: str) -> Decimal:
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        raise NumericError(f"{field}: NaN/Inf rejected")
    try:
        d = Decimal(str(value))
    except (InvalidOperation, ValueError) as e:
        raise NumericError(f"{field}: not a number: {value!r}") from e
    if not d.is_finite():
        raise NumericError(f"{field}: not finite")
    return d


def quantize_price(price: float | str, tick_size: str) -> Decimal:
    d = to_decimal(price, "price")
    tick = to_decimal(tick_size, "tick_size")
    if tick <= 0:
        raise NumericError("tick_size must be > 0")
    return (d / tick).quantize(Decimal("1"), rounding=ROUND_DOWN) * tick


def quantize_size(size: float | str) -> Decimal:
    # ROUND_DOWN:尺寸是风控上限,四舍五入会把 12.6 进到 13 超出上限 → 一律向下取整。
    return to_decimal(size, "size").quantize(Decimal("1"), rounding=ROUND_DOWN)

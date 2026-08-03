import itertools
from .rules_backtest import run_rules_backtest

def sweep(conn, grid=None):
    if grid is None:
        grid = []
        for ew, thr, ms, cooldown, dstop in itertools.product(
                [3, 5, 10, 15], [0.99, 0.999], [50, 100, 250], [0, 1], [0.0, 100.0, 200.0]):
            grid.append({"crypto_only": True, "only_5m": True, "price_min": thr,
                         "entry_window_s": ew, "max_size_per_window": ms,
                         "daily_stop": dstop, "cooldown_after_loss": cooldown})
    out = []
    for rules in grid:
        res = run_rules_backtest(conn, rules)
        out.append({"rules": rules, **res["ruled"], "baseline_pnl": res["baseline"]["total_pnl"],
                    "n_markets": res.get("n_markets"), "big_losses_ruled": res.get("big_losses", {}).get("ruled")})
    out.sort(key=lambda x: x["total_pnl"], reverse=True)
    return out

TOML_TEMPLATE = """\
[market]
underlyings = ["btc", "eth", "xrp", "sol"]
windows = ["5m"]

[strategy]
price_min = {price_min}
entry_window_s = {entry_window_s}
max_size_per_window = {max_size_per_window}
daily_stop = {daily_stop}
cooldown_after_loss = {cooldown_after_loss}
only_5m = {only_5m}

[broker]
mode = "paper"
"""

def _toml_val(v):
    if isinstance(v, bool):
        return "true" if v else "false"
    return v

def write_toml(rules, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    vals = {k: _toml_val(v) for k, v in rules.items()}
    path.write_text(TOML_TEMPLATE.format(**vals), encoding="utf-8")

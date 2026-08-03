import math

def pnl_stats(pnls):
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p < 0]
    total = sum(pnls)
    wr = len(wins) / len(pnls) if pnls else 0.0
    curve = [total]
    for p in pnls:
        curve.append(curve[-1] + p)
    return {
        "total_pnl": total,
        "win_rate": wr,
        "avg_win": sum(wins) / len(wins) if wins else 0.0,
        "avg_loss": sum(losses) / len(losses) if losses else 0.0,
        "n_wins": len(wins), "n_losses": len(losses),
        "max_drawdown": max_drawdown(curve),
    }

def max_drawdown(equity):
    peak = equity[0]
    mdd = 0.0
    for v in equity:
        peak = max(peak, v)
        mdd = min(mdd, v - peak)
    return abs(mdd)

"""Comeback strategy data analysis. Read-only over sweep.db.

Joins sim_fills (each trade, with entry price / underlying / tier / bet-side)
to signals WON/LOST/REFUND (pnl + win flag) via condition_id, then slices PnL
across every dimension that could drive an optimization decision.
Re-runnable: `python scripts/analyze_comeback.py`.
"""
import sqlite3
import sys

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass

import pandas as pd

DB = "sweep.db"


def load():
    db = sqlite3.connect(DB)
    fills = pd.read_sql_query(
        "SELECT ts, condition_id, underlying, side, size, price, outcome, "
        "window_end_ts FROM sim_fills WHERE side LIKE 'CM%'", db)
    settle = pd.read_sql_query(
        "SELECT condition_id, decision, reason FROM signals "
        "WHERE decision IN ('WON','LOST','REFUND')", db)
    pnl_total = pd.read_sql_query(
        "SELECT strategy, COUNT(*) n, ROUND(SUM(realized),2) total, "
        "ROUND(AVG(realized),4) per_trade FROM sim_pnl GROUP BY strategy", db)
    dist = pd.read_sql_query(
        "SELECT underlying, winner_lowest_ask, yes_final FROM comeback_dist "
        "WHERE winner_lowest_ask>0", db)
    thr = pd.read_sql_query(
        "SELECT underlying, percentile_15, sample_size FROM comeback_threshold",
        db)
    db.close()
    return fills, settle, pnl_total, dist, thr


def enrich(fills, settle):
    # one settlement row per condition_id
    s = settle.drop_duplicates("condition_id").set_index("condition_id")
    fills = fills.copy()
    fills["pnl"] = fills["condition_id"].map(
        lambda c: _parse_pnl(s, c))
    fills["settled"] = fills["pnl"].notna()
    fills["win"] = fills["condition_id"].map(
        lambda c: _decision(s, c))
    fills["stake_usdc"] = (fills["size"] * fills["price"]).round(3)
    fills["tier"] = fills["side"].str.extract(r"_T(\d)")
    fills["strat"] = fills["side"].str.startswith("CMB").map({True: "B", False: "A"})
    fills["hour_cn"] = ((fills["ts"] // 3600 % 24 + 8) % 24).astype(int)
    return fills


def _parse_pnl(s, c):
    try:
        return float(s.loc[c, "reason"].split("=")[1])
    except Exception:
        return None


def _decision(s, c):
    try:
        return s.loc[c, "decision"]
    except Exception:
        return None


def slice_tbl(df, by, label):
    if df.empty:
        return
    g = df.groupby(by).agg(
        n=("pnl", "size"),
        wins=("win", lambda x: (x == "WON").sum()),
        net=("pnl", "sum"),
        avg_win=("pnl", lambda x: x[x > 0].mean()),
        avg_loss=("pnl", lambda x: x[x < 0].mean()),
    )
    g["winrate"] = (g["wins"] / g["n"] * 100).round(1)
    g["exp_per"] = (g["net"] / g["n"]).round(3)
    g["pf_ratio"] = (g["avg_win"] / g["avg_loss"].abs()).round(2)
    g["net"] = g["net"].round(2)
    g["avg_win"] = g["avg_win"].round(2)
    g["avg_loss"] = g["avg_loss"].round(2)
    print(f"\n=== by {label} (settled only) ===")
    print(g[["n", "wins", "winrate", "net", "exp_per", "pf_ratio",
             "avg_win", "avg_loss"]].to_string())


def main():
    fills, settle, pnl_total, dist, thr = load()
    fills = enrich(fills, settle)
    settled = fills[fills["settled"]].copy()

    print("=" * 70)
    print("COMEBACK STRATEGY ANALYSIS")
    print("=" * 70)

    print("\n--- PnL cross-check (sim_pnl vs signals join) ---")
    print(pnl_total.to_string(index=False))
    a_join = settled[settled["strat"] == "A"]["pnl"].sum()
    b_join = settled[settled["strat"] == "B"]["pnl"].sum()
    print(f"  join-based: A={a_join:.2f}  B={b_join:.2f}")

    settled_all = settled
    n = len(settled_all)
    net = settled_all["pnl"].sum()
    wr = (settled_all["win"] == "WON").mean() * 100
    aw = settled_all.loc[settled_all["pnl"] > 0, "pnl"].mean()
    al = settled_all.loc[settled_all["pnl"] < 0, "pnl"].mean()
    print("\n--- Headline (strategy A, the only meaningful sample) ---")
    a = settled[settled["strat"] == "A"]
    print(f"  settled={len(a)}  net=${a['pnl'].sum():.2f}  "
          f"winrate={(a['win']=='WON').mean()*100:.1f}%  "
          f"exp/trade=${a['pnl'].mean():.3f}  "
          f"pf={aw/abs(al):.2f}  avg_win=${aw:.2f} avg_loss=${al:.2f}")

    # time window of data
    print(f"\n--- data window ---")
    print(f"  fills ts: {fills['ts'].min():.0f} .. {fills['ts'].max():.0f}")

    # SOL still present? time distribution
    sol = fills[fills["underlying"] == "sol"]
    if len(sol):
        print(f"\n--- SOL check (should be delisted) ---")
        print(f"  sol fills={len(sol)}  last_sol_ts={sol['ts'].max():.0f}  "
              f"last_overall_ts={fills['ts'].max():.0f}  "
              f"sol_latest=(later than others? "
              f"{sol['ts'].max() >= fills['ts'].max()-300})")

    for by, label in [("underlying", "underlying"),
                      ("tier", "tier"),
                      ("outcome", "bet-side (up/down)"),
                      ("hour_cn", "hour-of-day CN")]:
        slice_tbl(settled[settled["strat"] == "A"], by, label + " [A]")

    # price buckets
    a = settled[settled["strat"] == "A"].copy()
    bins = [0, 0.05, 0.10, 0.12, 0.15, 0.20, 0.25, 0.35, 1.0]
    a["price_bucket"] = pd.cut(a["price"], bins=bins)
    g = a.groupby("price_bucket", observed=True).agg(
        n=("pnl", "size"), net=("pnl", "sum"),
        wr=("win", lambda x: (x == "WON").mean() * 100))
    g["exp"] = (g["net"] / g["n"]).round(3)
    g["net"] = g["net"].round(2)
    print("\n=== by entry-price bucket [A] ===")
    print(g.to_string())

    # stake_usdc buckets (did the $5/$3/$1 tiers convert right?)
    print("\n=== stake_usdc distribution (tier conversion sanity) ===")
    print(settled.groupby("tier")["stake_usdc"].describe().round(2).to_string())

    # consecutive losses & drawdown on A equity curve
    a_sorted = a.sort_values("ts")
    pnl_seq = a_sorted["pnl"].values
    cur = mdd = run = maxrun = 0
    for p in pnl_seq:
        cur += p
        if p < 0:
            run += 1
            maxrun = max(maxrun, run)
        else:
            run = 0
    # drawdown from running peak
    equity = pnl_seq.cumsum()
    peak = 0
    for e in equity:
        peak = max(peak, e)
        mdd = max(mdd, peak - e)
    print(f"\n=== risk (A) ===")
    print(f"  max_consec_losses={maxrun}  max_drawdown=${mdd:.2f}")

    # comeback_dist: winner lowest-ask distribution vs current threshold
    print("\n=== comeback_dist: winner intra-period lowest ask ===")
    print(dist.groupby("underlying")["winner_lowest_ask"].describe(
        ).round(3).to_string())
    print("\n--- current thresholds vs winner-lowest p15 ---")
    cmp = thr.copy()
    cmp["dist_p15"] = cmp["underlying"].map(
        lambda u: dist[dist["underlying"] == u]["winner_lowest_ask"]
        .quantile(0.15))
    cmp["dist_p30"] = cmp["underlying"].map(
        lambda u: dist[dist["underlying"] == u]["winner_lowest_ask"]
        .quantile(0.30))
    print(cmp.round(4).to_string(index=False))

    # how many of OUR fills were actually below the threshold? (was the gate firing)
    # threshold at trade time not stored; use current as proxy
    print("\n--- our entry price distribution [A] ---")
    print(a["price"].describe().round(3).to_string())


if __name__ == "__main__":
    main()

"""One-time backfill: fill NULL (underlying, minutes) on pre-migration rows.

Old `signals` / `sim_fills` rows (written before the multi-product migration)
have NULL underlying/minutes, so the ledger showed product "—". This script
resolves each distinct condition_id to a market and parses the underlying +
window length from the market slug (e.g. "btc-updown-5m-1785832200"), then
updates the NULL rows.

Resolution per condition_id:
  GET https://clob.polymarket.com/markets/{condition_id} (retries via
  polymarket_api.get) and parse the returned slug. The CLOB slug is the single
  source of truth — a condition_id maps to exactly one market.

A condition_id maps to exactly one product, so once resolved this script also
overwrites the bot's "recovered" placeholder (orphan-recovery marker) on those
conditions. Re-runnable / idempotent: it only rewrites NULL and "recovered"
rows. Conditions that fail to resolve are logged and skipped (no data loss).
"""

import logging
import pathlib
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "python"))

from data import db, polymarket_api  # noqa: E402
from data.product import parse_updown_slug  # noqa: E402

logger = logging.getLogger("backfill_product")

CLOB_MARKET = "https://clob.polymarket.com/markets/{condition_id}"
# small pause between CLOB lookups to respect rate limits
RATE_LIMIT_SLEEP_S = 0.25
# hard cap as a safety net (there are ~114 in practice)
MAX_LOOKUPS = 1000


def _slug_from_market(market: object) -> str | None:
    """Extract the slug from a CLOB market payload (dict, or list of dicts)."""
    payload = market[0] if isinstance(market, list) and market else market
    if not isinstance(payload, dict):
        return None
    # the CLOB /markets/{condition_id} response uses `market_slug`; the
    # gamma shape uses `slug`. Accept both.
    return payload.get("market_slug") or payload.get("slug")


def main() -> None:
    conn = db.connect()
    try:
        rows = conn.execute(
            "SELECT DISTINCT condition_id FROM signals "
            "WHERE (underlying IS NULL OR underlying='recovered') AND condition_id IS NOT NULL "
            "UNION "
            "SELECT DISTINCT condition_id FROM sim_fills "
            "WHERE (underlying IS NULL OR underlying='recovered') AND condition_id IS NOT NULL"
        ).fetchall()
        condition_ids = [r[0] for r in rows]
        logger.info("found %d distinct condition_ids needing a product (NULL or placeholder)", len(condition_ids))

        backfilled = 0
        skipped: list[tuple[str, str]] = []
        lookups = 0

        for cid in condition_ids:
            if lookups >= MAX_LOOKUPS:
                logger.error("hit MAX_LOOKUPS=%d, stopping early", MAX_LOOKUPS)
                break

            lookups += 1
            try:
                market = polymarket_api.get(CLOB_MARKET.format(condition_id=cid))
                slug = _slug_from_market(market)
                parsed = parse_updown_slug(slug)
            except Exception as exc:  # network / non-200 / parse
                skipped.append((cid, f"lookup failed: {exc}"))
                logger.warning("[%s] lookup failed: %s", cid[:12], exc)
                time.sleep(RATE_LIMIT_SLEEP_S)
                continue

            if parsed is None:
                skipped.append((cid, f"no updown slug ({slug!r})"))
                logger.warning("[%s] could not resolve slug %r (skipped)", cid[:12], slug)
                time.sleep(RATE_LIMIT_SLEEP_S)
                continue

            underlying, minutes = parsed
            # NULL rows are the backfill; "recovered" rows are the bot's
            # orphan-recovery placeholder for the SAME market — set both to the
            # authoritative CLOB product.
            n = conn.execute(
                "UPDATE signals SET underlying=?, minutes=? "
                "WHERE condition_id=? AND (underlying IS NULL OR underlying='recovered')",
                (underlying, minutes, cid),
            ).rowcount
            m = conn.execute(
                "UPDATE sim_fills SET underlying=?, minutes=? "
                "WHERE condition_id=? AND (underlying IS NULL OR underlying='recovered')",
                (underlying, minutes, cid),
            ).rowcount
            conn.commit()
            backfilled += n + m
            logger.info("[%s] %s -> %s·%dm (slug=%s, %d rows)", cid[:12], cid, underlying, minutes, slug, n + m)
            time.sleep(RATE_LIMIT_SLEEP_S)

        print(f"backfilled {backfilled} rows across {len(condition_ids)} conditions; "
              f"skipped {len(skipped)} conditions")
        for cid, why in skipped:
            print(f"  skip {cid} : {why}")
    finally:
        conn.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    main()

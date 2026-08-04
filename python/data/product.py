"""Product helpers: derive (underlying, minutes) from Polymarket updown slugs."""

import re

# Polymarket crypto updown market slugs look like "btc-updown-5m-1785832200".
# The trailing number is the window start unix ts (in seconds).
_UP_DOWN = re.compile(r"^(?P<underlying>.+?)-updown-(?P<minutes>\d+)m-\d+$")


def parse_updown_slug(slug: str | None) -> tuple[str, int] | None:
    """Parse an updown market slug into ``(underlying, minutes)``.

    ``"btc-updown-5m-1785832200"`` -> ``("btc", 5)``. Non-updown or malformed
    slugs (and ``None``) return ``None`` so callers can skip them.
    """
    if not slug:
        return None
    m = _UP_DOWN.match(str(slug).strip())
    if not m:
        return None
    return m.group("underlying"), int(m.group("minutes"))

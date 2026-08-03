import time
import requests

BASE_DATA = "https://data-api.polymarket.com"
BASE_GAMMA = "https://gamma-api.polymarket.com"
BASE_CLOB = "https://clob.polymarket.com"


def get(url, params=None, retries=3, base_wait=1.0):
    for i in range(retries):
        r = requests.get(url, params=params, timeout=60)
        if r.status_code == 200:
            return r.json()
        time.sleep(base_wait * (2 ** i))
    raise RuntimeError(f"GET {url} failed: {r.status_code} {r.text[:200]}")


def get_activity(user, start, end, limit=500, offset=0):
    return get(f"{BASE_DATA}/activity", params={
        "user": user, "start": start, "end": end,
        "limit": limit, "offset": offset,
        "sortBy": "timestamp", "sortDirection": "asc",
    })


def get_market_by_slug(slug):
    return get(f"{BASE_GAMMA}/markets/slug/{slug}")


def get_prices_history(asset, start_ts, end_ts, fidelity=1):
    out = get(f"{BASE_CLOB}/prices-history", params={
        "market": asset, "startTs": start_ts, "endTs": end_ts, "fidelity": fidelity,
    })
    return out.get("history", []) if isinstance(out, dict) else []

import time
import requests

BASE_DATA = "https://data-api.polymarket.com"
BASE_GAMMA = "https://gamma-api.polymarket.com"
BASE_CLOB = "https://clob.polymarket.com"


def get(url, params=None, retries=3, base_wait=1.0):
    last_err = "unknown error"
    for i in range(retries):
        try:
            r = requests.get(url, params=params, timeout=60)
        except requests.exceptions.RequestException as exc:
            # 网络层异常(连接失败/超时/代理错误):按同样的指数退避重试,成功后返回;最终仍失败则抛出
            last_err = str(exc)
            time.sleep(base_wait * (2 ** i))
            continue
        if r.status_code == 200:
            return r.json()
        last_err = f"{r.status_code} {r.text[:200]}"
        time.sleep(base_wait * (2 ** i))
    raise RuntimeError(f"GET {url} failed: {last_err}")


def get_activity_live(user, limit=20):
    """Live (recent-first) activity rows for a user; newest-first for the dashboard feed."""
    return get(f"{BASE_DATA}/activity", params={"user": user, "limit": limit})


def get_activity(user, start, end, limit=500, offset=0):
    return get(f"{BASE_DATA}/activity", params={
        "user": user, "start": start, "end": end,
        "limit": limit, "offset": offset,
        "sortBy": "timestamp", "sortDirection": "asc",
    })


def get_positions(user, limit=50):
    out = get(f"{BASE_DATA}/positions", params={"user": user, "limit": limit})
    if not isinstance(out, list):
        raise RuntimeError(
            f"GET {BASE_DATA}/positions returned unexpected type: {type(out).__name__}"
        )
    return out


def get_market_by_slug(slug):
    return get(f"{BASE_GAMMA}/markets/slug/{slug}")


def get_prices_history(asset, start_ts, end_ts, fidelity=1):
    out = get(f"{BASE_CLOB}/prices-history", params={
        "market": asset, "startTs": start_ts, "endTs": end_ts, "fidelity": fidelity,
    })
    return out.get("history", []) if isinstance(out, dict) else []

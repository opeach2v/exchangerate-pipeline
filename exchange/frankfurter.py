import math
from datetime import datetime
from zoneinfo import ZoneInfo

import requests


API_URL = "https://api.frankfurter.dev/v2/rates"
KST = ZoneInfo("Asia/Seoul")


def fetch_frankfurter_rate(currency_list, *, target_date=None):
    if not currency_list:
        return []

    day = (target_date or datetime.now(KST).date()).isoformat()
    response = requests.get(
        API_URL,
        params={"base": "KRW", "quotes": ",".join(currency_list), "date": day},
        timeout=15,
    )
    response.raise_for_status()
    collected_at = datetime.now(KST).isoformat()
    results = []
    for row in response.json():
        currency = row.get("quote")
        # Frankfurter may return the previous available rate for a requested date.
        if row.get("date") != day or row.get("base") != "KRW" or currency not in currency_list:
            continue
        quote_per_won = row.get("rate")
        if not isinstance(quote_per_won, (int, float)) or not math.isfinite(quote_per_won) or quote_per_won <= 0:
            continue
        results.append({
            "date": day,
            "currency": currency,
            "rate": 1 / quote_per_won,
            "provider": "frankfurter",
            "source": "daily",
            "effective_at": day,
            "krw_effective_at": None,
            "is_stale": False,
            "collected_at": collected_at,
        })
    return results

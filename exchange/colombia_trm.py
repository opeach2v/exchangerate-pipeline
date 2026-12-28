import math
from datetime import date, timedelta

import requests


API_URL = "https://www.datos.gov.co/resource/32sa-8pi3.json"


def fetch_cop_per_usd(start, end):
    rates = {}
    page_size = 1000
    offset = 0
    while True:
        try:
            response = requests.get(
                API_URL,
                params={
                    "$select": "valor,vigenciadesde,vigenciahasta",
                    "$where": (
                        f"vigenciahasta >= '{start}T00:00:00' "
                        f"AND vigenciadesde <= '{end}T00:00:00'"
                    ),
                    "$order": "vigenciadesde, vigenciahasta, :id",
                    "$limit": page_size,
                    "$offset": offset,
                },
                timeout=15,
            )
            response.raise_for_status()
        except requests.RequestException as error:
            raise RuntimeError(f"콜롬비아 TRM 조회 실패: {type(error).__name__}") from None

        rows = response.json()
        for row in rows:
            first = max(start, date.fromisoformat(row["vigenciadesde"][:10]))
            last = min(end, date.fromisoformat(row["vigenciahasta"][:10]))
            value = float(row["valor"])
            if not math.isfinite(value) or value <= 0:
                raise RuntimeError(f"콜롬비아 TRM 환율 오류: {first}")
            for day_offset in range((last - first).days + 1):
                day = first + timedelta(days=day_offset)
                if rates.setdefault(day, value) != value:
                    raise RuntimeError(f"콜롬비아 TRM 환율 중복: {day}")

        if len(rows) < page_size:
            return rates
        offset += len(rows)

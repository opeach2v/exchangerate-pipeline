import os
import requests

from datetime import datetime
from zoneinfo import ZoneInfo
from dotenv import load_dotenv
from config.currency import CURRENCY_LIST

load_dotenv()

API_KEY = os.getenv("EXCHANGE_RATE_API_KEY")
API_URL = "https://api.exchangerate.dev/v1/latest/USD"

KST = ZoneInfo("Asia/Seoul")


def fetch_exchange_rate():
    if not API_KEY:
        raise RuntimeError("EXCHANGE_RATE_API_KEY가 없습니다.")

    response = requests.get(
        API_URL,
        headers={
            "Authorization": f"Bearer {API_KEY}"
        },
        timeout=15,
    )

    # API 요청 실패 시 상세 오류 출력
    if not response.ok:
        print("Status:", response.status_code)
        print("Response:", response.text)
        response.raise_for_status()

    data = response.json()

    if data.get("result") != "success":
        raise RuntimeError(data.get("message", "환율 조회 실패"))

    rate_map = data.get("rates", {})
    rate_map["USD"] = 1

    krw_rate = rate_map.get("KRW")

    if krw_rate is None or krw_rate <= 0:
        raise RuntimeError("KRW 환율 조회 실패")

    source_map = data.get("sources", {})
    effective_map = data.get("effective_at", {})
    stale_map = data.get("stale", {})

    collected_at = datetime.now(KST)
    result = []

    for currency in CURRENCY_LIST:
        rate = rate_map.get(currency)

        if rate is None or rate <= 0:
            continue

        symbol = "KRW" if currency == "USD" else currency

        source = source_map.get(symbol)
        krw_source = source_map.get("KRW")

        is_stale = (
            stale_map.get(symbol, False)
            or stale_map.get("KRW", False)
        )

        # 오래된 환율 제외
        if is_stale:
            continue

        # 일별 기준환율 제외
        # 누락된 통화는 이후 ECOS, 한국수출입은행에서 보완
        if source != "live" or krw_source != "live":
            continue

        result.append({
            "date": collected_at.strftime("%Y-%m-%d"),
            "currency": currency,
            "rate": krw_rate / rate,
            "provider": "exchangerate.dev",
            "source": source,
            "krw_source": krw_source,
            "effective_at": effective_map.get(symbol),
            "krw_effective_at": effective_map.get("KRW"),
            "is_stale": is_stale,
            "collected_at": collected_at.isoformat(),
        })

    return result


if __name__ == "__main__":
    from pprint import pprint

    result = fetch_exchange_rate()
    pprint(result)

    collected_currency = {
        item["currency"]
        for item in result
    }

    missing_currency = [
        currency
        for currency in CURRENCY_LIST
        if currency not in collected_currency
    ]

    print(f"수집 대상: {len(CURRENCY_LIST)}개")
    print(f"수집 성공: {len(result)}개")
    print(f"누락 통화: {missing_currency}")
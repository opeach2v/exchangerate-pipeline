import os
import re
import requests

from datetime import datetime
from zoneinfo import ZoneInfo
from dotenv import load_dotenv
from config.currency import CURRENCY_LIST

load_dotenv()

API_KEY = os.getenv("KOREAEXIM_API_KEY")

API_URL = (
    "https://oapi.koreaexim.go.kr"
    "/site/program/financial/exchangeJSON"
)

KST = ZoneInfo("Asia/Seoul")

CURRENCY_MAP = {
    "CNH": "CNY",
}


def fetch_koreaexim_rate(currency_list=None, *, target_date=None):
    if not API_KEY:
        raise RuntimeError("KOREAEXIM_API_KEY가 없습니다.")

    if currency_list is None:
        currency_list = CURRENCY_LIST

    if not currency_list:
        return []

    collected_at = datetime.now(KST)
    quote_date = target_date or collected_at.date()
    date = quote_date.strftime("%Y%m%d")

    try:
        response = requests.get(
            API_URL,
            params={
                "authkey": API_KEY,
                "searchdate": date,
                "data": "AP01",
            },
            timeout=15,
        )
    except requests.RequestException as error:
        raise RuntimeError(f"KOREAEXIM 연결 실패: {type(error).__name__}") from None

    if not response.ok:
        raise RuntimeError(
            f"KOREAEXIM HTTP 오류: {response.status_code}"
        )

    data = response.json()

    if data is None or data == []:
        return []

    if not isinstance(data, list):
        raise RuntimeError("한국수출입은행 응답 형식 오류")

    result = []

    for row in data:
        if row.get("result") != 1:
            raise RuntimeError(
                f"KOREAEXIM 오류: {row.get('result')}"
            )

        currency_unit = row.get("cur_unit", "")

        match = re.fullmatch(
            r"([A-Z]{3})(?:\((\d+)\))?",
            currency_unit,
        )

        if not match:
            continue

        currency = match.group(1)
        unit = int(match.group(2) or 1)

        currency = CURRENCY_MAP.get(currency, currency)

        if currency not in currency_list:
            continue

        try:
            rate = float(
                row["deal_bas_r"].replace(",", "")
            )
        except (KeyError, ValueError, TypeError):
            continue

        if rate <= 0:
            continue

        result.append({
            "date": quote_date.isoformat(),
            "currency": currency,
            "rate": rate / unit,
            "provider": "koreaexim",
            "source": "daily",
            "effective_at": date,
            "krw_effective_at": None,
            "is_stale": False,
            "collected_at": collected_at.isoformat(),
        })

    return result


if __name__ == "__main__":
    from pprint import pprint

    result = fetch_koreaexim_rate()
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

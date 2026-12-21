import os
import requests

from datetime import datetime
from zoneinfo import ZoneInfo
from dotenv import load_dotenv
from config.currency import CURRENCY_LIST

load_dotenv()

API_KEY = os.getenv("ECOS_API_KEY")
API_URL = "https://ecos.bok.or.kr/api/StatisticSearch"
STAT_CODE = "731Y001"

KST = ZoneInfo("Asia/Seoul")

CURRENCY_MAP = {
    "미국달러": "USD",
    "일본엔": "JPY",
    "유로": "EUR",
    "영국파운드": "GBP",
    "캐나다달러": "CAD",
    "홍콩달러": "HKD",
    "중국위안": "CNY",
    "호주달러": "AUD",
    "아랍에미리트": "AED",
    "싱가포르달러": "SGD",
    "말레이시아링깃": "MYR",
    "태국바트": "THB",
    "인도네시아루피아": "IDR",
    "대만달러": "TWD",
    "카자흐스탄텡게": "KZT",
    "필리핀페소": "PHP",
    "베트남동": "VND",
    "브라질헤알": "BRL",
    "인도루피": "INR",
    "폴란드": "PLN",
    "러시아루블": "RUB",
    "튀르키예": "TRY",
    "터키": "TRY",
}


def fetch_ecos_rate(currency_list=None):
    if not API_KEY:
        raise RuntimeError("ECOS_API_KEY가 없습니다.")

    if currency_list is None:
        currency_list = CURRENCY_LIST

    if not currency_list:
        return []

    collected_at = datetime.now(KST)
    date = collected_at.strftime("%Y%m%d")

    url = (
        f"{API_URL}/{API_KEY}/json/kr/1/1000/"
        f"{STAT_CODE}/D/{date}/{date}"
    )

    response = requests.get(url, timeout=15)

    if not response.ok:
        raise RuntimeError(
            f"ECOS HTTP 오류: {response.status_code}"
        )

    data = response.json()

    if "RESULT" in data:
        error = data["RESULT"]

        if error.get("CODE") == "INFO-200":
            return []

        raise RuntimeError(error.get("MESSAGE"))

    row_list = data.get("StatisticSearch", {}).get("row", [])

    result = []

    for row in row_list:
        item_name = row.get("ITEM_NAME1", "")
        normalized_name = item_name.replace(" ", "")

        currency = next(
            (
                code
                for name, code in CURRENCY_MAP.items()
                if name in normalized_name
            ),
            None,
        )

        if currency not in currency_list:
            continue

        try:
            rate = float(
                row["DATA_VALUE"].replace(",", "")
            )
        except (KeyError, ValueError, TypeError):
            continue

        unit = 100 if "100" in item_name else 1

        if rate <= 0:
            continue

        result.append({
            "date": collected_at.strftime("%Y-%m-%d"),
            "currency": currency,
            "rate": rate / unit,
            "provider": "ecos",
            "source": "daily",
            "effective_at": row.get("TIME"),
            "krw_effective_at": None,
            "is_stale": False,
            "collected_at": collected_at.isoformat(),
        })

    return result


if __name__ == "__main__":
    from pprint import pprint

    result = fetch_ecos_rate()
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
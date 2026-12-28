import os
import requests

from datetime import date, datetime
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
    "원/위안": "CNY",
    "호주달러": "AUD",
    "아랍에미리트": "AED",
    "카타르리얄": "QAR",
    "싱가포르달러": "SGD",
    "말레이시아링깃": "MYR",
    "말레이지아링깃": "MYR",
    "뉴질랜드달러": "NZD",
    "태국바트": "THB",
    "인도네시아루피아": "IDR",
    "대만달러": "TWD",
    "카자흐스탄텡게": "KZT",
    "필리핀페소": "PHP",
    "베트남동": "VND",
    "브라질헤알": "BRL",
    "이스라엘셰켈": "ILS",
    "멕시코페소": "MXN",
    "인도루피": "INR",
    "폴란드": "PLN",
    "폴란트": "PLN",
    "러시아루블": "RUB",
    "튀르키예": "TRY",
    "터키": "TRY",
}


def fetch_ecos_rate(currency_list=None):
    collected_at = datetime.now(KST)
    return _fetch_rates(collected_at.date(), collected_at.date(), currency_list, collected_at)


def fetch_ecos_history(start_date, end_date, currency_list=None):
    return _fetch_rates(start_date, end_date, currency_list, datetime.now(KST))


def _fetch_rates(start_date, end_date, currency_list, collected_at):
    if not API_KEY:
        raise RuntimeError("ECOS_API_KEY가 없습니다.")

    if currency_list is None:
        currency_list = CURRENCY_LIST

    if not currency_list:
        return []

    result = []
    for row in _fetch_rows(start_date, end_date):
        try:
            quote_date = date.fromisoformat(row.get("TIME", ""))
        except (ValueError, TypeError):
            continue
        if not start_date <= quote_date <= end_date:
            continue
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
            "date": quote_date.isoformat(),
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


def _fetch_rows(start_date, end_date):
    page_size = 1000
    first = 1
    while True:
        url = (
            f"{API_URL}/{API_KEY}/json/kr/{first}/{first + page_size - 1}/"
            f"{STAT_CODE}/D/{start_date:%Y%m%d}/{end_date:%Y%m%d}"
        )
        try:
            response = requests.get(url, timeout=15)
        except requests.RequestException as error:
            raise RuntimeError(f"ECOS 연결 실패: {type(error).__name__}") from None
        if not response.ok:
            raise RuntimeError(f"ECOS HTTP 오류: {response.status_code}")

        data = response.json()
        if "RESULT" in data:
            error = data["RESULT"]
            if error.get("CODE") == "INFO-200" and first == 1:
                return
            raise RuntimeError(f"ECOS {error.get('CODE')}: {error.get('MESSAGE')}")

        statistics = data["StatisticSearch"]
        rows = statistics["row"]
        if not rows:
            raise RuntimeError("ECOS 응답에 조회 결과 행이 없습니다.")
        yield from rows
        first += len(rows)
        if first > int(statistics["list_total_count"]):
            return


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

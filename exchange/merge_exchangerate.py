from datetime import date, datetime
from zoneinfo import ZoneInfo

from config.currency import CURRENCY_LIST

from exchange.colombia_trm import fetch_cop_per_usd
from exchange.ecos import fetch_ecos_rate
from exchange.exchangeratedev import fetch_exchange_rate
from exchange.frankfurter import fetch_frankfurter_rate
from exchange.koreaexim import fetch_koreaexim_rate


KST = ZoneInfo("Asia/Seoul")


def collect_exchange_rate():
    result_map = {}

    # 누락된 통화 확인
    def get_missing_currency():
        return [
            currency
            for currency in CURRENCY_LIST
            if currency not in result_map
        ]

    # 수집 결과 병합
    def merge_result(result):
        for item in result:
            currency = item["currency"]

            if currency in CURRENCY_LIST:
                result_map.setdefault(currency, item)

    # 실시간 환율 우선
    try:
        result = fetch_exchange_rate()
        merge_result(result)
        print(f"[exchangerate.dev] 수집: {len(result)}개")
    except Exception as error:
        print(f"[exchangerate.dev] 오류: {type(error).__name__}")

    # 빠진 통화만 일별 환율로 보완
    for provider, fetch_rates in (
        ("ECOS", fetch_ecos_rate),
        ("Frankfurter", fetch_frankfurter_rate),
        ("KOREAEXIM", fetch_koreaexim_rate),
    ):
        missing_currency = get_missing_currency()
        if not missing_currency:
            break
        print(f"[{provider}] 조회 대상: {missing_currency}")
        try:
            result = fetch_rates(missing_currency)
            merge_result(result)
            print(f"[{provider}] 수집: {len(result)}개")
        except Exception as error:
            print(f"[{provider}] 오류: {type(error).__name__}")

    if "COP" in CURRENCY_LIST and "COP" not in result_map and "USD" in result_map:
        usd = result_map["USD"]
        day = date.fromisoformat(usd["date"])
        try:
            cop_per_usd = fetch_cop_per_usd(day, day).get(day)
            if cop_per_usd is not None:
                result_map["COP"] = {
                    "date": usd["date"],
                    "currency": "COP",
                    "rate": usd["rate"] / cop_per_usd,
                    "provider": "colombia_trm",
                    "source": "cross_rate",
                    "effective_at": day.isoformat(),
                    "krw_effective_at": usd["effective_at"],
                    "is_stale": usd["is_stale"],
                    "collected_at": datetime.now(KST).isoformat(),
                }
        except Exception as error:
            print(f"[콜롬비아 TRM] 오류: {type(error).__name__}")

    # 기존 통화 목록 순서대로 반환
    return [
        result_map[currency]
        for currency in CURRENCY_LIST
        if currency in result_map
    ]


if __name__ == "__main__":
    from pprint import pprint
    from collections import Counter

    result = collect_exchange_rate()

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

    provider_count = Counter(
        item["provider"]
        for item in result
    )

    print("\n===== 최종 수집 결과 =====")
    print(f"수집 대상: {len(CURRENCY_LIST)}개")
    print(f"수집 성공: {len(result)}개")
    print(f"누락 통화: {missing_currency}")

    print("\n===== API별 수집 결과 =====")

    for provider, count in provider_count.items():
        print(f"{provider}: {count}개")

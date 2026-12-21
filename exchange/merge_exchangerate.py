from config.currency import CURRENCY_LIST

from exchange.exchangeratedev import fetch_exchange_rate
from exchange.ecos import fetch_ecos_rate
from exchange.koreaexim import fetch_koreaexim_rate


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

    # 1차: exchangerate.dev
    try:
        result = fetch_exchange_rate()
        merge_result(result)

        print(f"[exchangerate.dev] 수집: {len(result)}개")

    except Exception as error:
        print(f"[exchangerate.dev] 오류: {type(error).__name__}")

    # 2차: 한국은행 ECOS
    missing_currency = get_missing_currency()

    if missing_currency:
        print(f"[ECOS] 조회 대상: {missing_currency}")

        try:
            result = fetch_ecos_rate(missing_currency)
            merge_result(result)

            print(f"[ECOS] 수집: {len(result)}개")

        except Exception as error:
            print(f"[ECOS] 오류: {type(error).__name__}")

    # 3차: 한국수출입은행
    missing_currency = get_missing_currency()

    if missing_currency:
        print(f"[KOREAEXIM] 조회 대상: {missing_currency}")

        try:
            result = fetch_koreaexim_rate(missing_currency)
            merge_result(result)

            print(f"[KOREAEXIM] 수집: {len(result)}개")

        except Exception as error:
            print(f"[KOREAEXIM] 오류: {type(error).__name__}")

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
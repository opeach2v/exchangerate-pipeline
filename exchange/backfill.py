import logging
from collections import defaultdict
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from config.currency import CURRENCY_LIST, CURRENCY_QUOTE_UNITS
from config.supabase import ExchangeRates
from exchange.ecos import fetch_ecos_history
from exchange.koreaexim import fetch_koreaexim_rate
from exchange.market_calendar import is_non_business_day


KST = ZoneInfo("Asia/Seoul")
LOGGER = logging.getLogger(__name__)


def parse_dates(start_date, end_date):
    start, end = date.fromisoformat(start_date), date.fromisoformat(end_date)
    if not start <= end < datetime.now(KST).date():
        raise ValueError("시작일과 종료일을 한국시간 기준 어제까지의 순서대로 지정하세요.")
    return start, end


def missing_rates(store, start, end):
    existing = defaultdict(set)
    offset = 0
    while True:
        page = store.select(
            select="date,currency", order="date,currency", offset=offset, limit=500,
            **{"and": f"(date.gte.{start},date.lte.{end})"},
        )
        if not page:
            break
        for row in page:
            existing[date.fromisoformat(row["date"])].add(row["currency"])
        offset += len(page)
    days = (start + timedelta(days=offset) for offset in range((end - start).days + 1))
    return {day: set(CURRENCY_LIST) - existing[day] for day in days}


def insert_rates(store, day, rates):
    rows = []
    for currency, (rate, last_at) in sorted(rates.items()):
        unit = CURRENCY_QUOTE_UNITS.get(currency, 1)
        rows.append({
            "date": day.isoformat(), "currency": currency, "unit": unit,
            "rate_avg": rate * unit, "last_at": last_at,
        })
    return store.upsert(rows, preserve_existing=True)


def carry_forward_rates(store, day):
    previous_day = day - timedelta(days=1)
    previous = store.select(select="currency,unit,rate_avg,last_at", date=f"eq.{previous_day}")
    rows = [{**row, "date": day.isoformat()} for row in previous if row["currency"] in CURRENCY_LIST]
    added = store.upsert(rows, preserve_existing=True)
    today = store.select(select="currency", date=f"eq.{day}")
    missing = set(CURRENCY_LIST) - {row["currency"] for row in today}
    LOGGER.info("%s 휴일 환율 이월 %d행 (전날 %s), 누락 통화 %s",
                day, added, previous_day, sorted(missing))
    return added, missing


def backfill_daily(start, end):
    inserted = 0
    store = ExchangeRates()
    pending = {day: missing for day, missing in missing_rates(store, start, end).items() if missing}
    if not pending:
        return 0
    business_days = {day for day in pending if not is_non_business_day(day)}
    ecos_rates = defaultdict(dict)
    if business_days:
        for item in fetch_ecos_history(min(business_days), max(business_days)):
            day = date.fromisoformat(item["date"])
            currency = item["currency"]
            if day in business_days and currency in pending[day]:
                ecos_rates[day].setdefault(currency, (item["rate"], item["collected_at"]))

    for day, missing in pending.items():
        if day not in business_days:
            added, _ = carry_forward_rates(store, day)
            inserted += added
            continue
        rates = ecos_rates[day]
        remaining = missing - rates.keys()
        if remaining:
            for item in fetch_koreaexim_rate(remaining, target_date=day):
                rates.setdefault(item["currency"], (item["rate"], item["collected_at"]))
        added = insert_rates(store, day, rates)
        inserted += added
        LOGGER.info("%s 일별 환율 저장 %d행, 원천 데이터 없음 %s", day, added, sorted(missing - rates.keys()))
    return inserted

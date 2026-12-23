import logging
from collections import defaultdict
from contextlib import closing
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from config.currency import CURRENCY_LIST, CURRENCY_QUOTE_UNITS
from config.postgres import DB_HOST, DB_NAME, DB_PASSWORD, DB_PORT, DB_USER
from exchange.ecos import fetch_ecos_history
from exchange.koreaexim import fetch_koreaexim_rate
from exchange.market_calendar import is_non_business_day


KST = ZoneInfo("Asia/Seoul")
LOGGER = logging.getLogger(__name__)
INSERT_RATE = """
    INSERT INTO public.exchange_rate (date, currency, unit, rate_avg, last_at)
    VALUES (%s, %s, %s, round(%s::numeric, 2), %s)
    ON CONFLICT (date, currency) DO NOTHING
"""


def parse_dates(start_date, end_date):
    start, end = date.fromisoformat(start_date), date.fromisoformat(end_date)
    if not start <= end < datetime.now(KST).date():
        raise ValueError("시작일과 종료일을 한국시간 기준 어제까지의 순서대로 지정하세요.")
    return start, end


def connect():
    import psycopg2

    if not all((DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD)):
        raise RuntimeError("PIPELINE_DB 연결 설정을 확인하세요.")
    return psycopg2.connect(
        host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER,
        password=DB_PASSWORD, connect_timeout=10,
    )


def missing_rates(connection, start, end):
    existing = defaultdict(set)
    with connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT date, currency FROM public.exchange_rate WHERE date BETWEEN %s AND %s",
            (start, end),
        )
        for day, currency in cursor:
            existing[day].add(currency)
    days = (start + timedelta(days=offset) for offset in range((end - start).days + 1))
    return {day: set(CURRENCY_LIST) - existing[day] for day in days}


def insert_rates(connection, day, rates):
    rows = []
    for currency, (rate, last_at) in sorted(rates.items()):
        unit = CURRENCY_QUOTE_UNITS.get(currency, 1)
        rows.append((day, currency, unit, rate * unit, last_at))
    if not rows:
        return 0
    with connection, connection.cursor() as cursor:
        cursor.executemany(INSERT_RATE, rows)
        return cursor.rowcount


def carry_forward_rates(connection, day):
    previous_day = day - timedelta(days=1)
    with connection, connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO public.exchange_rate (date, currency, unit, rate_avg, last_at)
            SELECT %s, currency, unit, rate_avg, last_at
            FROM public.exchange_rate
            WHERE date = %s AND currency = ANY(%s)
            ON CONFLICT (date, currency) DO NOTHING
            """,
            (day, previous_day, CURRENCY_LIST),
        )
        added = cursor.rowcount
        cursor.execute("SELECT currency FROM public.exchange_rate WHERE date = %s", (day,))
        missing = set(CURRENCY_LIST) - {currency for currency, in cursor}
    LOGGER.info("%s 휴일 환율 이월 %d행 (전날 %s), 원본 누락 통화 %s",
                day, added, previous_day, sorted(missing))
    return added, missing


def backfill_daily(start, end):
    inserted = 0
    with closing(connect()) as connection:
        pending = {day: missing for day, missing in missing_rates(connection, start, end).items() if missing}
        if not pending:
            return 0
        business_days = {day for day in pending if not is_non_business_day(day)}
        ecos_rates = defaultdict(dict)
        if business_days:
            for item in fetch_ecos_history(min(business_days), max(business_days)):
                day, currency = date.fromisoformat(item["date"]), item["currency"]
                if day in business_days and currency in pending[day]:
                    ecos_rates[day].setdefault(currency, (item["rate"], item["collected_at"]))

        for day, missing in pending.items():
            if day not in business_days:
                added, _ = carry_forward_rates(connection, day)
                inserted += added
                continue
            rates = ecos_rates[day]
            remaining = missing - rates.keys()
            if remaining:
                for item in fetch_koreaexim_rate(remaining, target_date=day):
                    rates.setdefault(item["currency"], (item["rate"], item["collected_at"]))
            added = insert_rates(connection, day, rates)
            inserted += added
            LOGGER.info("%s 일별 환율 저장 %d행, 원천 데이터 없음 %s", day, added, sorted(missing - rates.keys()))
    return inserted

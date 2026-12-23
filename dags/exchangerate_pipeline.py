import json
from os import getenv

import pendulum
from airflow.sdk import DAG, task
from airflow.timetables.trigger import MultipleCronTriggerTimetable

default_args = dict(
    owner= 'exchange-air',
    email= ['sg-jang@greenbricks.co.kr'],
    email_on_failure = True,
    email_on_retry= False,
    retries = 3
)


with DAG(
    'exchangerate-stream',
    default_args=default_args,
    start_date=pendulum.datetime(2026, 12, 21, 12, tz='Asia/Seoul'),
    schedule=MultipleCronTriggerTimetable(
        '0 */3 * * 1-5',
        '0 0 * * 0,6',
        timezone='Asia/Seoul',
    ),
    catchup=False,
    is_paused_upon_creation=False,
) as dag:
    # 1. 환율 수집
    @task(task_id='get_exchangerate')
    def get_merge_exchangerate_data():
        from contextlib import closing

        from exchange.backfill import carry_forward_rates, connect
        from exchange.market_calendar import is_non_business_day
        from exchange.merge_exchangerate import collect_exchange_rate

        day = pendulum.now('Asia/Seoul').date()
        if is_non_business_day(day):
            with closing(connect()) as connection:
                _, missing = carry_forward_rates(connection, day)
            if missing:
                raise RuntimeError(f'{day}에 이월할 전날 환율이 없는 통화: {sorted(missing)}')
            return None

        rates = collect_exchange_rate()
        if not rates:
            raise RuntimeError('수집된 환율이 없습니다.')
        return rates

    # 2. kafka로 환율 전송
    @task(task_id='publish_exchangerate')
    def publish_exchangerate(rates):
        from airflow.exceptions import AirflowSkipException
        from kafka import KafkaProducer
        from config.currency import CURRENCY_QUOTE_UNITS

        if rates is None:
            raise AirflowSkipException('휴일 환율을 PostgreSQL에서 이월했습니다.')

        topic = 'exchangerate_data'
        partition_by_unit = {1: 0, 100: 1}
        records_by_partition = {}
        for item in rates:
            unit = CURRENCY_QUOTE_UNITS.get(item['currency'], 1)
            partition = partition_by_unit[unit]
            records_by_partition.setdefault(partition, []).append(
                {**item, 'rate': item['rate'] * unit}
            )

        producer = KafkaProducer(
            bootstrap_servers=getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092').split(','),
            acks='all',
            max_block_ms=5000,
        )
        try:
            if not records_by_partition.keys() <= producer.partitions_for(topic):
                raise RuntimeError(f'{topic} 토픽에 파티션 0과 1이 필요합니다.')

            for partition, records in records_by_partition.items():
                payload = json.dumps(records).encode('utf-8')
                producer.send(topic, payload, partition=partition).get(timeout=30)
        finally:
            producer.close(timeout=5)

    # 3. Spark 작업 실행 및 완료 확인
    @task(task_id='call_spark')
    def call_spark():
        from urllib.request import Request, urlopen

        request = Request('http://spark-runner:8082/run', method='POST')
        with urlopen(request, timeout=1600) as response:
            response.read()

    published = publish_exchangerate(get_merge_exchangerate_data())
    published >> call_spark()

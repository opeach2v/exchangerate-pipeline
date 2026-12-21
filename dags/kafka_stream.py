import json
from os import getenv

import pendulum
from airflow.sdk import DAG, task
from airflow.timetables.trigger import CronTriggerTimetable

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
    schedule=CronTriggerTimetable('0 */3 * * *', timezone='Asia/Seoul'),
    catchup=False,
    is_paused_upon_creation=False,
) as dag:
    # 1. 환율 수집
    @task(task_id='get_exchangerate')
    def get_merge_exchangerate_data():
        from exchange.merge_exchangerate import collect_exchange_rate

        rates = collect_exchange_rate()
        if not rates:
            raise RuntimeError('수집된 환율이 없습니다.')
        return rates

    # 2. kafka로 환율 전송
    @task(task_id='publish_exchangerate')
    def publish_exchangerate(rates):
        from kafka import KafkaProducer
        from config.currency import CURRENCY_QUOTE_UNITS

        # 수집된 1단위 환율을 Kafka에서 사용할 통화별 고시 단위로 환산한다.
        records = []
        for item in rates:
            unit = CURRENCY_QUOTE_UNITS.get(item['currency'], 1)
            records.append({**item, 'rate': item['rate'] * unit, 'unit': unit})

        payload = json.dumps(records).encode('utf-8')
        producer = KafkaProducer(
            bootstrap_servers=getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092').split(','),
            acks='all',
            max_block_ms=5000,
        )
        try:
            producer.send('exchangerate_data', payload).get(timeout=30)
        finally:
            producer.close(timeout=5)

    publish_exchangerate(get_merge_exchangerate_data())

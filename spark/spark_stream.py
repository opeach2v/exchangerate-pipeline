import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import ArrayType, DoubleType, StringType, StructField, StructType

from config.postgres import DB_HOST, DB_NAME, DB_PASSWORD, DB_PORT, DB_USER


KAFKA_TOPIC = 'exchangerate_data'
TIME_ZONE = 'Asia/Seoul'
RATE_SCHEMA = ArrayType(StructType([
    StructField('currency', StringType()),
    StructField('rate', DoubleType()),
    StructField('collected_at', StringType()),
]))
UPSERT_RATE = '''
    INSERT INTO public.exchange_rate (date, currency, unit, rate_avg, last_at)
    VALUES (%s, %s, %s, round(%s::numeric, 2), %s::timestamptz)
    ON CONFLICT (date, currency) DO UPDATE SET
        unit = EXCLUDED.unit,
        rate_avg = EXCLUDED.rate_avg,
        last_at = EXCLUDED.last_at
'''


def calculate_daily_rates(messages):
    rates = messages.select(
        F.when(F.col('partition') == 0, 1).when(F.col('partition') == 1, 100).alias('unit'),
        F.explode(F.from_json(F.col('value').cast('string'), RATE_SCHEMA, {'mode': 'FAILFAST'})).alias('quote'),
    ).select(
        'quote.currency',
        'unit',
        'quote.rate',
        F.to_timestamp('quote.collected_at').alias('collected_at'),
    )
    return rates.withColumn('date', F.to_date('collected_at')).groupBy('date', 'currency', 'unit').agg(
        F.avg('rate').alias('rate_avg'),
        F.max('collected_at').alias('last_at'),
    )


def write_daily_rates(batch, _batch_id):
    import psycopg

    rows = batch.select(
        'date', 'currency', 'unit', 'rate_avg',
        F.date_format('last_at', "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX").alias('last_at'),
    ).collect()
    if not rows:
        return

    with psycopg.connect(
        host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER,
        password=DB_PASSWORD, connect_timeout=10, options=f'-c timezone={TIME_ZONE}',
    ) as conn:
        with conn.cursor() as cursor:
            cursor.executemany(UPSERT_RATE, [tuple(row) for row in rows])


def spark_stream():
    if not all((DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD)):
        raise RuntimeError('PIPELINE_DB_HOST, PORT, NAME, USER, PASSWORD 설정을 확인하세요.')

    spark = (
        SparkSession.builder.appName('ExchangeRateDailyAverage')
        .config('spark.sql.session.timeZone', TIME_ZONE)
        .config('spark.sql.shuffle.partitions', 2)
        .getOrCreate()
    )
    try:
        messages = (
            spark.readStream.format('kafka')
            .option('kafka.bootstrap.servers', os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092'))
            .option('subscribe', KAFKA_TOPIC)
            .option('startingOffsets', 'earliest')
            .load()
        )
        query = (
            calculate_daily_rates(messages).writeStream
            .outputMode('update')
            .option('checkpointLocation', os.getenv('SPARK_CHECKPOINT_DIR', '/opt/spark/state/exchange-rate'))
            .foreachBatch(write_daily_rates)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == '__main__':
    spark_stream()

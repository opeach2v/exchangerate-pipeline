import os
from functools import partial

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import ArrayType, DoubleType, StringType, StructField, StructType

from config.supabase import ExchangeRates


KAFKA_TOPIC = 'exchangerate_data'
TIME_ZONE = 'Asia/Seoul'
RATE_SCHEMA = ArrayType(StructType([
    StructField('currency', StringType()),
    StructField('rate', DoubleType()),
    StructField('collected_at', StringType()),
]))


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


def write_daily_rates(batch, _batch_id, *, store):
    rows = batch.select(
        'date', 'currency', 'unit', 'rate_avg',
        F.date_format('last_at', "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX").alias('last_at'),
    ).collect()
    for start in range(0, len(rows), 500):
        payload = [row.asDict() for row in rows[start:start + 500]]
        for row in payload:
            row['date'] = row['date'].isoformat()
        store.upsert(payload)


def spark_stream():
    store = ExchangeRates()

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
            .foreachBatch(partial(write_daily_rates, store=store))
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == '__main__':
    spark_stream()

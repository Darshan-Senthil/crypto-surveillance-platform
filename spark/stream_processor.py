import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp,
    avg, min, max,
    window, round as spark_round
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, LongType
)

load_dotenv(dotenv_path="../.env")

KAFKA_BROKER  = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC   = os.getenv("KAFKA_TOPIC", "coinbase_ticker")
POSTGRES_URL  = os.getenv("POSTGRES_URL")
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASS = os.getenv("POSTGRES_PASSWORD")

ticker_schema = StructType([
    StructField("type",          StringType(), True),
    StructField("sequence",      LongType(),   True),
    StructField("product_id",    StringType(), True),
    StructField("price",         StringType(), True),
    StructField("open_24h",      StringType(), True),
    StructField("volume_24h",    StringType(), True),
    StructField("low_24h",       StringType(), True),
    StructField("high_24h",      StringType(), True),
    StructField("volume_30d",    StringType(), True),
    StructField("best_bid",      StringType(), True),
    StructField("best_bid_size", StringType(), True),
    StructField("best_ask",      StringType(), True),
    StructField("best_ask_size", StringType(), True),
    StructField("side",          StringType(), True),
    StructField("time",          StringType(), True),
    StructField("trade_id",      LongType(),   True),
    StructField("last_size",     StringType(), True),
])

def create_spark_session():
    return (
        SparkSession.builder
        .appName("CryptoMetricsToPostgres")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
                "org.postgresql:postgresql:42.6.0")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.streaming.stateStore.maintenanceInterval", "60s")
        .getOrCreate()
    )

def parse_ticker(df):
    return (
        df.selectExpr("CAST(value AS STRING) as raw_value", "timestamp as kafka_timestamp")
        .select(
            from_json(col("raw_value"), ticker_schema).alias("data"),
            col("kafka_timestamp")
        )
        .select(
            col("data.product_id"),
            col("data.price").cast(DoubleType()).alias("price"),
            col("data.best_bid").cast(DoubleType()).alias("best_bid"),
            col("data.best_ask").cast(DoubleType()).alias("best_ask"),
            col("data.volume_24h").cast(DoubleType()).alias("volume_24h"),
            to_timestamp(col("data.time")).alias("event_time"),
        )
        .filter(col("price").isNotNull())
        .filter(col("product_id").isNotNull())
    )

def compute_metrics(df):
    return (
        df
        .withWatermark("event_time", "30 seconds")
        .groupBy(
            window(col("event_time"), "1 minute", "10 seconds"),
            col("product_id")
        )
        .agg(
            spark_round(avg("price"), 2).alias("avg_price"),
            spark_round(min("price"), 2).alias("min_price"),
            spark_round(max("price"), 2).alias("max_price"),
            spark_round(avg(col("best_ask") - col("best_bid")), 4).alias("avg_spread"),
            spark_round(avg("volume_24h"), 2).alias("avg_volume_24h"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("product_id"),
            col("avg_price"),
            col("min_price"),
            col("max_price"),
            col("avg_spread"),
            col("avg_volume_24h"),
            spark_round(col("max_price") - col("min_price"), 2).alias("price_range")
        )
    )

def write_to_postgres(batch_df, batch_id):
    count = batch_df.count()
    if count == 0:
        return

    import psycopg2

    conn = psycopg2.connect(
        host="localhost",
        port=5432,
        dbname="crypto_db",
        user=POSTGRES_USER,
        password=POSTGRES_PASS
    )
    cursor = conn.cursor()

    rows = batch_df.collect()
    for row in rows:
        cursor.execute("""
            INSERT INTO ticker_metrics (
                window_start, window_end, product_id,
                avg_price, min_price, max_price,
                avg_spread, avg_volume_24h, price_range
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (window_start, window_end, product_id)
            DO UPDATE SET
                avg_price      = EXCLUDED.avg_price,
                min_price      = EXCLUDED.min_price,
                max_price      = EXCLUDED.max_price,
                avg_spread     = EXCLUDED.avg_spread,
                avg_volume_24h = EXCLUDED.avg_volume_24h,
                price_range    = EXCLUDED.price_range
        """, (
            row.window_start, row.window_end, row.product_id,
            row.avg_price, row.min_price, row.max_price,
            row.avg_spread, row.avg_volume_24h, row.price_range
        ))

    conn.commit()
    cursor.close()
    conn.close()
    print(f"[Postgres] Batch {batch_id} upserted — {count} rows")

def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("group.id", "spark-crypto-processor")
        .load()
    )

    parsed_df = parse_ticker(raw_df)
    metrics_df = compute_metrics(parsed_df)

    query = (
        metrics_df.writeStream
        .outputMode("update")
        .foreachBatch(write_to_postgres)
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("[Spark] Metrics stream running → Postgres")
    query.awaitTermination()

if __name__ == "__main__":
    main()

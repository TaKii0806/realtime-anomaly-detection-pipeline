from __future__ import annotations
import psycopg
import logging
import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession, DataFrame, functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType, BooleanType

logger = logging.getLogger(__name__)
load_dotenv()

def create_streaming_spark_session(app_name: str = "CryptoStreamingBars", driver_memory: str | None = None) -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.caseSensitive", "true")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", driver_memory or os.getenv("SPARK_DRIVER_MEMORY", "768m"))
        .getOrCreate()
    )

TRADE_SCHEMA = StructType([
    StructField("symbol", StringType()),
    StructField("trade_id", LongType()),
    StructField("price", DoubleType()),
    StructField("quantity", DoubleType()),
    StructField("trade_time_ms", LongType()),
    StructField("is_buyer_maker", BooleanType())
])

def parse_kafka_trade(raw_df: DataFrame) -> DataFrame:
    return (
        raw_df
        .select(F.from_json(F.col("value").cast("string"), TRADE_SCHEMA).alias("data"))
        .select("data.*")
        .filter(F.col("symbol").isNotNull())
        .filter(F.length(F.trim(F.col("symbol"))) > 0)
        .filter(F.col("price") > 0)
        .filter(F.col("quantity") > 0)
        .filter(F.col("trade_time_ms").isNotNull())
        .withColumn("event_time", (F.col("trade_time_ms") / 1000).cast("timestamp"))
        .withColumn("trade_value", F.col("price") * F.col("quantity"))
    )

def aggregate_streaming_bars(trades_df: DataFrame, watermark_delay: str = "10 seconds", bar_duration: str = "1 minute", bar_seconds: int = 60) -> DataFrame:
    tmp = (
        trades_df
        .withWatermark("event_time", watermark_delay)
        .groupBy(F.window("event_time", bar_duration).alias("w"), F.col("symbol"))
        .agg(
            F.min_by("price", F.struct("event_time", "trade_id")).alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.max_by("price", F.struct("event_time", "trade_id")).alias("close"),
            F.sum("quantity").alias("volume"),
            F.count("*").cast("int").alias("trade_count"),
        )
    )
    return (
        tmp.select(
            F.col("symbol"),
            F.lit(bar_seconds).alias("bar_seconds"),
            (F.unix_timestamp(F.col("w.start")) * 1000).cast("long").alias("bar_start_ms"),
            "open", "high", "low", "close", "volume", "trade_count",
            F.to_date(F.col("w.start")).alias("bar_date")
        )
    )

def write_batch_to_sinks(batch_df: DataFrame, batch_id: int, lake_path: str, conn_info: str) -> None:
    if batch_df.isEmpty():
        return
    batch_df.persist()
    try:
        #Parquet
        batch_df.write.mode("append").partitionBy("bar_date").parquet(lake_path)
        #Postgres
        rows = batch_df.collect()
        sql = """
        INSERT INTO ops.bars (symbol, bar_seconds, bar_start_ms, open, high, low, close, volume, trade_count)
        VALUES (%s, %s , %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT(symbol, bar_seconds, bar_start_ms)
        DO UPDATE
        SET open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low, close = EXCLUDED.close, volume = EXCLUDED.volume, trade_count = EXCLUDED.trade_count;
        """
        params = [(r['symbol'], r['bar_seconds'], r['bar_start_ms'], r['open'], r['high'], r['low'], r['close'], r['volume'], r['trade_count']) for r in rows]
        
        with psycopg.connect(conn_info) as conn:
            with conn.cursor() as cur:
                cur.executemany(sql, params)
        logger.info("[%d]: %d bars successfully saved to data lake and PostgreSQL", batch_id, len(rows))
    finally:
        batch_df.unpersist()


def run_streaming_job(
    checkpoint_path:str = "data/checkpoints/spark_bars_1m",
    lake_path:str | None = None,
    conn_info:str | None = None,
    kafka_bootstrap_servers:str | None = None,
):

    DB_CONN = conn_info or os.getenv("DATABASE_URL")
    if not DB_CONN:
        raise ValueError ("DATABASE_URL is not set. Please define it in your .env file or system environment.")
    KAFKA_BOOTSTRAP = kafka_bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    PARQUET_LAKE_PATH = lake_path or os.getenv("PARQUET_LAKE_PATH", "data/lake/bars_1m")
    spark = create_streaming_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    raw_kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", "trades.raw")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed_trades = parse_kafka_trade(raw_kafka_df)
    streaming_bars = aggregate_streaming_bars(parsed_trades)
    
    query = (streaming_bars.writeStream.outputMode("update").foreachBatch(
        lambda batch_df, batch_id: write_batch_to_sinks(batch_df, batch_id, PARQUET_LAKE_PATH, DB_CONN)
    )
    .option("checkpointLocation", checkpoint_path)
    .start()
    )
    try:
        query.awaitTermination()
    finally:
        if query.isActive:
            query.stop()
        spark.stop()

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        )
    run_streaming_job()
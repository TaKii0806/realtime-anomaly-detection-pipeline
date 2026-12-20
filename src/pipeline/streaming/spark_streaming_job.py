from __future__ import annotations

import logging
import os

from dotenv import load_dotenv
from pyspark.sql import SparkSession

from pipeline.streaming.spark_streaming_bars import run_streaming_bar
from pipeline.streaming.spark_streaming_dlq import run_streaming_dlq
from pipeline.streaming.spark_streaming_trade import run_streaming_trades

logger = logging.getLogger(__name__)
load_dotenv()

def create_streaming_spark_session(app_name: str = "CryptoStreaming", driver_memory: str | None = None) -> SparkSession:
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

def run_streaming_job(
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
    raw_dlq_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", "trades.dlq")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    writers = [
        run_streaming_bar(raw_kafka_df, DB_CONN, PARQUET_LAKE_PATH),
        run_streaming_trades(raw_kafka_df, DB_CONN),
        run_streaming_dlq(raw_dlq_df, DB_CONN)
    ]
    queries = [w.start() for w in writers]
    try:
        spark.streams.awaitAnyTermination()
    finally:
        for q in spark.streams.active:
            q.stop()
        spark.stop()

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        )
    logging.getLogger("py4j").setLevel(logging.WARNING)
    run_streaming_job()
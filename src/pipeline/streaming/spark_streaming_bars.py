from __future__ import annotations

import logging

import psycopg
from dotenv import load_dotenv
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DoubleType, LongType, StringType, StructField, StructType

logger = logging.getLogger(__name__)
load_dotenv()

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
        
        with psycopg.connect(conn_info) as conn, conn.cursor() as cur:
            cur.executemany(sql, params)
        logger.info("[%d]: %d bars successfully saved to data lake and PostgreSQL", batch_id, len(rows))
    finally:
        batch_df.unpersist()


def run_streaming_bar(
    raw_kafka_df: DataFrame,
    conn_info:str,
    lake_path:str,
    checkpoint_path:str = "data/checkpoints/spark_bars_1m",
):
    parsed_trades = parse_kafka_trade(raw_kafka_df)
    streaming_bars = aggregate_streaming_bars(parsed_trades)
    
    query = (streaming_bars.writeStream.outputMode("update").foreachBatch(
        lambda batch_df, batch_id: write_batch_to_sinks(batch_df, batch_id, lake_path, conn_info)
    )
    .option("checkpointLocation", checkpoint_path)
    )
    return query
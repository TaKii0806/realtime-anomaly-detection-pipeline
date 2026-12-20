from __future__ import annotations

import logging

import psycopg
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.streaming.spark_streaming_bars import TRADE_SCHEMA

logger = logging.getLogger(__name__)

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
        .withColumn("ingested_at_ms", F.unix_millis(F.current_timestamp()))
    )

def write_batch_to_sink(batch_df: DataFrame, batch_id: int, conn_info: str) -> None:
    if batch_df.isEmpty():
        return
    sql = """
        INSERT INTO raw.trades (symbol, trade_id, price, quantity, trade_time_ms, is_buyer_maker, ingested_at_ms) 
        VALUES (%s, %s, %s, %s, %s, %s, %s) 
        ON CONFLICT (symbol, trade_id) DO NOTHING;
        """
    rows = batch_df.collect()
    with psycopg.connect(conn_info) as conn:
        with conn.cursor() as cur:
            params = [(r['symbol'], r['trade_id'], r['price'], r['quantity'], r['trade_time_ms'], r['is_buyer_maker'], r['ingested_at_ms']) for r in rows]
            cur.executemany(sql, params)
        logger.info("[%d]: %d trades successfully saved to PostgreSQL", batch_id, len(rows))

def run_streaming_trades(
    raw_kafka_df: DataFrame,
    conn_info:str,
    trades_checkpoint_path:str = "data/checkpoints/spark_trades",
):

    parsed_trade = parse_kafka_trade(raw_kafka_df)
    query = (
        parsed_trade.writeStream.outputMode("append").foreachBatch(
            lambda batch_df, batch_id: write_batch_to_sink(batch_df, batch_id, conn_info)
        )
        .option("checkpointLocation", trades_checkpoint_path)
    )
    return query
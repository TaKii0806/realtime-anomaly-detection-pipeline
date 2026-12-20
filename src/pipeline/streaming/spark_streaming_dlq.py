from __future__ import annotations

import json
import logging

import psycopg
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

logger = logging.getLogger(__name__)

DLQ_SCHEMA = StructType([
    StructField("reason", StringType()),
    StructField("raw", StringType())
])

def parse_kafka_trade(raw_df: DataFrame) -> DataFrame:
    return (
        raw_df
        .select(F.col("value").cast("string").alias("raw_value"))
        .select("raw_value", F.from_json(F.col("raw_value"), DLQ_SCHEMA).alias("data"))
        .select("raw_value", "data.*")
        .withColumn("reason", F.coalesce(F.col("reason"), F.lit("unknown")))
        .withColumn("raw", F.coalesce(F.col("raw"), F.col("raw_value")))
        .withColumn("received_at_ms", F.unix_millis(F.current_timestamp()))
        .drop("raw_value")
    )

def write_batch_to_sink(batch_df: DataFrame, batch_id: int, conn_info: str) -> None:
    if batch_df.isEmpty():
        return
    row = batch_df.collect()
    sql = "INSERT INTO raw.rejected_events (received_at_ms, reason, raw_payload) VALUES(%s, %s, %s::jsonb)"
    with psycopg.connect(conn_info) as conn:
        with conn.cursor() as cur:
            params = []
            for r in row:
                try:
                    val = json.loads(r["raw"])
                    val = json.dumps(val)
                except (ValueError, TypeError):
                    val = json.dumps(r["raw"])
                finally:
                    params.append((r["received_at_ms"], r["reason"], val))
            cur.executemany(sql, params)
        logger.info("[%d]: %d rejected_events successfully saved to PostgreSQL", batch_id, len(row))


def run_streaming_dlq(
    raw_kafka_df: DataFrame,
    conn_info:str,
    dlq_checkpoint_path:str = "data/checkpoints/spark_dlq",
):
    rejected_trades = parse_kafka_trade(raw_kafka_df)
    query = (rejected_trades.writeStream.outputMode("append")
            .foreachBatch(
                lambda batch_df, batch_id:write_batch_to_sink(batch_df, batch_id, conn_info)
            )
            .option("checkpointLocation", dlq_checkpoint_path)
            )
    return query
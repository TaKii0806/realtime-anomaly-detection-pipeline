"""Unit tests for Spark Structured Streaming transformations in spark_streaming_job.py."""

import json
import pytest
from pyspark.sql import SparkSession

from pipeline.streaming.spark_streaming_job import (
    aggregate_streaming_bars,
    parse_kafka_trade,
)


@pytest.fixture(scope="module")
def spark():
    """Provide a lightweight local SparkSession for DataFrame transformation unit tests."""
    session = (
        SparkSession.builder
        .appName("TestCryptoStreaming")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.caseSensitive", "true")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_parse_kafka_trade_filters_invalid_and_corrupt_json(spark, tmp_path):
    """Verify valid Trade JSON payloads are parsed and corrupt/invalid rows are dropped."""
    raw_file = tmp_path / "kafka_messages.txt"
    lines = [
        json.dumps({"symbol": "BTCUSDT", "trade_id": 10, "price": 80000.0, "quantity": 0.5, "trade_time_ms": 1700000041000, "is_buyer_maker": False}),
        json.dumps({"symbol": "   ", "trade_id": 11, "price": 80000.0, "quantity": 0.5, "trade_time_ms": 1700000042000, "is_buyer_maker": False}),
        json.dumps({"symbol": "BTCUSDT", "trade_id": 12, "price": -50.0, "quantity": 0.5, "trade_time_ms": 1700000043000, "is_buyer_maker": False}),
        "NOT_VALID_JSON",
    ]
    raw_file.write_text("\n".join(lines), encoding="utf-8")

    raw_df = spark.read.text(str(raw_file))
    parsed_rows = parse_kafka_trade(raw_df).collect()

    assert len(parsed_rows) == 1
    row = parsed_rows[0]
    assert row["symbol"] == "BTCUSDT"
    assert row["trade_id"] == 10
    assert row["price"] == pytest.approx(80000.0)
    assert row["trade_value"] == pytest.approx(40000.0)


def test_aggregate_streaming_bars_computes_ohlcv_and_bar_date(spark, tmp_path):
    """Verify OHLCV aggregation, tie-breaking, bar_start_ms, and bar_date partition column."""
    raw_file = tmp_path / "trades.txt"
    base_ms = 1700000040000  # 2023-11-14 22:14:00 UTC
    lines = [
        json.dumps({"symbol": "BTCUSDT", "trade_id": 2, "price": 80200.0, "quantity": 1.0, "trade_time_ms": base_ms + 1000, "is_buyer_maker": False}),
        json.dumps({"symbol": "BTCUSDT", "trade_id": 1, "price": 80000.0, "quantity": 2.0, "trade_time_ms": base_ms + 1000, "is_buyer_maker": True}),
        json.dumps({"symbol": "BTCUSDT", "trade_id": 5, "price": 80500.0, "quantity": 0.5, "trade_time_ms": base_ms + 30000, "is_buyer_maker": False}),
    ]
    raw_file.write_text("\n".join(lines), encoding="utf-8")

    raw_df = spark.read.text(str(raw_file))
    trades_df = parse_kafka_trade(raw_df)
    bars_df = aggregate_streaming_bars(trades_df)

    assert "bar_date" in bars_df.columns
    rows = bars_df.collect()
    assert len(rows) == 1
    bar = rows[0]
    assert bar["symbol"] == "BTCUSDT"
    assert bar["bar_seconds"] == 60
    assert bar["bar_start_ms"] == base_ms
    assert bar["open"] == pytest.approx(80000.0)
    assert bar["high"] == pytest.approx(80500.0)
    assert bar["low"] == pytest.approx(80000.0)
    assert bar["close"] == pytest.approx(80500.0)
    assert bar["volume"] == pytest.approx(3.5)
    assert bar["trade_count"] == 3
    assert str(bar["bar_date"]) == "2023-11-14"

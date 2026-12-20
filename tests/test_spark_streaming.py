"""Unit tests for Spark Structured Streaming transformations (bars, trades, DLQ)."""

import json

import pytest
from pyspark.sql import SparkSession

from pipeline.streaming.spark_streaming_bars import (
    aggregate_streaming_bars,
    parse_kafka_trade,
)
from pipeline.streaming.spark_streaming_dlq import (
    parse_kafka_trade as parse_kafka_dlq,
)
from pipeline.streaming.spark_streaming_trade import (
    parse_kafka_trade as parse_kafka_raw_trade,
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


def test_parse_kafka_raw_trade_adds_ingested_at_ms(spark, tmp_path):
    """Verify raw trade stream parser filters invalid rows and attaches UTC ingested_at_ms."""
    raw_file = tmp_path / "raw_trades.txt"
    lines = [
        json.dumps({"symbol": "BTCUSDT", "trade_id": 100, "price": 65000.5, "quantity": 0.1, "trade_time_ms": 1700000041000, "is_buyer_maker": True}),
        json.dumps({"symbol": "BTCUSDT", "trade_id": 101, "price": 0.0, "quantity": 0.1, "trade_time_ms": 1700000042000, "is_buyer_maker": False}),
        "CORRUPT",
    ]
    raw_file.write_text("\n".join(lines), encoding="utf-8")

    raw_df = spark.read.text(str(raw_file))
    rows = parse_kafka_raw_trade(raw_df).collect()

    assert len(rows) == 1
    row = rows[0]
    assert row["symbol"] == "BTCUSDT"
    assert row["trade_id"] == 100
    assert row["is_buyer_maker"] is True
    assert isinstance(row["ingested_at_ms"], int)
    assert row["ingested_at_ms"] > 0


def test_parse_kafka_dlq_handles_valid_and_corrupt_payloads(spark, tmp_path):
    """Verify DLQ parser extracts reason/raw and falls back safely on non-JSON messages."""
    raw_file = tmp_path / "dlq_messages.txt"
    lines = [
        json.dumps({"reason": "negative price", "raw": {"s": "BTCUSDT", "p": "-10"}}),
        "NOT_VALID_JSON",
    ]
    raw_file.write_text("\n".join(lines), encoding="utf-8")

    raw_df = spark.read.text(str(raw_file))
    parsed_df = parse_kafka_dlq(raw_df)

    assert "raw_value" not in parsed_df.columns
    rows = parsed_df.collect()
    assert len(rows) == 2

    by_reason = {r["reason"]: r for r in rows}
    assert "negative price" in by_reason
    assert json.loads(by_reason["negative price"]["raw"]) == {"s": "BTCUSDT", "p": "-10"}
    assert isinstance(by_reason["negative price"]["received_at_ms"], int)

    assert "unknown" in by_reason
    assert by_reason["unknown"]["raw"] == "NOT_VALID_JSON"
    assert by_reason["unknown"]["received_at_ms"] > 0

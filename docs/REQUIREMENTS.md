# REQUIREMENTS — System Specification (Data Engineering MVP)

This document defines the implemented scope, functional requirements, measured non-functional targets, and roadmap for the **Real-time Crypto Anomaly Detection Pipeline**.

---

## 1. Overview & Architecture

```text
Binance WebSocket / ReplaySource
  -> Python asyncio Ingestion (validation, bounded queue, DLQ routing)
  -> Apache Kafka 3.8 (KRaft: trades.raw, trades.dlq)
  -> PySpark Structured Streaming 3.5 (1 SparkSession: bars + raw trades + DLQ)
     -> Snappy Parquet Data Lake (partitioned by bar_date)
     -> PostgreSQL 16 (raw & ops schemas; RBAC, Trigger, Window Function, Procedure)
  -> Processing Worker (RollingZScoreDetector + ops.detector_config) & FastAPI REST API
  -> dbt Core 1.12 (staging views -> Kimball Star Schema & SCD Type 2 -> BI marts)
  -> Apache Airflow 2.10 (hourly freshness -> dbt build -> gap audit -> XCom notify)
  -> Metabase v0.56 (read-only BI dashboard via bi_reader role)
```

---

## 2. Functional Requirements (FR)

- **FR-1 (Live & Replay Ingestion):** Stream real-time trades from Binance WebSocket (`wss://stream.binance.com:9443/ws/<symbol>@trade`) with exponential backoff + jitter, and support offline replay via `ReplaySource` (`data/samples/btcusdt_sample.jsonl`).
- **FR-2 (Schema Validation & DLQ Routing):** Validate required fields, symbol match, finite positive `price`/`quantity`, and future timestamp checks. Route invalid payloads with reasons to `trades.dlq` (or `raw.rejected_events` in direct Postgres fallback mode).
- **FR-3 (Streaming & Storage):**
  - Run 3 concurrent PySpark Structured Streaming queries in a single `SparkSession` (`spark_streaming_job.py`) with isolated checkpoint directories.
  - Persist 1-minute OHLCV bars to Snappy-compressed Parquet partitioned by `bar_date` and upsert into `ops.bars` (`ON CONFLICT DO UPDATE`).
  - Persist valid raw trades idempotently into `raw.trades` (`ON CONFLICT (symbol, trade_id) DO NOTHING`) and dead-letter payloads safely into `raw.rejected_events` (`JSONB`).
- **FR-4 (Database Engineering & RBAC):** Provide least-privilege PostgreSQL roles (`app_writer`, `dbt_runner`, `bi_reader` with `ALTER DEFAULT PRIVILEGES FOR ROLE dbt_runner`), an audit trigger (`trg_detector_config_audit`), a gap-detection window function (`ops.fn_find_trade_gaps`), and a retention stored procedure (`ops.sp_maintain_raw_trades`).
- **FR-5 (Batch Anomaly Worker & REST API):**
  - `process.py` aggregates closed 1-minute bars (fallback mode when Spark is stopped), loads detector parameters from `ops.detector_config`, runs `RollingZScoreDetector` (closing price with `min_pct_change = 0.005` deadband and `std >= 1e-6` floor), and commits bars, alerts, and checkpoint atomically in one transaction.
  - Serve operational data via FastAPI (`GET /health`, `/trades/latest`, `/bars`, `/alerts`, `/stats`).
- **FR-6 (Data Warehouse, Orchestration & BI):**
  - Transform operational tables into a Kimball Star Schema via dbt Core (`staging` views, 4 dimensions including SCD Type 2 `dim_detector`, incremental `fact_bars_1m` with 15-minute lookback, Point-in-Time SCD2 `fact_alerts`, and 2 BI marts) verified by 49 automated data quality tests.
  - Orchestrate hourly checks and warehouse builds with Apache Airflow (`warehouse_hourly`: `check_source_freshness >> run_dbt_build >> check_trade_gaps >> notify`) with `retries=2` and `retry_delay=2m`.
  - Visualize market and alert metrics in Metabase using the read-only `bi_reader` role.

---

## 3. Non-Functional Requirements & Measured Results

| Requirement | Target | Measured Result |
|---|---|---|
| **Batch write throughput** | Efficient bulk ingestion | `6,937.3 rows/s` (batch 500 vs `318.7 rows/s` single-row — **21.8x faster**) |
| **Time-range query latency** | Sub-millisecond lookup | `0.320 ms` Index Scan vs `2.059 ms` Seq Scan (**6.4x faster, -93% buffer I/O**) |
| **Storage compression** | Columnar Data Lake savings | Snappy Parquet `20,334 B` vs raw JSONL `289,496 B` (**14.2x / -93.0%**) |
| **Streaming RAM footprint** | Fit comfortably on 16 GB host | 3 concurrent Spark queries in 1 JVM: **`1,022 MiB` RAM** (~1.7 GB with Kafka + Postgres) |
| **Idempotency & Quality** | Zero duplicates on rerun | `dbt build` **61/61 PASS**; `pytest` **52/52 PASS**; `ops.fn_find_trade_gaps` verified `0` false gaps |
| **Resilience** | Safe failure isolation | Freshness stale alert retries 2× then blocks downstream tasks (`upstream_failed`); recovers cleanly to 4/4 `success` |

---

## 4. Roadmap (`develop` branch — Post-MVP)

1. Multivariate `IsolationForestDetector` with synthetic anomaly injection & **MLflow** experiment tracking (WP7).
2. **ONNX Runtime** model export, latency benchmark, and FastAPI `POST /predict` endpoint (WP8).
3. Full DevSecOps suite: STRIDE threat model, `bandit`, `pip-audit`, and `trivy` container scanning (WP9).
4. Warehouse expansion: `fact_trades` incremental model (see [DATA_MODEL.md](DATA_MODEL.md)).

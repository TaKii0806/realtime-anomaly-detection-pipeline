# Real-Time Crypto Market Data Pipeline

[![CI](https://github.com/TaKii0806/realtime-anomaly-detection-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/TaKii0806/realtime-anomaly-detection-pipeline/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-3.8-231F20?logo=apachekafka&logoColor=white)
![Spark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-1.12-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE?logo=apacheairflow&logoColor=white)

Streams live BTC/USDT trades from Binance through Kafka and PySpark Structured Streaming into PostgreSQL and a Parquet data lake, models them into a Kimball star schema with dbt, and runs hourly ELT with Airflow behind a Metabase dashboard. A rolling z-score worker flags abnormal price moves. The whole stack runs locally on Docker Compose.

## Highlights

- **Streaming ingestion** – async Python producer with validation, backpressure and a dead-letter topic; one Spark job runs three streaming queries (1-minute OHLCV bars, raw trades, DLQ).
- **PostgreSQL design** – separate `raw` / `ops` / `staging` / `marts` schemas, least-privilege roles, an audit trigger and a window-function check for missing trade IDs.
- **Star schema in dbt** – 4 dimensions (one SCD Type 2), an incremental fact table, 2 BI marts, 49 data tests.
- **Orchestration & BI** – hourly Airflow DAG (source freshness → `dbt build` → gap audit); Metabase reads `marts` through a read-only role.
- **CI** – GitHub Actions runs gitleaks, ruff, `dbt parse` and 52 pytest tests against a Postgres service container.

## Architecture

```mermaid
flowchart LR
    WS["Binance WebSocket"] --> ING["Python ingestion"]
    ING --> KR["Kafka: trades.raw"]
    ING --> KD["Kafka: trades.dlq"]
    KR --> SPK["PySpark Structured Streaming"]
    KD --> SPK
    SPK --> LAKE["Parquet data lake"]
    SPK --> PG[("PostgreSQL: raw / ops")]
    PG <--> ZS["Z-score worker"]
    PG --> DBT["dbt: staging → marts"]
    AF["Airflow (hourly)"] -.-> DBT
    DBT --> MB["Metabase"]
    PG --> API["FastAPI"]
```

## Screenshots

**dbt lineage**
![dbt lineage](docs/assets/dbt_lineage.png)

**Airflow DAG**
![Airflow DAG](docs/assets/airflow_dag_green.png)

**Metabase dashboard**
![Metabase dashboard](docs/assets/dashboard.png)

## Results

Measured locally (16 GB RAM laptop, Docker Desktop) on ~266k live Binance trades collected by the pipeline.

| Area | Result | How it was measured |
|---|---|---|
| Batch inserts | 319 → 6,937 rows/s (21.8×) | per-row commits vs 500-row `executemany` |
| Time-range query | 2.06 → 0.32 ms, 288 → 20 buffers (−93% I/O) | composite index on `(symbol, trade_time_ms)`, `EXPLAIN (ANALYZE, BUFFERS)` |
| Storage | 283 KB JSONL → 20 KB Parquet (14.2× smaller) | Snappy, same 2.1k-trade sample |
| Streaming footprint | ~1.0 GiB for Spark running all 3 queries | `docker stats` |
| Data quality | `dbt build` 61/61 passing (49 tests) | `dbt build` |
| Tests | 52 passing, CI green | `pytest`, GitHub Actions |

## Engineering notes

**False gaps in the trade-ID audit.** The gap check reported 261 gaps on 2,116 contiguous trades. `LAG()` was ordered by timestamp, and Binance emits several trades in the same millisecond. Ordering by `trade_id` brought false positives to zero.

**Metabase could not see any tables.** dbt rebuilds the marts as `dbt_runner`, and default privileges set by the admin only cover objects the admin creates. Fixed with `ALTER DEFAULT PRIVILEGES FOR ROLE dbt_runner ... GRANT SELECT ... TO bi_reader`.

**Airflow UI dead after a reboot.** `airflow standalone` left a stale webserver PID file after an unclean shutdown, so the webserver never came back. The container entrypoint now removes the PID file before startup.

**Spark job refused to restart.** It failed with `Multiple streaming queries are concurrently using .../offsets`. Running `docker exec` without a TTY meant Ctrl+C killed only the client while `SparkSubmit` kept the checkpoint lock. Running with `-it` (or restarting the container) fixes it.

## Quick start

Compose profiles keep the stack within 16 GB: start `streaming` (Kafka + Spark) or `warehouse` (Airflow + Metabase), not both.

```bash
cp .env.example .env                       # set passwords and DATABASE_URL
pip install -e ".[dev,streaming]"
docker compose up -d postgres
docker compose --profile streaming up -d

# terminal 1: Spark job
docker exec -it crypto_dw_spark /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 \
  /app/src/pipeline/streaming/spark_streaming_job.py

# terminal 2: live trades -> Kafka
python -m pipeline.ingest --source binance --sink kafka
```

Warehouse, Airflow, Metabase, the API (`uvicorn pipeline.api.main:app`, docs at `/docs`) and tests are covered in [docs/SETUP.md](docs/SETUP.md).

## Repository layout

```text
dags/            Airflow DAG
db/init/         schemas, functions, triggers, roles
dbt_warehouse/   dbt project: staging, marts, snapshots, tests
docker/          Dockerfiles for Spark and Airflow
src/pipeline/    ingestion, streaming, processing, API
tests/           unit and integration tests
docs/            setup guide, data model, data dictionary
```

## Docs

- [Setup guide](docs/SETUP.md)
- [Data model](docs/DATA_MODEL.md)
- [Data dictionary](docs/DATA_DICTIONARY.md)
- [Requirements](docs/REQUIREMENTS.md)

## Roadmap

The current detector is a rolling z-score baseline on 1-minute close prices. Next:

- Isolation Forest on engineered features, with experiments tracked in MLflow
- ONNX Runtime inference behind a `/predict` endpoint
- Parquet compaction job; bandit, pip-audit and trivy in CI

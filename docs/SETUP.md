# Setup Guide

## Prerequisites

- Docker Desktop (allocate at least 8 GB RAM to Docker)
- Python 3.11
- ~16 GB system RAM if you plan to run one optional profile at a time

## Services

| Service | Compose profile | Port | Approx. RAM |
|---|---|---|---|
| PostgreSQL 16 | (default) | 5432 | ~50 MiB |
| Kafka 3.8 (KRaft) | `streaming` | 9092 | ~650 MiB |
| Spark 3.5 | `streaming` | – | ~1.0 GiB |
| Airflow 2.10 | `warehouse` | 8080 | up to 2 GB |
| Metabase 0.56 | `warehouse` | 3000 | up to 1.5 GB |

## 1. Environment

```bash
cp .env.example .env
pip install -e ".[dev,streaming]"
```

Set these in `.env`:

| Variable | Used by | Example |
|---|---|---|
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | Postgres container | `crypto_user`, `...`, `crypto_dw` |
| `DATABASE_URL` | ingestion, worker, API | `postgresql://crypto_user:<password>@localhost:5432/crypto_dw` |
| `DBT_USER`, `DBT_PASSWORD`, `DBT_HOST` | dbt, Airflow | `dbt_runner`, `...`, `localhost` |

The role passwords in `db/init/03_roles_and_grants.sql` and the defaults in `docker-compose.yml` are for local development and CI only. Change them before running anywhere shared.

Note: plain `.sql` files in `db/init/` do **not** read `.env`. For local runs, keep `DBT_PASSWORD` in `.env` matching `dbt_runner` in `db/init/03_roles_and_grants.sql` (or update both before initializing an empty Postgres volume).

## 2. Database

```bash
docker compose up -d postgres
```

Scripts in `db/init/` run on the first start of an empty volume and create the schemas, tables, functions, trigger and roles.

## 3. Streaming (Kafka + Spark)

```bash
docker compose --profile streaming up -d
```

Start the Spark job in its own terminal. Use `-it` so Ctrl+C stops the driver inside the container:

```bash
docker exec -it crypto_dw_spark /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 \
  /app/src/pipeline/streaming/spark_streaming_job.py
```

Send trades to Kafka from another terminal:

```bash
# live Binance stream
python -m pipeline.ingest --source binance --symbol BTCUSDT --sink kafka

# or replay the bundled sample
python -m pipeline.ingest --source replay --file data/samples/btcusdt_sample.jsonl --speed 0 --sink kafka
```

`--sink postgres` writes straight to PostgreSQL without Kafka/Spark. `--minutes N` stops after N minutes.

Run the anomaly worker (reads `threshold` and `window_size` from `ops.detector_config`):

```bash
python -m pipeline.processing.process
```

## 4. Warehouse (dbt, Airflow, Metabase)

Stop the streaming profile first to free memory:

```bash
docker compose --profile streaming stop
docker compose --profile warehouse up -d
```

Run dbt manually (dbt is installed separately from the Python package and does **not** auto-load `.env`, so export `DBT_PASSWORD` into your shell first):

```bash
pip install dbt-core==1.12.8 dbt-postgres==1.11.0

# Bash / macOS / Linux
set -a; source .env; set +a

# PowerShell (Windows)
# $env:DBT_PASSWORD = "<dbt_runner password from db/init/03_roles_and_grants.sql>"

cd dbt_warehouse
dbt build --profiles-dir .
```

**Airflow** – http://localhost:8080, user `admin`. Password:

```bash
docker exec crypto_dw_airflow cat /opt/airflow/standalone_admin_password.txt
```

If that file is missing (for example after recreating the container while reusing an existing `airflow_db` volume), reset the password:

```bash
docker exec -it crypto_dw_airflow airflow users reset-password -u admin -p <new_password>
```

Unpause `warehouse_hourly` to run every hour: `check_source_freshness → run_dbt_build → check_trade_gaps → notify`.

**Metabase** – http://localhost:3000. Add a PostgreSQL database with host `postgres` (Docker internal hostname), port `5432`, database `crypto_dw`, user `bi_reader` (password in `db/init/03_roles_and_grants.sql`). Only the `marts` schema is visible to this role.

## 5. API

```bash
uvicorn pipeline.api.main:app --reload
```

Swagger UI at http://127.0.0.1:8000/docs.

| Endpoint | Returns |
|---|---|
| `GET /health` | DB connectivity (503 if Postgres is down) |
| `GET /trades/latest` | latest raw trades |
| `GET /bars` | 1-minute OHLCV bars |
| `GET /alerts` | z-score alerts |
| `GET /stats` | trade/reject counts, error rate, p50/p95 ingest latency |

## 6. Tests and lint

Integration tests need the Postgres container running. They connect with `TEST_DATABASE_URL`, which defaults to the Compose default credentials; set it if you changed them.

```bash
ruff check src/ tests/ dags/
pytest -v
```

## Troubleshooting

- **`Multiple streaming queries are concurrently using .../offsets`** – an old `SparkSubmit` process still holds the checkpoint. Run `docker restart crypto_dw_spark`.
- **Metabase shows no tables** – check that `bi_reader` has `SELECT` on `marts` (see `db/init/03_roles_and_grants.sql`).
- **Out of memory** – run only one of `streaming` / `warehouse` alongside Postgres.

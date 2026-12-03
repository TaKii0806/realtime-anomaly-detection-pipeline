# DATA MODEL — Kimball Star Schema Data Warehouse Design

This document specifies the **OLAP / Data Warehouse** architecture on PostgreSQL 16, implemented with **dbt Core** (`dbt_warehouse/`). It decouples real-time operational ingestion/streaming tables (`raw`, `ops`) from clean, analytics-ready dimensional models (`staging`, `marts`) consumed by **BI Dashboards (Metabase / PowerBI)** and **AI Feature Engineering**.

---

## 1. Three-Layer ELT Data Flow (Medallion Architecture)

```mermaid
flowchart LR
    subgraph SRC["1. Source Layer (raw & ops)"]
        RT["raw.trades"]
        OB["ops.bars"]
        OA["ops.alerts"]
        OC["ops.detector_config"]
    end

    subgraph STG["2. Staging Layer (schema: staging, views)"]
        ST["stg_trades"]
        SB["stg_bars_1m"]
        SA["stg_alerts"]
    end

    subgraph MRT["3. Data Warehouse & BI Marts (schema: marts, tables)"]
        DS["dim_symbol (Seed)"]
        DD["dim_date"]
        DT["dim_time"]
        DC["dim_detector (SCD Type 2 Snapshot)"]

        FB["fact_bars_1m (Incremental + 15m Lookback)"]
        FA["fact_alerts"]
        FT["fact_trades"]

        MH["mart_market_hourly"]
        MD["mart_alerts_daily"]
    end

    RT --> ST --> FT
    OB --> SB --> FB
    OA --> SA --> FA
    OC --> DC

    DS --> FB
    DD --> FB
    DT --> FB
    DS --> FA
    DD --> FA
    DT --> FA
    DC --> FA

    FB --> MH
    FA --> MD
```

* **Layer 1 — Source (`raw`, `ops`):** Operational OLTP tables populated by `ingest.py` and `spark_streaming_job.py`. Heavy analytical queries must never run directly against these tables.
* **Layer 2 — Staging (`staging`):** Materialized as `VIEW`s (1:1 with source tables). Responsible for type casting, converting epoch milliseconds (`BIGINT`) into UTC `TIMESTAMPTZ`, deriving `date_key` (`YYYYMMDD`) and `time_key` (`HHMM`), and filtering invalid records.
* **Layer 3 — Marts (`marts`):** Materialized as `TABLE` / `INCREMENTAL` models following the **Kimball Star Schema** for sub-second BI queries and downstream ML pipelines.

---

## 2. Staging Layer Specification (`schema: staging`)

| Model | Source (`source`) | Materialization | Key Transformations |
|---|---|---|---|
| `stg_trades` | `raw.trades` | `view` | Cast `trade_time_ms` and `ingested_at_ms` to UTC `TIMESTAMPTZ`, compute `ingestion_latency_ms = ingested_at_ms - trade_time_ms`, `notional_usd = price * quantity`, derive `date_key` and `time_key`. |
| `stg_bars_1m` | `ops.bars` | `view` | Filter `bar_seconds = 60`, convert `bar_start_ms` to `bar_start_utc` (`TIMESTAMPTZ`), compute `range_pct = (high - low) / NULLIF(open, 0)` and `price_change_pct = (close - open) / NULLIF(open, 0)`, derive `date_key` and `time_key`. |
| `stg_alerts` | `ops.alerts` | `view` | Convert `bar_start_ms`, `bar_end_ms`, `created_at_ms` to UTC `TIMESTAMPTZ`, extract `details_json->>'alert_type'` and `details_json->>'severity'` from JSONB, derive `date_key` and `time_key`. |

---

## 3. Data Warehouse Layer Specification (`schema: marts`)

### 3.1 Dimension Tables

| Table | Build Strategy | Primary Key (`PK`) | Key Attributes |
|---|---|---|---|
| `dim_symbol` | `dbt seed` (`seeds/dim_symbol.csv`) | `symbol` | `base_asset` (BTC), `quote_asset` (USDT), `asset_class` (Layer-1), `exchange` (Binance), `is_active` |
| `dim_date` | `table` (SQL `generate_series`) | `date_key` (`INT`, e.g. `20261202`) | `full_date`, `year`, `quarter`, `month`, `month_name`, `day_of_week`, `day_name`, `is_weekend` |
| `dim_time` | `table` (1,440 rows: `00:00`–`23:59`) | `time_key` (`INT`, e.g. `0859`) | `hour_utc`, `minute_utc`, `time_label` (`08:59`), `trading_session` (`ASIA`, `EUROPE`, `US`) |
| `dim_detector` | **SCD Type 2** (via `snp_detector_config`) | `detector_sk` (`dbt_scd_id`) | `config_key`, `threshold`, `window_size`, `dbt_valid_from`, `dbt_valid_to`, `is_current` (`dbt_valid_to IS NULL`) |

> **Why split `dim_date` and `dim_time`?** A combined minute-level `dim_datetime` table over 5 years requires `5 × 365 × 1,440 ≈ 2.63M rows`. Splitting them reduces storage to `1,825 + 1,440 = 3,265 rows` (**800x smaller**), keeping dimensions memory-resident in PostgreSQL.

---

### 3.2 Fact Tables & Grain Declarations

| Table | Grain (What does a single row represent?) | Primary / Unique Key | Foreign Keys (`FK`) | Measures | Load Strategy |
|---|---|---|---|---|---|
| `fact_bars_1m` | **One 1-minute OHLCV bar** for **one `symbol`** at **one `bar_start_ms`** | `(symbol, bar_start_ms)` | `symbol`, `date_key`, `time_key` | `open`, `high`, `low`, `close`, `volume`, `trade_count`, `range_pct`, `price_change_pct`, `is_bullish` | **`incremental`** (`unique_key`, **15-min lookback**) |
| `fact_alerts` | **One anomaly alert event** emitted by **one `detector`** for **one `symbol`** at **`bar_end_ms`** | `alert_id` | `symbol`, `date_key`, `time_key`, `detector_sk` | `score`, `threshold`, `alert_type`, `severity`, `abs_score_ratio` (`abs(score) / threshold`) | `table` / `incremental` |
| `fact_trades` *(post-MVP expansion)* | **One executed trade** for **one `symbol`** identified by **`trade_id`** | `(symbol, trade_id)` | `symbol`, `date_key`, `time_key` | `price`, `quantity`, `notional_usd`, `is_buyer_maker`, `ingestion_latency_ms` | `incremental` |

---

### 3.3 Aggregated BI Marts (Metabase / PowerBI)

| Table | Grain | Upstream Sources (`ref`) | Key BI Metrics |
|---|---|---|---|
| `mart_market_hourly` | **One `symbol` per UTC hour** | `fact_bars_1m`, `dim_date`, `dim_symbol` | `hourly_open`, `hourly_high`, `hourly_low`, `hourly_close`, `total_volume`, `total_trades`, `avg_range_pct`, `bar_count` |
| `mart_alerts_daily` | **One `symbol` × one `detector` per UTC day** | `fact_alerts`, `dim_date`, `dim_symbol` | `alert_count`, `spike_count`, `plunge_count`, `max_abs_score`, `avg_abs_score` |

---

## 4. Entity Relationship Diagram — Kimball Star Schema (Mermaid ERD)

```mermaid
erDiagram
    dim_symbol   ||--o{ fact_bars_1m : "symbol"
    dim_date     ||--o{ fact_bars_1m : "date_key"
    dim_time     ||--o{ fact_bars_1m : "time_key"

    dim_symbol   ||--o{ fact_alerts  : "symbol"
    dim_date     ||--o{ fact_alerts  : "date_key"
    dim_time     ||--o{ fact_alerts  : "time_key"
    dim_detector ||--o{ fact_alerts  : "detector_sk (SCD2)"

    dim_symbol {
        varchar symbol PK
        varchar base_asset
        varchar quote_asset
        varchar asset_class
        varchar exchange
    }

    dim_date {
        int date_key PK
        date full_date
        int year
        int quarter
        int month
        int day_of_week
        boolean is_weekend
    }

    dim_time {
        int time_key PK
        int hour_utc
        int minute_utc
        varchar time_label
        varchar trading_session
    }

    dim_detector {
        varchar detector_sk PK "dbt_scd_id"
        varchar config_key
        numeric threshold
        int window_size
        timestamptz dbt_valid_from
        timestamptz dbt_valid_to
        boolean is_current
    }

    fact_bars_1m {
        varchar symbol PK, FK
        bigint bar_start_ms PK
        int date_key FK
        int time_key FK
        timestamptz bar_start_utc
        numeric open
        numeric high
        numeric low
        numeric close
        numeric volume
        int trade_count
        numeric range_pct
    }

    fact_alerts {
        bigint alert_id PK
        varchar symbol FK
        int date_key FK
        int time_key FK
        varchar detector_sk FK
        varchar detector
        varchar alert_type
        varchar severity
        double score
        double threshold
        timestamptz bar_end_utc
    }
```

---

## 5. Incremental Strategy, SCD Type 2 & Data Quality Tests (`dbt test`)

1. **15-Minute Lookback Window on `fact_bars_1m`:**
   * During incremental runs (`is_incremental()`), filters `bar_start_ms >= (SELECT MAX(bar_start_ms) - 15 * 60 * 1000 FROM {{ this }})` combined with `unique_key=['symbol', 'bar_start_ms']`.
   * *Rationale:* PySpark `outputMode("update")` continuously updates the active candle and accommodates late arrivals; re-scanning the trailing 15 rows over a B-Tree index takes `< 1 ms` while guaranteeing warehouse consistency.
2. **SCD Type 2 Snapshot (`snapshots/snp_detector_config.sql`):**
   * Tracks `ops.detector_config` using `strategy='check'` on `check_cols=['threshold', 'window_size']`.
   * On threshold updates, dbt automatically closes `dbt_valid_to` on the prior record and inserts a new active record (`dbt_valid_to IS NULL`).
3. **Automated Data Quality Tests (`dbt test`):**
   * **Generic tests (`schema.yml`):** `unique`, `not_null`, `relationships` (referential integrity against `dim_symbol`, `dim_date`, `dim_time`), and `accepted_values` (`severity`, `trading_session`).
   * **Singular tests (`tests/`):** custom SQL assertions ensuring `high >= low` and `volume >= 0` across all records in `fact_bars_1m`.

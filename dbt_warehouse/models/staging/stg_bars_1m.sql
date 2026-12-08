WITH source_bars AS (
    SELECT * FROM {{ source('ops', 'bars')}}
),

bars_cleaned AS (
    SELECT
        symbol, bar_seconds, bar_start_ms, open, high, low, close, volume, trade_count,
        to_timestamp(bar_start_ms / 1000.0) AS bar_start_utc,
        to_char(to_timestamp(bar_start_ms / 1000.0) AT TIME ZONE 'UTC', 'YYYYMMDD')::INT AS date_key,
        to_char(to_timestamp(bar_start_ms / 1000.0) AT TIME ZONE 'UTC', 'HH24MI')::INT AS time_key,
        (high - low) / NULLIF(open, 0) AS range_pct,
        (close - open) / NULLIF(open, 0) AS price_change_pct
    FROM source_bars
    WHERE bar_seconds = 60
)

SELECT * FROM bars_cleaned
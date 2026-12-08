WITH source_trades AS (
    SELECT * FROM {{ source('raw', 'trades')}}
),

trades_cleaned AS (
    SELECT 
        symbol, trade_id, price, quantity, is_buyer_maker, trade_time_ms, ingested_at_ms,
        (price * quantity) AS notional_usd,
        (ingested_at_ms - trade_time_ms) AS ingestion_latency_ms,
        to_timestamp(trade_time_ms / 1000.0) AS trade_time_utc,
        to_timestamp(ingested_at_ms / 1000.0) AS ingested_at_utc,
        to_char(to_timestamp(trade_time_ms / 1000.0) AT TIME ZONE 'UTC', 'YYYYMMDD')::INT AS date_key,
        to_char(to_timestamp(trade_time_ms / 1000.0) AT TIME ZONE 'UTC', 'HH24MI')::INT AS time_key
    FROM source_trades
    WHERE price > 0 AND quantity > 0
)

SELECT * FROM trades_cleaned
{{
    config(
        materialized = 'incremental',
        unique_key = ['symbol', 'bar_start_ms']
    )
}}

WITH source_bars AS (
    SELECT 
        symbol, 
        bar_start_ms, 
        date_key, 
        time_key, 
        bar_start_utc, 
        open, 
        high, 
        low, 
        close, 
        volume, 
        trade_count, 
        range_pct, 
        price_change_pct
    FROM {{ ref('stg_bars_1m') }}

    {% if is_incremental() %}
        WHERE bar_start_ms >= (
            SELECT COALESCE(MAX(bar_start_ms), 0) - (15 * 60 * 1000)
            FROM {{ this }} 
        )
    {% endif %}
)

SELECT 
    symbol, 
    bar_start_ms, 
    date_key, 
    time_key, 
    bar_start_utc, 
    open, 
    high, 
    low, 
    close, 
    volume, 
    trade_count, 
    range_pct, 
    price_change_pct, 
    (close >= open) AS is_bullish
FROM source_bars
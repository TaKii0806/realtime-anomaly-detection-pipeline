-- Ensure volume and trade_count are non-negative and present in fact_bars_1m.
SELECT
    symbol,
    bar_start_ms,
    volume,
    trade_count
FROM {{ ref('fact_bars_1m') }}
WHERE volume < 0
   OR trade_count < 0
   OR volume IS NULL
   OR trade_count IS NULL

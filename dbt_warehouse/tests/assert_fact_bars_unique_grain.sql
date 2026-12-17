-- Enforce composite grain uniqueness on (symbol, bar_start_ms) in fact_bars_1m.
SELECT
    symbol,
    bar_start_ms,
    COUNT(*) AS row_count
FROM {{ ref('fact_bars_1m') }}
GROUP BY symbol, bar_start_ms
HAVING COUNT(*) > 1

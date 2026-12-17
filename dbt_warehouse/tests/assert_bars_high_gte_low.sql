-- Ensure high price is always greater than or equal to low price in fact_bars_1m.
SELECT
    symbol,
    bar_start_ms,
    high,
    low
FROM {{ ref('fact_bars_1m') }}
WHERE high < low
   OR high IS NULL
   OR low IS NULL
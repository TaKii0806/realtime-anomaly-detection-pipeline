WITH time_spine AS (
    SELECT generate_series(0, 1439)::INT AS full_minute
)

SELECT
    ((full_minute / 60) * 100 + (full_minute % 60)) AS time_key,
    (full_minute / 60) AS hour_utc,
    (full_minute % 60) AS minute_utc,
    TO_CHAR(MAKE_INTERVAL(mins => full_minute), 'HH24:MI') AS time_label,
    CASE WHEN (full_minute / 60) <= 7 THEN 'ASIA' WHEN (full_minute / 60) <= 15 THEN 'EUROPE' ELSE 'US' END AS trading_session
FROM time_spine
WITH source_bars AS (
    SELECT
        symbol,
        bar_start_ms,
        open,
        high,
        low,
        close,
        volume,
        trade_count,
        range_pct,
        date_key,
        time_key
    FROM {{ ref('fact_bars_1m' ) }}
),

source_symbol AS (
    SELECT
        symbol,
        base_asset,
        quote_asset
    FROM {{ ref('dim_symbol') }}
),

source_date AS (
    SELECT
        date_key,
        full_date
    FROM {{ ref('dim_date') }}
),

source_time AS (
    SELECT
        hour_utc,
        time_key
    FROM {{ ref('dim_time') }}
)

SELECT
    sb.symbol,
    ss.base_asset,
    ss.quote_asset,
    sb.date_key,
    sd.full_date,
    (sd.full_date::timestamp + MAKE_INTERVAL(hours => st.hour_utc)) AT TIME ZONE 'UTC' AS hour_start_utc,
    st.hour_utc,
    (ARRAY_AGG(sb.open ORDER BY sb.bar_start_ms ASC))[1] AS hourly_open,
    MAX(sb.high) AS hourly_high,
    MIN(sb.low) AS hourly_low,
    (ARRAY_AGG(sb.close ORDER BY sb.bar_start_ms DESC))[1] AS hourly_close,
    SUM(sb.volume) AS total_volume,
    SUM(sb.trade_count) AS total_trades,
    AVG(sb.range_pct) AS avg_range_pct,
    COUNT(*) AS bar_count
FROM source_bars AS sb
LEFT JOIN source_symbol AS ss ON ss.symbol = sb.symbol
LEFT JOIN source_date AS sd ON sd.date_key = sb.date_key
LEFT JOIN source_time AS st ON st.time_key = sb.time_key
GROUP BY
    sb.symbol,
    hour_start_utc,
    ss.base_asset,
    ss.quote_asset,
    sb.date_key,
    sd.full_date,
    st.hour_utc
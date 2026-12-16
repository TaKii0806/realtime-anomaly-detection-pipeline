WITH source_alerts AS (
    SELECT
        alert_id,
        symbol,
        date_key,
        time_key,
        detector,
        alert_type,
        score,
        bar_start_ms
    FROM {{ ref('fact_alerts') }}     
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
        full_date,
        is_weekend
    FROM {{ ref('dim_date') }}
)

SELECT
    sa.symbol,
    ss.base_asset,
    ss.quote_asset,
    sa.detector,
    sa.date_key,
    sd.full_date,
    sd.is_weekend,
    COUNT(*) AS alert_count,
    COUNT(*) FILTER (WHERE sa.alert_type = 'PRICE_SPIKE') AS spike_count,
    COUNT(*) FILTER (WHERE sa.alert_type = 'PRICE_PLUNGE') AS plunge_count,
    MAX(ABS(sa.score)) AS max_abs_score,
    AVG(ABS(sa.score)) AS avg_abs_score
FROM source_alerts AS sa
LEFT JOIN source_symbol AS ss ON sa.symbol = ss.symbol
LEFT JOIN source_date AS sd ON sa.date_key = sd.date_key
GROUP BY
    sa.symbol,
    ss.base_asset,
    ss.quote_asset,
    sa.detector,
    sa.date_key,
    sd.full_date,
    sd.is_weekend
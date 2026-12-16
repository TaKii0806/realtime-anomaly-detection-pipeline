WITH source_alerts AS (
    SELECT
        alert_id,
        symbol,
        date_key,
        time_key,
        detector,
        alert_type,
        severity,
        score,
        threshold,
        bar_start_ms,
        bar_end_ms,
        bar_end_utc,
        created_at_utc
    FROM {{ ref('stg_alerts') }}
),

source_detector AS (
    SELECT
        detector_sk,
        config_key,
        CASE
            WHEN ROW_NUMBER() OVER (PARTITION BY config_key ORDER BY dbt_valid_from ASC) = 1
            THEN '1970-01-01 00:00:00+00'::timestamptz
            ELSE dbt_valid_from
        END AS effective_from,
        dbt_valid_to,
        is_current
    FROM {{ ref('dim_detector') }}
)

SELECT
    al.alert_id,
    al.symbol,
    al.date_key,
    al.time_key,
    de.detector_sk,
    al.detector,
    al.alert_type,
    al.severity,
    al.score,
    al.threshold,
    ABS(al.score) / NULLIF(al.threshold, 0) AS abs_score_ratio,
    al.bar_start_ms,
    al.bar_end_ms,
    al.bar_end_utc,
    al.created_at_utc
FROM source_alerts AS al
LEFT JOIN source_detector AS de
    ON al.detector = de.config_key
   AND al.created_at_utc >= de.effective_from
   AND al.created_at_utc < COALESCE(de.dbt_valid_to, '9999-12-31 23:59:59+00'::timestamptz)

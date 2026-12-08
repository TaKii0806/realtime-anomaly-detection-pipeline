with source_alert AS (
    SELECT * FROM {{ source('ops', 'alerts')}}
),

cleaned_alerts AS (
    SELECT
        alert_id, symbol, detector, bar_start_ms, bar_end_ms, score, threshold, created_at_ms, details_json,
        to_timestamp(bar_start_ms / 1000.0) AS bar_start_utc,
        to_timestamp(bar_end_ms / 1000.0) AS bar_end_utc,
        to_timestamp(created_at_ms / 1000.0) AS created_at_utc,
        to_char(to_timestamp(bar_end_ms / 1000.0) AT TIME ZONE 'UTC', 'YYYYMMDD')::INT AS date_key,
        to_char(to_timestamp(bar_end_ms / 1000.0) AT TIME ZONE 'UTC', 'HH24MI')::INT AS time_key,
        details_json->>'alert_type' AS alert_type,
        COALESCE(details_json->>'severity', 'MEDIUM') AS severity
    FROM source_alert
)


SELECT * FROM cleaned_alerts
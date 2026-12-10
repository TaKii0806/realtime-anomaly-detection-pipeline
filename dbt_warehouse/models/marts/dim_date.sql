WITH date_spine AS (
    SELECT generate_series('2025-01-01'::date, '2029-12-31'::date, interval '1 day')::date AS full_date
)

SELECT
    to_char(full_date, 'YYYYMMDD')::INT AS date_key,
    full_date,
    EXTRACT(YEAR FROM full_date)::INT AS year,
    EXTRACT(QUARTER FROM full_date)::INT AS quarter,
    EXTRACT(MONTH FROM full_date)::INT AS month,
    to_char(full_date, 'FMMonth') AS month_name,
    EXTRACT(DOW FROM full_date)::INT AS day_of_week,
    to_char(full_date, 'FMDay') AS day_name,
    (EXTRACT (DOW FROM full_date)::INT IN (0,6)) AS is_weekend
FROM date_spine

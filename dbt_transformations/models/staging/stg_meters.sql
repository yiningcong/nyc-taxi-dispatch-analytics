{{ config(materialized='view', schema='staging') }}
SELECT
    id,
    meter_id,
    building_id,
    reading_date,
    consumption_kwh,
    unit,
    created_at,
    updated_at
FROM
    {{ source('ingestion', 'raw_meter_readings') }}
WHERE
    is_deleted = FALSE

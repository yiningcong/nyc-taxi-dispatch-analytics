{{
    config(
        materialized='view',
        schema='staging'
    )
}}

SELECT
    id,
    building_id,
    name,
    building_type,
    created_at,
    updated_at
FROM {{ source('ingestion', 'raw_buildings') }}
WHERE is_deleted = FALSE

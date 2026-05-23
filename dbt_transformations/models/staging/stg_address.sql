{{ config(materialized='view', schema='staging') }}
SELECT
    id,
    address_id,
    building_id,
    street,
    city,
    postal_code,
    country,
    created_at,
    updated_at
FROM
    {{ source('ingestion', 'raw_addresses') }}
WHERE
    is_deleted = FALSE

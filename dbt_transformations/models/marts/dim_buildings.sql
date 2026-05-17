{{
    config(
        materialized='table',
        schema='analytics',
        unique_key='building_key'
    )
}}

SELECT 
    {{dbt_utils.generate_surrogate_key(['building_id']) }} AS building_key,
    building_id,
    name,
    building_type,
    CREATED_AT,
    CURRENT_TIMESTAMP as dbt_loaded_at
FROM {{ ref('stg_buildings') }}
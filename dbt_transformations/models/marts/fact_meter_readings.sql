{{ config(
    materialized = 'incremental',
    schema = 'analytics',
    unique_key = ['meter_id', 'reading_date']
) }}

SELECT
    mr.meter_id,
    mr.building_id,
    mr.reading_date,
    mr.consumption_kwh,
    mr.created_at,
    md5(
        coalesce(mr.meter_id, '')
        || '|'
        || coalesce(cast(mr.reading_date AS text), '')
    ) AS meter_reading_key,
    current_timestamp AS dbt_loaded_at
FROM {{ ref('stg_meters') }} AS mr
WHERE
    1 = 1
    {% if is_incremental() %}
    -- This SQL only runs during incremental builds
        AND mr.created_at > (
            SELECT max(prev.created_at)
            FROM {{ this }} AS prev
        )
    {% endif %}

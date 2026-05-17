{ { config(
    materialized = 'incremental', -- Only load new or changed records instead of rebuilding the entire table every time (Full Refresh (normal table))
    schema = 'analytics',
    unique_key = ['meter_id', 'reading_date'] 
    -- This is the combination of columns that uniquely identifies a record in the target table (analytics.meter_readings), used to determine which records to update or insert during incremental builds. 
    -- No unique_key can cause problem: Duplicate records on each run
    -- Fix: Always specify unique_key for incremental models
) } }

SELECT
    { { dbt_utils.generate_surrogate_key(['meter_id', 'reading_date']) } } as meter_reading_key,
    mr.meter_id,
    mr.building_id,
    mr.reading_date,
    mr.consumption_kwh,
    mr.created_at,
    CURRENT_TIMESTAMP as dbt_loaded_at
FROM
    { { ref('stg_meter_readings') } } mr
WHERE 1=1
    {% if is_incremental() % }
    -- This SQL only runs during incremental builds
    AND mr.created_at > (SELECT MAX(created_at) FROM {{ this }}) -- (this = analytics.meter_readings, target table)
    {% endif %}

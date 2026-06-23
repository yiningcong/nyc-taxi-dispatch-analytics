{{ config(unique_key = 'hotspot_id') }} with base as (
    select *
    from
        {{ ref('prep_zone_activity') }}
),

scored as (
    select
        zone_id,
        hour_of_day,
        day_of_week,
        trip_count,
        request_count,
        total_orders,
        latest_event_at,
        case
            when max(total_orders) over () = 0 then 0::numeric
            else round(
                total_orders::numeric / max(total_orders) over (),
                4
            )
        end as demand_index,
        round(trip_count::numeric / (request_count + 1), 4) as supply_index
    from
        base
)

select
    zone_id,
    hour_of_day,
    day_of_week,
    demand_index,
    supply_index,
    latest_event_at as detected_at,
    latest_event_at as generated_at,
    false as is_deleted,
    concat(zone_id, '-', day_of_week, '-', hour_of_day) as hotspot_id,
    round(demand_index - supply_index, 4) as gap_score,
    case
        when demand_index >= 0.8 then 3
        when demand_index >= 0.5 then 2
        else 1
    end as demand_level,
    current_timestamp as created_at,
    current_timestamp as updated_at
from
    scored
where
    latest_event_at is not null
    {% if is_incremental() %}
        and latest_event_at >= (
            select coalesce(max(generated_at), '1900-01-01'::timestamp)
            from
                {{ this }}
        )
    {% endif %}

{{ config(unique_key = 'assignment_id') }} with forecast as (
    select
        zone_id,
        forecast_window_start,
        forecast_window_end,
        predicted_trips,
        predicted_wait_minutes,
        greatest(
            round(
                (predicted_trips * 18.0)
                - (coalesce(predicted_wait_minutes, 0) * 0.8),
                2
            ),
            0
        ) as expected_earnings
    from
        {{ ref('dispatch_demand_forecasts') }}
),

active_drivers as (
    select
        driver_id,
        coalesce(current_zone, home_zone) as zone_id,
        row_number() over (
            partition by coalesce(current_zone, home_zone)
            order by
                driver_id
        ) as zone_rank
    from
        {{ ref('stg_driver_profiles') }}
    where
        lower(coalesce(status, '')) in ('available', 'idle')
        and coalesce(current_zone, home_zone) is not null
),

active_vehicles as (
    select
        vehicle_id,
        current_zone as zone_id,
        row_number() over (
            partition by current_zone
            order by
                vehicle_id
        ) as zone_rank
    from
        {{ ref('stg_vehicle_profiles') }}
    where
        lower(coalesce(status, '')) in ('available', 'idle')
        and current_zone is not null
),

paired as (
    select
        f.zone_id,
        f.forecast_window_start,
        f.forecast_window_end,
        f.predicted_trips,
        f.expected_earnings,
        d.driver_id,
        v.vehicle_id,
        d.zone_rank
    from
        forecast as f
    inner join active_drivers as d on f.zone_id = d.zone_id
    inner join active_vehicles as v
        on
            f.zone_id = v.zone_id
            and d.zone_rank = v.zone_rank
    where
        d.zone_rank <= 10
)

select
    driver_id,
    vehicle_id,
    zone_id,
    forecast_window_start as shift_start,
    forecast_window_end as shift_end,
    'recommended' as assignment_status,
    expected_earnings,
    false as is_deleted,
    concat(
        'asg-',
        zone_id,
        '-',
        to_char(
            forecast_window_start at time zone 'UTC',
            'YYYYMMDDHH24MISS'
        ),
        '-',
        zone_rank
    ) as assignment_id,
    greatest(predicted_trips, 0)::int as expected_trip_count,
    current_timestamp as created_at,
    current_timestamp as updated_at
from
    paired
{% if is_incremental() %}
    where
        forecast_window_start >= (
            select coalesce(max(shift_start), '1900-01-01'::timestamp)
            from
                {{ this }}
        )
{% endif %}

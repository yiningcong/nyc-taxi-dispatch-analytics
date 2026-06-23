{{ config(
    unique_key = ['zone_id', 'forecast_window_start', 'forecast_window_end']
) }} with latest_hotspots as (
    select *
    from
        (
            select
                *,
                row_number() over (
                    partition by zone_id
                    order by
                        generated_at desc,
                        hotspot_id desc
                ) as row_num
            from
                {{ ref('zone_hotspots') }}
        ) as ranked
    where
        row_num = 1
),

request_totals as (
    select
        zone_id,
        sum(request_count) as predicted_trips,
        max(latest_event_at) as latest_request_at
    from
        {{ ref('prep_zone_activity') }}
    group by
        1
),

supply as (
    select
        zone_id,
        available_vehicle_count,
        latest_supply_event_at
    from
        {{ ref('prep_zone_supply') }}
),

merged as (
    select
        h.zone_id,
        h.generated_at,
        h.gap_score,
        coalesce(r.predicted_trips, 0) as predicted_trips,
        coalesce(s.available_vehicle_count, 0) as predicted_available_vehicles,
        greatest(
            coalesce(h.generated_at, '1900-01-01'::timestamp),
            coalesce(r.latest_request_at, '1900-01-01'::timestamp),
            coalesce(
                s.latest_supply_event_at,
                '1900-01-01'::timestamp
            )
        ) as latest_signal_at
    from
        latest_hotspots as h
    left join request_totals as r on h.zone_id = r.zone_id
    left join supply as s on h.zone_id = s.zone_id
)

select
    zone_id,
    generated_at as forecast_window_start,
    predicted_trips,
    predicted_available_vehicles,
    'real_time_imbalance_index_v1' as forecast_model,
    false as is_deleted,
    generated_at + interval '1 hour' as forecast_window_end,
    round(
        (
            predicted_trips::numeric / (predicted_available_vehicles + 1)
        ) * 6,
        2
    ) as predicted_wait_minutes,
    round(1 - least(abs(gap_score), 1), 4) as confidence_score,
    current_timestamp as created_at,
    current_timestamp as updated_at
from
    merged
{% if is_incremental() %}
    where
        latest_signal_at >= (
            select
                coalesce(
                    max(forecast_window_start),
                    '1900-01-01'::timestamp
                )
            from
                {{ this }}
        )
{% endif %}

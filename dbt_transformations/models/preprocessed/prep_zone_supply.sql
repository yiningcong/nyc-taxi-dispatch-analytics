{{ config(unique_key = 'zone_supply_key') }} with active_vehicles as (
  select
    current_zone as zone_id,
    count(*) as available_vehicle_count,
    max(coalesce(active_since, updated_at, created_at)) as latest_vehicle_event_at
  from
    {{ ref('stg_vehicle_profiles') }}
  where
    lower(coalesce(status, '')) in ('available', 'idle')
    and current_zone is not null
  group by
    1
),
active_drivers as (
  select
    coalesce(current_zone, home_zone) as zone_id,
    count(*) as available_driver_count,
    max(coalesce(updated_at, created_at)) as latest_driver_event_at
  from
    {{ ref('stg_driver_profiles') }}
  where
    lower(coalesce(status, '')) in ('available', 'idle')
    and coalesce(current_zone, home_zone) is not null
  group by
    1
),
merged as (
  select
    coalesce(v.zone_id, d.zone_id) as zone_id,
    coalesce(v.available_vehicle_count, 0) as available_vehicle_count,
    coalesce(d.available_driver_count, 0) as available_driver_count,
    greatest(
      coalesce(
        v.latest_vehicle_event_at,
        '1900-01-01' :: timestamp
      ),
      coalesce(
        d.latest_driver_event_at,
        '1900-01-01' :: timestamp
      )
    ) as latest_supply_event_at
  from
    active_vehicles v full
    outer join active_drivers d on v.zone_id = d.zone_id
)
select
  {{ generate_surrogate_key(['zone_id']) }} as zone_supply_key,
  zone_id,
  available_vehicle_count,
  available_driver_count,
  latest_supply_event_at,
  current_timestamp as created_at,
  current_timestamp as updated_at
from
  merged
where
  zone_id is not null
{% if is_incremental() %}
  and latest_supply_event_at >= (
    select
      coalesce(
        max(latest_supply_event_at),
        '1900-01-01' :: timestamp
      )
    from
      {{ this }}
  )
{% endif %}

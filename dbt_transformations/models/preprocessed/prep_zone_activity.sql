{{ config(unique_key = 'zone_activity_key') }} with trip_activity as (
  select
    pickup_zone as zone_id,
    extract(
      hour
      from
        pickup_datetime
    ) :: int as hour_of_day,
    (
      extract(
        isodow
        from
          pickup_datetime
      ) :: int - 1
    ) as day_of_week,
    count(*) as trip_count,
    0 as request_count,
    max(
      coalesce(updated_at, created_at, pickup_datetime)
    ) as latest_event_at
  from
    {{ ref('stg_taxi_trips') }}
  where
    pickup_datetime is not null
  group by
    1,
    2,
    3
),
request_activity as (
  select
    request_zone as zone_id,
    extract(
      hour
      from
        request_time
    ) :: int as hour_of_day,
    (
      extract(
        isodow
        from
          request_time
      ) :: int - 1
    ) as day_of_week,
    0 as trip_count,
    count(*) as request_count,
    max(coalesce(updated_at, created_at, request_time)) as latest_event_at
  from
    {{ ref('stg_ride_requests') }}
  where
    request_time is not null
  group by
    1,
    2,
    3
),
combined as (
  select
    *
  from
    trip_activity
  union
  all
  select
    *
  from
    request_activity
),
aggregated as (
  select
    zone_id,
    hour_of_day,
    day_of_week,
    sum(trip_count) as trip_count,
    sum(request_count) as request_count,
    max(latest_event_at) as latest_event_at
  from
    combined
  group by
    1,
    2,
    3
)
select
  {{ generate_surrogate_key(['zone_id', 'hour_of_day', 'day_of_week']) }} as zone_activity_key,
  zone_id,
  hour_of_day,
  day_of_week,
  trip_count,
  request_count,
  trip_count + request_count as total_orders,
  latest_event_at,
  current_timestamp as created_at,
  current_timestamp as updated_at
from
  aggregated
where
  zone_id is not null
  and latest_event_at is not null
{% if is_incremental() %}
  and latest_event_at >= (
    select
      coalesce(max(latest_event_at), '1900-01-01' :: timestamp)
    from
      {{ this }}
  )
{% endif %}

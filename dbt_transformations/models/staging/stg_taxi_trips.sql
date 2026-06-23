select
  id,
  trip_id,
  vehicle_id,
  driver_id,
  pickup_zone,
  dropoff_zone,
  pickup_datetime,
  dropoff_datetime,
  passenger_count,
  trip_distance_miles,
  fare_amount,
  tip_amount,
  created_at,
  updated_at,
  is_deleted
from
  {{ source('ingestion', 'raw_taxi_trips') }}
where
  {{ apply_standard_filters() }}

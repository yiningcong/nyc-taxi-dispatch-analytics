select
  id,
  driver_id,
  driver_name,
  home_zone,
  current_zone,
  status,
  rating,
  total_trips,
  created_at,
  updated_at,
  is_deleted
from
  {{ source('ingestion', 'raw_drivers') }}
where
  {{ apply_standard_filters() }}

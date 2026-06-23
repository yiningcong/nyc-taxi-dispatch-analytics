select
  id,
  vehicle_id,
  coalesce(
    nullif(vehicle_class, ''),
    nullif(vehicle_type, ''),
    'unknown'
  ) as vehicle_class,
  license_plate,
  year,
  current_zone,
  status,
  active_since,
  created_at,
  updated_at,
  is_deleted
from
  {{ source('ingestion', 'raw_vehicles') }}
where
  {{ apply_standard_filters() }}

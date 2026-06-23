select
  id,
  zone_id,
  zone_name,
  city,
  latitude,
  longitude,
  created_at,
  updated_at,
  is_deleted
from
  {{ source('ingestion', 'raw_dispatch_zones') }}
where
  {{ apply_standard_filters() }}

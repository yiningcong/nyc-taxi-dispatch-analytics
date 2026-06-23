select
  id,
  request_id,
  request_zone,
  request_time,
  expected_passenger_count,
  urgency_score,
  created_at,
  updated_at,
  is_deleted
from
  {{ source('ingestion', 'ride_requests') }}
where
  {{ apply_standard_filters() }}

"""Constants for the TLC data adapter.

Column names, event types, ID prefixes, default values, URL templates,
and retry configuration.  Purely declarative — no runtime logic.
"""

from src.utils.errors import RetryConfig

# ---------------------------------------------------------------------------
# Column name constants
# ---------------------------------------------------------------------------

_COL_PICKUP_DATETIME = "pickup_datetime"
_COL_DROPOFF_DATETIME = "dropoff_datetime"
_COL_PASSENGER_COUNT = "passenger_count"
_COL_TRIP_DISTANCE_MILES = "trip_distance_miles"
_COL_PICKUP_LOCATION_ID = "PULocationID"
_COL_DROPOFF_LOCATION_ID = "DOLocationID"
_COL_FARE_AMOUNT = "fare_amount"
_COL_TIP_AMOUNT = "tip_amount"
_COL_PICKUP_ZONE_NAME = "pickup_zone_name"
_COL_DROPOFF_ZONE_NAME = "dropoff_zone_name"

# ---------------------------------------------------------------------------
# Event type constants
# ---------------------------------------------------------------------------

_EVENT_TAXI_TRIP_CREATED = "taxi.trip.created"
_EVENT_VEHICLE_STATUS = "vehicle.status"
_EVENT_DRIVER_STATUS = "driver.status"
_EVENT_DISPATCH_REQUESTED = "dispatch.requested"

# ---------------------------------------------------------------------------
# ID prefix constants
# ---------------------------------------------------------------------------

_TRIP_ID_PREFIX = "tlc-trip-"
_REQUEST_ID_PREFIX = "tlc-req-"
_VEHICLE_ID_PREFIX = "veh-tlc-"
_DRIVER_ID_PREFIX = "drv-tlc-"

# ---------------------------------------------------------------------------
# Default / boundary constants
# ---------------------------------------------------------------------------

_DEFAULT_PASSENGER_COUNT = 1
_DEFAULT_TIP_AMOUNT = 0.0
_MIN_PASSENGER_COUNT = 1
_MAX_PASSENGER_COUNT = 8
_MIN_URGENCY = 0.3
_MAX_URGENCY = 0.99

# ---------------------------------------------------------------------------
# Car type constants
# ---------------------------------------------------------------------------

_TAXI_YELLOW = "yellow"
_TAXI_GREEN = "green"
_SUPPORTED_CAR_TYPES = frozenset({_TAXI_YELLOW, _TAXI_GREEN})

# ---------------------------------------------------------------------------
# Zone / template constants
# ---------------------------------------------------------------------------

_UNKNOWN_ZONE_TEMPLATE = "Unknown-{location_id}"

# ---------------------------------------------------------------------------
# Public URL constants
# ---------------------------------------------------------------------------

TRIP_DATA_URL_TEMPLATE = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/"
    "{car_type}_tripdata_{year}-{month:02d}.parquet"
)

ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

# Column rename mapping: TLC Parquet columns → internal normalized names
_YELLOW_COLUMN_RENAME = {
    "tpep_pickup_datetime": _COL_PICKUP_DATETIME,
    "tpep_dropoff_datetime": _COL_DROPOFF_DATETIME,
    "passenger_count": _COL_PASSENGER_COUNT,
    "trip_distance": _COL_TRIP_DISTANCE_MILES,
    "PULocationID": _COL_PICKUP_LOCATION_ID,
    "DOLocationID": _COL_DROPOFF_LOCATION_ID,
    "fare_amount": _COL_FARE_AMOUNT,
    "tip_amount": _COL_TIP_AMOUNT,
}

_GREEN_COLUMN_RENAME = {
    "lpep_pickup_datetime": _COL_PICKUP_DATETIME,
    "lpep_dropoff_datetime": _COL_DROPOFF_DATETIME,
    "passenger_count": _COL_PASSENGER_COUNT,
    "trip_distance": _COL_TRIP_DISTANCE_MILES,
    "PULocationID": _COL_PICKUP_LOCATION_ID,
    "DOLocationID": _COL_DROPOFF_LOCATION_ID,
    "fare_amount": _COL_FARE_AMOUNT,
    "tip_amount": _COL_TIP_AMOUNT,
}

_EST_TZ = "America/New_York"

# Required columns for the cleaned DataFrame used in event building
_REQUIRED_TLC_COLUMNS: frozenset[str] = frozenset(
    {
        _COL_PICKUP_ZONE_NAME,
        _COL_DROPOFF_ZONE_NAME,
        _COL_PICKUP_DATETIME,
        _COL_DROPOFF_DATETIME,
        _COL_PASSENGER_COUNT,
        _COL_TRIP_DISTANCE_MILES,
        _COL_FARE_AMOUNT,
        _COL_TIP_AMOUNT,
        _COL_PICKUP_LOCATION_ID,
        _COL_DROPOFF_LOCATION_ID,
    }
)

# Retry config for TLC downloads (3 retries with exponential backoff)
_TLC_DOWNLOAD_RETRY_CONFIG = RetryConfig(
    max_retries=3,
    initial_delay=2.0,
    max_delay=30.0,
    exponential_base=2.0,
    jitter=True,
)

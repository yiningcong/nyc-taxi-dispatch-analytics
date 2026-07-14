"""Adapter to convert official NYC TLC trip record Parquet data into dispatch workflow events.

Downloads Parquet files from the NYC TLC cloudfront CDN (the official distribution point
for TLC trip record data), maps integer LocationIDs to zone names, and produces
EventBundle payloads that are fully compatible with the existing Kafka consumer,
message handler, and dbt pipeline.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import urlretrieve

import pandas as pd

from src.real_data._cleaning import _clean_and_normalize
from src.real_data._constants import (
    TRIP_DATA_URL_TEMPLATE,
    ZONE_LOOKUP_URL,
    _COL_PICKUP_DATETIME,
    _COL_PICKUP_ZONE_NAME,
    _REQUEST_ID_PREFIX,
    _REQUIRED_TLC_COLUMNS,
    _SUPPORTED_CAR_TYPES,
    _TAXI_YELLOW,
    _TLC_DOWNLOAD_RETRY_CONFIG,
    _TRIP_ID_PREFIX,
)
from src.real_data._event_builder import (
    _build_trip_and_dispatch_events_from_rows,
    _build_vehicle_driver_status_events,
    _compute_zone_vehicle_allocation,
    _generate_vehicle_driver_pools,
    _validate_dataframe_columns,
)
from src.utils.errors import retry_with_backoff
from src.utils.logging import logger

# ---------------------------------------------------------------------------
# Public API surface
# ---------------------------------------------------------------------------

__all__ = [
    "EventBundle",
    "TRIP_DATA_URL_TEMPLATE",
    "ZONE_LOOKUP_URL",
    "load_tlc_month",
    "load_tlc_sample",
    "build_workflow1_events_from_tlc",
]


@dataclass(frozen=True)
class EventBundle:
    """Container for generated workflow 1 events."""

    taxi_trip_events: list[dict]
    vehicle_status_events: list[dict]
    driver_status_events: list[dict]
    dispatch_request_events: list[dict]


# ---------------------------------------------------------------------------
# Internal helpers — cache & file system
# ---------------------------------------------------------------------------


def _get_default_cache_dir() -> Path:
    """Return the default cache directory for TLC Parquet downloads.

    Resolves at call time rather than import time so the path is always
    correct regardless of how the module is loaded (e.g., installed as a
    package, run from a worktree, or imported from a test runner).
    """
    return Path(__file__).resolve().parents[2] / ".cache" / "tlc"


def _ensure_cache_dir(cache_dir: Path) -> None:
    """Create the cache directory if it does not exist."""
    cache_dir.mkdir(parents=True, exist_ok=True)


# ---------------------------------------------------------------------------
# Internal helpers — ID / zone generation
# ---------------------------------------------------------------------------


def _sanitize_zone(zone_name: str, max_length: int = 35) -> str:
    """Normalize a zone name into a safe identifier fragment.

    The result is truncated to *max_length* so that IDs built from it
    (e.g. ``veh-tlc-{zone}-0000``) stay within column width limits
    (the schema uses ``VARCHAR(50)`` for vehicle/driver IDs).
    """
    sanitized = (
        zone_name.strip()
        .lower()
        .replace(" ", "-")
        .replace("/", "-")
        .replace("'", "")
        .replace(".", "")
    )
    return sanitized[:max_length]


def _make_trip_id(
    row_index: int,
    pickup_dt: pd.Timestamp,
    pu_loc_id: int,
    do_loc_id: int,
    seed: str = "tlc",
) -> str:
    """Generate a deterministic, unique trip ID."""
    raw = f"{seed}-{row_index}-{pickup_dt.isoformat()}-{pu_loc_id}-{do_loc_id}"
    return f"{_TRIP_ID_PREFIX}{hashlib.sha1(raw.encode()).hexdigest()[:12]}"


def _make_request_id(
    row_index: int,
    pickup_dt: pd.Timestamp,
    pu_loc_id: int,
) -> str:
    """Generate a deterministic dispatch request ID."""
    raw = f"tlc-req-{row_index}-{pickup_dt.isoformat()}-{pu_loc_id}"
    return f"{_REQUEST_ID_PREFIX}{hashlib.sha1(raw.encode()).hexdigest()[:12]}"


def _ensure_timestamp_utc(ts: Any) -> pd.Timestamp:
    """Normalize a datetime-like value to a timezone-aware UTC ``pd.Timestamp``.

    Args:
        ts: A ``pd.Timestamp``, Python ``datetime``, or convertible value.

    Returns:
        Timezone-aware pandas Timestamp in UTC.
    """
    if not isinstance(ts, pd.Timestamp):
        ts = pd.Timestamp(ts)
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    else:
        ts = ts.tz_convert("UTC")
    return ts


# ---------------------------------------------------------------------------
# Internal helpers — download & data loading
# ---------------------------------------------------------------------------


def _download_zone_lookup(cache_dir: Path | None = None) -> pd.DataFrame:
    """Download (or load from cache) the TLC taxi zone lookup CSV.

    Returns a DataFrame with columns: LocationID, Borough, Zone, service_zone.
    """
    cache_dir = cache_dir or _get_default_cache_dir()
    _ensure_cache_dir(cache_dir)

    cache_path = cache_dir / "taxi_zone_lookup.csv"

    if not cache_path.exists():
        try:
            _fetch_zone_lookup(ZONE_LOOKUP_URL, cache_path)
        except (HTTPError, URLError) as exc:
            raise RuntimeError(
                f"Failed to download zone lookup from {ZONE_LOOKUP_URL}: {exc}"
            ) from exc

    zones_df = pd.read_csv(cache_path)
    required = {"LocationID", "Zone"}
    missing = required - set(zones_df.columns)
    if missing:
        raise RuntimeError(f"Zone lookup CSV is missing required columns: {missing}")
    return zones_df


@retry_with_backoff(
    config=_TLC_DOWNLOAD_RETRY_CONFIG,
    retryable_exceptions=(URLError,),
)
def _fetch_zone_lookup(url: str, dest: Path) -> None:
    """Download the zone lookup CSV to *dest* (retries on network errors only)."""
    urlretrieve(url, dest)


def _download_parquet(
    month: str,
    car_type: str = _TAXI_YELLOW,
    cache_dir: Path | None = None,
) -> pd.DataFrame:
    """Download (or load from cache) a single month's TLC Parquet file.

    Args:
        month: Month in YYYY-MM format.
        car_type: 'yellow' or 'green'.
        cache_dir: Directory for cached files.

    Returns:
        Raw DataFrame with TLC columns (before renaming).
    """
    cache_dir = cache_dir or _get_default_cache_dir()
    _ensure_cache_dir(cache_dir)

    try:
        year_str, month_str = month.strip().split("-")
        year = int(year_str)
        month_num = int(month_str)
    except ValueError:
        raise ValueError(f"month must be in YYYY-MM format, got: {month!r}")

    if car_type not in _SUPPORTED_CAR_TYPES:
        raise ValueError(
            f"car_type must be one of {sorted(_SUPPORTED_CAR_TYPES)}, "
            f"got: {car_type!r}"
        )

    url = TRIP_DATA_URL_TEMPLATE.format(car_type=car_type, year=year, month=month_num)
    cache_filename = f"{car_type}_tripdata_{year}-{month_num:02d}.parquet"
    cache_path = cache_dir / cache_filename

    if not cache_path.exists():
        logger.info(
            "Downloading TLC Parquet file",
            extra={"extra_fields": {"url": url}},
        )
        try:
            _fetch_parquet(url, cache_path)
        except HTTPError as exc:
            if getattr(exc, "code", None) == 404 or "404" in str(exc):
                raise RuntimeError(
                    f"TLC Parquet file not found at {url}. "
                    f"The data for {month} may not be available yet. "
                    f"Try an earlier month (data typically appears 1-2 months after month end)."
                ) from exc
            raise RuntimeError(
                f"Failed to download TLC Parquet from {url}: {exc}"
            ) from exc
        except URLError as exc:
            raise RuntimeError(
                f"Network error downloading TLC Parquet from {url}: {exc}"
            ) from exc
    else:
        logger.debug(
            "Using cached TLC Parquet file",
            extra={"extra_fields": {"cache_path": str(cache_path)}},
        )

    return pd.read_parquet(cache_path)


@retry_with_backoff(
    config=_TLC_DOWNLOAD_RETRY_CONFIG,
    retryable_exceptions=(URLError,),
)
def _fetch_parquet(url: str, dest: Path) -> None:
    """Download a Parquet file from *url* to *dest* (retries on network errors only)."""
    urlretrieve(url, dest)


def _build_zone_map(zones_df: pd.DataFrame) -> dict[int, str]:
    """Build a mapping from integer LocationID to zone name string."""
    return {
        int(lid): str(zone)
        for lid, zone in zip(
            zones_df["LocationID"].astype(int),
            zones_df["Zone"].astype(str),
        )
    }


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def load_tlc_month(
    month: str,
    car_type: str = _TAXI_YELLOW,
    max_rows: int | None = None,
    cache_dir: Path | None = None,
    seed: int = 7,
) -> pd.DataFrame:
    """Download and load TLC trip data for one month with zone names applied.

    Args:
        month: Month in YYYY-MM format (e.g. '2026-01').
        car_type: Taxi type — 'yellow' or 'green'.
        max_rows: Optional cap on total rows returned (for local testing).
        cache_dir: Directory for caching downloaded files.
        seed: Random seed for row sampling when *max_rows* is set.

    Returns:
        Cleaned DataFrame with normalized columns: pickup_datetime,
        dropoff_datetime, passenger_count, trip_distance_miles,
        pickup_zone_name, dropoff_zone_name, fare_amount,
        tip_amount, PULocationID, DOLocationID.

    Raises:
        ValueError: If month format is invalid or car_type is unsupported.
        RuntimeError: If download fails or data file is not available.
    """
    # Validate month format
    try:
        parts = month.strip().split("-")
        if len(parts) != 2 or len(parts[0]) != 4 or len(parts[1]) != 2:
            raise ValueError(f"month must be in YYYY-MM format, got: {month!r}")
        if not (parts[0].isdigit() and parts[1].isdigit()):
            raise ValueError(f"month parts must be numeric, got: {month!r}")
    except ValueError:
        raise ValueError(f"month must be in YYYY-MM format, got: {month!r}")

    if car_type not in _SUPPORTED_CAR_TYPES:
        raise ValueError(
            f"car_type must be one of {sorted(_SUPPORTED_CAR_TYPES)}, "
            f"got: {car_type!r}"
        )

    # Resolve cache directory once and pass through
    cache_dir = cache_dir or _get_default_cache_dir()

    # Download zone lookup and build map
    zones_df = _download_zone_lookup(cache_dir=cache_dir)
    zone_map = _build_zone_map(zones_df)

    # Download Parquet
    raw_df = _download_parquet(month=month, car_type=car_type, cache_dir=cache_dir)

    # Clean and normalize
    df = _clean_and_normalize(raw_df, car_type=car_type, zone_map=zone_map)

    # Apply row cap if requested
    if max_rows is not None and max_rows > 0 and len(df) > max_rows:
        df = df.sample(n=max_rows, random_state=seed)

    return df.sort_values([_COL_PICKUP_DATETIME, _COL_PICKUP_ZONE_NAME]).reset_index(
        drop=True
    )


def load_tlc_sample(
    sample_rows: int = 60,
    car_type: str = _TAXI_YELLOW,
    cache_dir: Path | None = None,
    seed: int = 7,
) -> pd.DataFrame:
    """Load a small sample of TLC trip data for quick testing.

    Tries the current month first, falling back to previous months until a
    file is found.  Downloads the full file but returns only *sample_rows*.

    Args:
        sample_rows: Number of rows to return.
        car_type: 'yellow' or 'green'.
        cache_dir: Cache directory override.
        seed: Random seed for reproducible sampling.
    """
    cache_dir = cache_dir or _get_default_cache_dir()
    now = datetime.now()
    attempted: list[str] = []
    last_error: Exception | None = None

    # Check cache first — skip downloads entirely if any cached file exists.
    # This avoids pointless HTTP 403 retries when the TLC CDN blocks requests.
    for offset in range(6):
        year = now.year
        month_num = now.month - offset
        while month_num < 1:
            month_num += 12
            year -= 1
        cache_file = cache_dir / f"{car_type}_tripdata_{year}-{month_num:02d}.parquet"
        if cache_file.exists():
            logger.debug(
                "Found cached Parquet; loading directly",
                extra={"extra_fields": {"cache_path": str(cache_file)}},
            )
            return load_tlc_month(
                month=f"{year}-{month_num:02d}",
                car_type=car_type,
                max_rows=sample_rows,
                cache_dir=cache_dir,
                seed=seed,
            )

    for offset in range(6):  # try last 6 months, downloading as needed
        year = now.year
        month_num = now.month - offset
        while month_num < 1:
            month_num += 12
            year -= 1
        month_str = f"{year}-{month_num:02d}"
        attempted.append(month_str)

        try:
            df = load_tlc_month(
                month=month_str,
                car_type=car_type,
                max_rows=sample_rows,
                cache_dir=cache_dir,
                seed=seed,
            )
            if not df.empty:
                return df
        except RuntimeError as exc:
            last_error = exc
            continue

    raise RuntimeError(
        f"Could not find TLC Parquet data for any of the last 6 months: "
        f"{attempted}. Last error: {last_error}"
    )


def build_workflow1_events_from_tlc(
    tlc_trip_df: pd.DataFrame,
    total_fleet_size: int = 5000,
    seed: int = 7,
) -> EventBundle:
    """Convert cleaned TLC trip DataFrame into an EventBundle.

    Each trip row becomes:
    - one taxi.trip.created event (with real pickup/dropoff, distance, fare)
    - one dispatch.requested event (at the same pickup zone and time)

    A synthetic fleet of vehicles and drivers is generated because the real
    TLC data has no fleet information.  Vehicles are allocated to zones in
    proportion to each zone's share of total trips, so high-demand zones
    (e.g. Midtown) receive more supply than low-demand zones.

    Args:
        tlc_trip_df: Cleaned DataFrame from load_tlc_month or
            load_tlc_sample. Must contain columns: pickup_zone_name,
            dropoff_zone_name, pickup_datetime, dropoff_datetime,
            passenger_count, trip_distance_miles, fare_amount,
            tip_amount, PULocationID, DOLocationID.
        total_fleet_size: Total number of synthetic vehicles (and drivers)
            to distribute across zones.  Defaults to 5000 — a reasonable
            fleet for NYC-scale operations.
        seed: Seed for deterministic ID generation and event ordering.

    Returns:
        EventBundle with four event lists ready for Kafka or direct DB ingest.
    """
    if tlc_trip_df.empty:
        return EventBundle([], [], [], [])

    total_fleet_size = max(1, total_fleet_size)

    # Validate input DataFrame
    _validate_dataframe_columns(tlc_trip_df, _REQUIRED_TLC_COLUMNS)

    # Count trips per zone to drive fleet allocation
    trip_counts: dict[str, int] = {
        str(zone): int(count)
        for zone, count in tlc_trip_df[_COL_PICKUP_ZONE_NAME].value_counts().items()
    }
    if not trip_counts:
        return EventBundle([], [], [], [])

    # Allocate fleet proportional to trip volume per zone
    zone_vehicle_counts = _compute_zone_vehicle_allocation(
        trip_counts=trip_counts,
        total_fleet_size=total_fleet_size,
    )

    # Build vehicle & driver ID pools with per-zone counts
    vehicle_ids, driver_ids, vehicle_zones = _generate_vehicle_driver_pools(
        zone_vehicle_counts=zone_vehicle_counts,
    )
    pool_size = len(vehicle_ids)

    # Generate status events (one per pool member, zoned correctly)
    vehicle_status_events, driver_status_events = _build_vehicle_driver_status_events(
        vehicle_ids=vehicle_ids,
        driver_ids=driver_ids,
        vehicle_zones=vehicle_zones,
    )

    # Generate trip & dispatch events (one pair per row)
    (
        taxi_trip_events,
        dispatch_request_events,
    ) = _build_trip_and_dispatch_events_from_rows(
        tlc_trip_df=tlc_trip_df,
        vehicle_ids=vehicle_ids,
        driver_ids=driver_ids,
        pool_size=pool_size,
        seed=seed,
    )

    return EventBundle(
        taxi_trip_events=taxi_trip_events,
        vehicle_status_events=vehicle_status_events,
        driver_status_events=driver_status_events,
        dispatch_request_events=dispatch_request_events,
    )

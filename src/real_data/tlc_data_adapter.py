"""Adapter to convert official NYC TLC trip record Parquet data into dispatch workflow events.

Downloads Parquet files from the NYC TLC cloudfront CDN (the official distribution point
for TLC trip record data), maps integer LocationIDs to zone names, and produces
EventBundle payloads that are fully compatible with the existing Kafka consumer,
message handler, and dbt pipeline.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlretrieve

import pandas as pd


@dataclass(frozen=True)
class EventBundle:
    """Container for generated workflow 1 events."""

    taxi_trip_events: list[dict]
    vehicle_status_events: list[dict]
    driver_status_events: list[dict]
    dispatch_request_events: list[dict]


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
    "tpep_pickup_datetime": "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance_miles",
    "PULocationID": "PULocationID",
    "DOLocationID": "DOLocationID",
    "fare_amount": "fare_amount",
    "tip_amount": "tip_amount",
}

_GREEN_COLUMN_RENAME = {
    "lpep_pickup_datetime": "pickup_datetime",
    "lpep_dropoff_datetime": "dropoff_datetime",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance_miles",
    "PULocationID": "PULocationID",
    "DOLocationID": "DOLocationID",
    "fare_amount": "fare_amount",
    "tip_amount": "tip_amount",
}

_EST_TZ = "America/New_York"

# Default cache directory (project_root/.cache/tlc)
_DEFAULT_CACHE_DIR = Path(__file__).resolve().parents[2] / ".cache" / "tlc"


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _sanitize_zone(zone_name: str) -> str:
    """Normalize a zone name into a safe identifier fragment."""
    return (
        zone_name.strip().lower().replace(" ", "-").replace("/", "-").replace("'", "")
    )


def _ensure_cache_dir(cache_dir: Path) -> None:
    """Create the cache directory if it does not exist."""
    cache_dir.mkdir(parents=True, exist_ok=True)


def _download_zone_lookup(cache_dir: Path | None = None) -> pd.DataFrame:
    """Download (or load from cache) the TLC taxi zone lookup CSV.

    Returns a DataFrame with columns: LocationID, Borough, Zone, service_zone.
    """
    cache_dir = cache_dir or _DEFAULT_CACHE_DIR
    _ensure_cache_dir(cache_dir)

    cache_path = cache_dir / "taxi_zone_lookup.csv"

    if not cache_path.exists():
        try:
            urlretrieve(ZONE_LOOKUP_URL, cache_path)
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


def _build_zone_map(zones_df: pd.DataFrame) -> dict[int, str]:
    """Build a mapping from integer LocationID to zone name string."""
    return {
        int(lid): str(zone)
        for lid, zone in zip(
            zones_df["LocationID"].astype(int),
            zones_df["Zone"].astype(str),
        )
    }


def _download_parquet(
    month: str,
    car_type: str = "yellow",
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
    cache_dir = cache_dir or _DEFAULT_CACHE_DIR
    _ensure_cache_dir(cache_dir)

    try:
        year_str, month_str = month.strip().split("-")
        year = int(year_str)
        month_num = int(month_str)
    except ValueError:
        raise ValueError(f"month must be in YYYY-MM format, got: {month!r}")

    if car_type not in ("yellow", "green"):
        raise ValueError(f"car_type must be 'yellow' or 'green', got: {car_type!r}")

    url = TRIP_DATA_URL_TEMPLATE.format(car_type=car_type, year=year, month=month_num)
    cache_filename = f"{car_type}_tripdata_{year}-{month_num:02d}.parquet"
    cache_path = cache_dir / cache_filename

    if not cache_path.exists():
        print(f"Downloading {url} ...")
        try:
            urlretrieve(url, cache_path)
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
        print(f"Using cached {cache_path}")

    return pd.read_parquet(cache_path)


def _clean_and_normalize(
    raw_df: pd.DataFrame,
    car_type: str,
    zone_map: dict[int, str],
) -> pd.DataFrame:
    """Clean, rename, timezone-convert, and zone-map a raw TLC DataFrame.

    Returns a DataFrame with the normalized column names expected by the
    event-building functions.
    """
    col_rename = _YELLOW_COLUMN_RENAME if car_type == "yellow" else _GREEN_COLUMN_RENAME

    # Select and rename only the columns we need
    available = [c for c in col_rename if c in raw_df.columns]
    if not available:
        raise RuntimeError(
            f"No expected TLC columns found in Parquet. Expected columns like "
            f"{list(col_rename.keys())[:4]}..., but got: {list(raw_df.columns)[:10]}"
        )

    column_mapping: dict[str, str] = {k: col_rename[k] for k in available}
    df = raw_df[available].rename(columns=column_mapping)

    # Map integer location IDs to zone names
    df["pickup_zone_name"] = df["PULocationID"].map(zone_map)
    df["dropoff_zone_name"] = df["DOLocationID"].map(zone_map)

    # Fill unmapped location IDs with labelled fallback
    missing_pu = df["pickup_zone_name"].isna()
    if missing_pu.any():
        unmapped_ids = df.loc[missing_pu, "PULocationID"].unique()
        for uid in unmapped_ids:
            df.loc[
                (df["PULocationID"] == uid) & df["pickup_zone_name"].isna(),
                "pickup_zone_name",
            ] = f"Unknown-{int(uid)}"

    missing_do = df["dropoff_zone_name"].isna()
    if missing_do.any():
        unmapped_ids = df.loc[missing_do, "DOLocationID"].unique()
        for uid in unmapped_ids:
            df.loc[
                (df["DOLocationID"] == uid) & df["dropoff_zone_name"].isna(),
                "dropoff_zone_name",
            ] = f"Unknown-{int(uid)}"

    # Drop rows that still have no zone (shouldn't happen after fallback)
    df = df.dropna(subset=["pickup_zone_name", "dropoff_zone_name"])

    # Timezone conversion: TLC data is in America/New_York local time
    for col in ("pickup_datetime", "dropoff_datetime"):
        if col in df.columns:
            dt_series = pd.to_datetime(df[col], errors="coerce")
            # Localize to EST and convert to UTC
            dt_series = dt_series.dt.tz_localize(
                _EST_TZ, ambiguous="infer"
            ).dt.tz_convert("UTC")
            df[col] = dt_series

    # Drop rows with invalid pickup times
    df = df.dropna(subset=["pickup_datetime"])

    # Data quality filters
    if "trip_distance_miles" in df.columns:
        df = df.loc[df["trip_distance_miles"] > 0]

    if "fare_amount" in df.columns:
        df = df.loc[df["fare_amount"] > 0]

    # Default tip to 0 if missing
    if "tip_amount" not in df.columns:
        df["tip_amount"] = 0.0
    df["tip_amount"] = pd.to_numeric(df["tip_amount"], errors="coerce").fillna(0.0)

    # Ensure passenger_count is valid
    if "passenger_count" not in df.columns:
        df["passenger_count"] = 1
    df["passenger_count"] = (
        pd.to_numeric(df["passenger_count"], errors="coerce")
        .fillna(1)
        .clip(lower=1, upper=8)
        .astype(int)
    )

    return df.reset_index(drop=True)


def _generate_vehicle_driver_pools(
    zones: list[str],
    vehicles_per_zone: int,
) -> tuple[list[str], list[str]]:
    """Generate deterministic vehicle and driver ID pools organised by zone.

    Returns:
        (vehicle_ids, driver_ids) — parallel lists of equal length, where each
        position corresponds to a (zone, index) pair.
    """
    vehicle_ids: list[str] = []
    driver_ids: list[str] = []

    for zone in zones:
        safe = _sanitize_zone(zone)
        for idx in range(vehicles_per_zone):
            vehicle_ids.append(f"veh-tlc-{safe}-{idx:04d}")
            driver_ids.append(f"drv-tlc-{safe}-{idx:04d}")

    return vehicle_ids, driver_ids


def _make_trip_id(
    row_index: int,
    pickup_dt: pd.Timestamp,
    pu_loc_id: int,
    do_loc_id: int,
    seed: str = "tlc",
) -> str:
    """Generate a deterministic, unique trip ID."""
    raw = f"{seed}-{row_index}-{pickup_dt.isoformat()}-{pu_loc_id}-{do_loc_id}"
    return f"tlc-trip-{hashlib.sha1(raw.encode()).hexdigest()[:12]}"


def _make_request_id(
    row_index: int,
    pickup_dt: pd.Timestamp,
    pu_loc_id: int,
) -> str:
    """Generate a deterministic dispatch request ID."""
    raw = f"tlc-req-{row_index}-{pickup_dt.isoformat()}-{pu_loc_id}"
    return f"tlc-req-{hashlib.sha1(raw.encode()).hexdigest()[:12]}"


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def load_tlc_month(
    month: str,
    car_type: str = "yellow",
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
        seed: Random seed for row sampling when max_rows is set.

    Returns:
        Cleaned DataFrame with normalized columns: pickup_datetime,
        dropoff_datetime, passenger_count, trip_distance_miles,
        pickup_zone_name, dropoff_zone_name, fare_amount, tip_amount,
        PULocationID, DOLocationID.

    Raises:
        ValueError: If month format is invalid or car_type is unsupported.
        RuntimeError: If download fails or data file is not available.
    """
    # Validate month format
    try:
        parts = month.strip().split("-")
        if len(parts) != 2 or len(parts[0]) != 4 or len(parts[1]) != 2:
            raise ValueError(f"month must be in YYYY-MM format, got: {month!r}")
        # Validate parts are parseable as integers
        if not (parts[0].isdigit() and parts[1].isdigit()):
            raise ValueError(f"month parts must be numeric, got: {month!r}")
    except ValueError:
        raise ValueError(f"month must be in YYYY-MM format, got: {month!r}")

    if car_type not in ("yellow", "green"):
        raise ValueError(f"car_type must be 'yellow' or 'green', got: {car_type!r}")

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

    return df.sort_values(["pickup_datetime", "pickup_zone_name"]).reset_index(
        drop=True
    )


def load_tlc_sample(
    sample_rows: int = 60,
    car_type: str = "yellow",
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
    from datetime import datetime as dt

    # Try current month, then walk backwards
    now = dt.now()
    attempted: list[str] = []
    last_error: Exception | None = None

    for offset in range(6):  # try last 6 months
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
    vehicles_per_zone: int = 200,
    seed: int = 7,
) -> EventBundle:
    """Convert cleaned TLC trip DataFrame into an EventBundle.

    Each trip row becomes:
    - one ``taxi.trip.created`` event (with real pickup/dropoff, distance, fare)
    - one ``dispatch.requested`` event (at the same pickup zone and time)

    Synthetic vehicle and driver status events are generated once per unique
    zone in the data.

    Args:
        tlc_trip_df: Cleaned DataFrame from ``load_tlc_month`` or
            ``load_tlc_sample``. Must contain columns: pickup_zone_name,
            dropoff_zone_name, pickup_datetime, dropoff_datetime,
            passenger_count, trip_distance_miles, fare_amount, tip_amount,
            PULocationID, DOLocationID.
        vehicles_per_zone: How many synthetic vehicles (and drivers) to
            create for each unique zone present in the data.
        seed: Seed for deterministic ID generation and event ordering.

    Returns:
        EventBundle with four event lists ready for Kafka or direct DB ingest.
    """
    if tlc_trip_df.empty:
        return EventBundle([], [], [], [])

    vehicles_per_zone = max(1, vehicles_per_zone)

    # --- Required columns check ---
    required = {
        "pickup_zone_name",
        "dropoff_zone_name",
        "pickup_datetime",
        "dropoff_datetime",
        "passenger_count",
        "trip_distance_miles",
        "fare_amount",
        "tip_amount",
        "PULocationID",
        "DOLocationID",
    }
    missing = required - set(tlc_trip_df.columns)
    if missing:
        raise ValueError(
            f"tlc_trip_df is missing required columns: {missing}. "
            f"Use load_tlc_month() or load_tlc_sample() to produce a valid DataFrame."
        )

    # --- Vehicle & driver pools ---
    unique_zones = sorted(tlc_trip_df["pickup_zone_name"].dropna().unique())
    if not unique_zones:
        return EventBundle([], [], [], [])

    vehicle_ids, driver_ids = _generate_vehicle_driver_pools(
        zones=unique_zones,
        vehicles_per_zone=vehicles_per_zone,
    )
    pool_size = len(vehicle_ids)

    # Build vehicle & driver status events (one per pool member)
    now = datetime.now(timezone.utc)
    vehicle_status_events: list[dict] = []
    driver_status_events: list[dict] = []

    for idx, (vid, did) in enumerate(zip(vehicle_ids, driver_ids)):
        zone_idx = idx // vehicles_per_zone
        zone = unique_zones[zone_idx % len(unique_zones)]

        vehicle_status_events.append(
            {
                "event_type": "vehicle.status",
                "vehicle_id": vid,
                "status": "available",
                "current_zone": zone,
                "available_at": now.isoformat(),
            }
        )
        driver_status_events.append(
            {
                "event_type": "driver.status",
                "driver_id": did,
                "status": "available",
                "current_zone": zone,
            }
        )

    # --- Trip & dispatch events ---
    taxi_trip_events: list[dict] = []
    dispatch_request_events: list[dict] = []

    for row_idx, (_, row) in enumerate(tlc_trip_df.iterrows()):
        pickup_dt = row["pickup_datetime"]
        # Convert to pandas Timestamp if it's a Python datetime
        if not isinstance(pickup_dt, pd.Timestamp):
            pickup_dt = pd.Timestamp(pickup_dt)

        # Ensure timezone
        if pickup_dt.tzinfo is None:
            pickup_dt = pickup_dt.tz_localize("UTC")
        else:
            pickup_dt = pickup_dt.tz_convert("UTC")

        dropoff_dt = row["dropoff_datetime"]
        if not isinstance(dropoff_dt, pd.Timestamp):
            dropoff_dt = pd.Timestamp(dropoff_dt)
        if dropoff_dt.tzinfo is None:
            dropoff_dt = dropoff_dt.tz_localize("UTC")
        else:
            dropoff_dt = dropoff_dt.tz_convert("UTC")

        pickup_zone = str(row["pickup_zone_name"])
        dropoff_zone = str(row["dropoff_zone_name"])
        pu_loc_id = int(row["PULocationID"])
        do_loc_id = int(row["DOLocationID"])
        passenger_count = int(row["passenger_count"])
        distance = round(float(row["trip_distance_miles"]), 2)
        fare = round(float(row["fare_amount"]), 2)
        tip = round(float(row["tip_amount"]), 2)

        trip_id = _make_trip_id(
            row_index=row_idx,
            pickup_dt=pickup_dt,
            pu_loc_id=pu_loc_id,
            do_loc_id=do_loc_id,
        )
        request_id = _make_request_id(
            row_index=row_idx,
            pickup_dt=pickup_dt,
            pu_loc_id=pu_loc_id,
        )

        vehicle_id = vehicle_ids[row_idx % pool_size]
        driver_id = driver_ids[(row_idx + seed) % pool_size]

        taxi_trip_events.append(
            {
                "event_type": "taxi.trip.created",
                "trip_id": trip_id,
                "vehicle_id": vehicle_id,
                "driver_id": driver_id,
                "pickup_zone": pickup_zone,
                "dropoff_zone": dropoff_zone,
                "pickup_datetime": pickup_dt.isoformat(),
                "dropoff_datetime": dropoff_dt.isoformat(),
                "passenger_count": passenger_count,
                "trip_distance_miles": distance,
                "fare_amount": fare,
                "tip_amount": tip,
            }
        )

        # Urgency based on passenger count — more passengers = more urgent
        urgency = round(min(0.99, max(0.3, passenger_count / 8.0)), 4)

        dispatch_request_events.append(
            {
                "event_type": "dispatch.requested",
                "request_id": request_id,
                "request_zone": pickup_zone,
                "request_time": pickup_dt.isoformat(),
                "expected_passenger_count": passenger_count,
                "urgency_score": urgency,
            }
        )

    return EventBundle(
        taxi_trip_events=taxi_trip_events,
        vehicle_status_events=vehicle_status_events,
        driver_status_events=driver_status_events,
        dispatch_request_events=dispatch_request_events,
    )

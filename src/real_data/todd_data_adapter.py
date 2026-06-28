"""Adapters to map Todd Schneider NYC taxi data into dispatch workflow events."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import random

import pandas as pd

TRIPS_URL = (
    "https://raw.githubusercontent.com/toddwschneider/nyc-taxi-data/master/"
    "analysis/2017_update/data/daily_trips_with_location_id.csv.gz"
)
ZONES_URL = (
    "https://raw.githubusercontent.com/toddwschneider/nyc-taxi-data/master/"
    "analysis/2017_update/data/taxi_zones_simple.csv"
)


@dataclass(frozen=True)
class EventBundle:
    """Container for generated workflow 1 events."""

    taxi_trip_events: list[dict]
    vehicle_status_events: list[dict]
    driver_status_events: list[dict]
    dispatch_request_events: list[dict]


def _safe_zone(value: str) -> str:
    zone = str(value).strip()
    return zone if zone else "unknown"


def load_todd_sample(sample_rows: int = 60, seed: int = 7) -> pd.DataFrame:
    """Load and normalize a small real-data sample from Todd Schneider repo."""
    trip_counts_df = pd.read_csv(TRIPS_URL, compression="gzip")
    zones_df = pd.read_csv(ZONES_URL)

    normalized_zone_df = zones_df.rename(columns={"locationid": "pickup_location_id"})[
        ["pickup_location_id", "zone"]
    ]

    merged = trip_counts_df.merge(
        normalized_zone_df, on="pickup_location_id", how="left"
    )
    merged = merged.loc[merged["car_type"].str.lower() == "yellow", :].copy()
    merged["date"] = pd.to_datetime(merged["date"], errors="coerce")
    merged = merged.dropna(subset=["date", "pickup_location_id", "zone", "trips"])
    merged["zone"] = merged["zone"].astype(str).map(_safe_zone)
    merged["trips"] = (
        pd.to_numeric(merged["trips"], errors="coerce").fillna(0).astype(int)
    )
    merged = merged.loc[merged["trips"] > 0, :]

    sample_rows = max(1, sample_rows)
    if len(merged) <= sample_rows:
        return merged.sort_values(["date", "pickup_location_id"]).reset_index(drop=True)

    return (
        merged.sample(n=sample_rows, random_state=seed)
        .sort_values(["date", "pickup_location_id"])
        .reset_index(drop=True)
    )


def build_workflow1_events(
    todd_sample_df: pd.DataFrame,
    max_trips_per_row: int = 3,
    max_driver_vehicle_pool: int = 40,
    seed: int = 7,
) -> EventBundle:
    """Convert sampled Todd rows into workflow 1 event payloads."""
    rng = random.Random(seed)

    if todd_sample_df.empty:
        return EventBundle([], [], [], [])

    max_trips_per_row = max(1, max_trips_per_row)
    driver_vehicle_pool = max(5, max_driver_vehicle_pool)

    zones = sorted({_safe_zone(v) for v in todd_sample_df["zone"].tolist()})
    if not zones:
        zones = ["unknown"]

    vehicle_ids = [f"veh-real-{idx:03d}" for idx in range(1, driver_vehicle_pool + 1)]
    driver_ids = [f"drv-real-{idx:03d}" for idx in range(1, driver_vehicle_pool + 1)]

    vehicle_status_events = []
    driver_status_events = []

    now = datetime.now(timezone.utc)
    for idx, vehicle_id in enumerate(vehicle_ids):
        zone = zones[idx % len(zones)]
        vehicle_status_events.append(
            {
                "event_type": "vehicle.status",
                "vehicle_id": vehicle_id,
                "status": "available",
                "current_zone": zone,
                "available_at": now.isoformat(),
            }
        )

    for idx, driver_id in enumerate(driver_ids):
        zone = zones[idx % len(zones)]
        driver_status_events.append(
            {
                "event_type": "driver.status",
                "driver_id": driver_id,
                "status": "available",
                "current_zone": zone,
            }
        )

    taxi_trip_events: list[dict] = []
    dispatch_request_events: list[dict] = []

    for _, row in todd_sample_df.iterrows():
        date_value = (
            pd.Timestamp(row["date"]).to_pydatetime().replace(tzinfo=timezone.utc)
        )
        pickup_zone = _safe_zone(row["zone"])
        row_trip_count = int(row["trips"])
        emit_count = min(row_trip_count, max_trips_per_row)

        for local_idx in range(emit_count):
            hour = rng.randint(0, 23)
            minute = rng.randint(0, 59)
            pickup_dt = date_value + timedelta(hours=hour, minutes=minute)
            duration_min = rng.randint(8, 35)
            dropoff_dt = pickup_dt + timedelta(minutes=duration_min)

            dropoff_zone = pickup_zone
            if len(zones) > 1:
                dropoff_zone = zones[
                    (zones.index(pickup_zone) + rng.randint(1, len(zones) - 1))
                    % len(zones)
                ]

            distance = round(max(0.5, duration_min / 6 + rng.uniform(0.2, 1.8)), 2)
            fare = round(max(5.0, distance * 3.1 + rng.uniform(1.0, 4.0)), 2)
            tip = round(fare * rng.uniform(0.05, 0.25), 2)

            trip_hash = hashlib.sha1(
                f"{row['pickup_location_id']}-{row['date']}-{local_idx}".encode("utf-8")
            ).hexdigest()[:12]
            trip_id = f"real-trip-{trip_hash}"
            request_id = f"real-req-{trip_hash}"

            vehicle_id = vehicle_ids[
                (len(taxi_trip_events) + local_idx) % len(vehicle_ids)
            ]
            driver_id = driver_ids[
                (len(taxi_trip_events) + local_idx) % len(driver_ids)
            ]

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
                    "passenger_count": rng.randint(1, 4),
                    "trip_distance_miles": distance,
                    "fare_amount": fare,
                    "tip_amount": tip,
                }
            )

            dispatch_request_events.append(
                {
                    "event_type": "dispatch.requested",
                    "request_id": request_id,
                    "request_zone": pickup_zone,
                    "request_time": pickup_dt.isoformat(),
                    "expected_passenger_count": rng.randint(1, 4),
                    "urgency_score": round(rng.uniform(0.5, 0.99), 4),
                }
            )

    return EventBundle(
        taxi_trip_events=taxi_trip_events,
        vehicle_status_events=vehicle_status_events,
        driver_status_events=driver_status_events,
        dispatch_request_events=dispatch_request_events,
    )

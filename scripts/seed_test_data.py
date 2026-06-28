"""Seed synthetic dispatch data into ingestion tables for local development."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone, timedelta
import random
from uuid import uuid4

import pandas as pd

from src.db_interface.interface import DBInterface
from src.utils.logging import logger

DISPATCH_ZONES = [
    "Lower Manhattan",
    "Midtown",
    "Upper East Side",
    "Harlem",
    "Long Island City",
    "Astoria",
    "Williamsburg",
    "Downtown Brooklyn",
]


def _build_vehicles(seed_id: str, num_vehicles: int, now_utc: datetime) -> pd.DataFrame:
    """Generate synthetic vehicle profiles for testing."""
    rows: list[dict[str, object]] = []
    for i in range(num_vehicles):
        rows.append(
            {
                "vehicle_id": f"veh-{seed_id}-{i:04d}",
                "status": random.choice(["available", "on_trip", "offline"]),
                "current_zone": random.choice(DISPATCH_ZONES),
                "active_since": now_utc - timedelta(hours=random.randint(1, 72)),
            }
        )
    return pd.DataFrame(rows)


def _build_drivers(seed_id: str, num_drivers: int) -> pd.DataFrame:
    """Generate synthetic driver profiles for testing."""
    rows: list[dict[str, object]] = []
    for i in range(num_drivers):
        rows.append(
            {
                "driver_id": f"drv-{seed_id}-{i:04d}",
                "status": random.choice(["active", "inactive", "on_break"]),
                "current_zone": random.choice(DISPATCH_ZONES),
            }
        )
    return pd.DataFrame(rows)


def _build_trips(
    seed_id: str,
    vehicles_df: pd.DataFrame,
    drivers_df: pd.DataFrame,
    trips_per_vehicle: int,
    now_utc: datetime,
) -> pd.DataFrame:
    """Generate synthetic taxi trip records for testing."""
    rows: list[dict[str, object]] = []
    trip_idx = 0
    driver_ids = drivers_df["driver_id"].tolist()
    for vehicle_id in vehicles_df["vehicle_id"].tolist():
        for _ in range(trips_per_vehicle):
            pickup_time = now_utc - timedelta(minutes=random.randint(10, 60 * 24))
            duration_min = random.randint(5, 55)
            dropoff_time = pickup_time + timedelta(minutes=duration_min)
            distance = round(random.uniform(0.7, 18.0), 2)
            fare = round(max(5.0, distance * random.uniform(2.1, 3.8)), 2)
            tip = round(max(0.0, fare * random.uniform(0.0, 0.25)), 2)

            rows.append(
                {
                    "trip_id": f"trip-{seed_id}-{trip_idx:06d}",
                    "vehicle_id": vehicle_id,
                    "driver_id": random.choice(driver_ids),
                    "pickup_zone": random.choice(DISPATCH_ZONES),
                    "dropoff_zone": random.choice(DISPATCH_ZONES),
                    "pickup_datetime": pickup_time,
                    "dropoff_datetime": dropoff_time,
                    "passenger_count": random.randint(1, 4),
                    "trip_distance_miles": distance,
                    "fare_amount": fare,
                    "tip_amount": tip,
                }
            )
            trip_idx += 1
    return pd.DataFrame(rows)


def _build_ride_requests(seed_id: str, count: int, now_utc: datetime) -> pd.DataFrame:
    """Generate synthetic ride request records for testing."""
    rows: list[dict[str, object]] = []
    for i in range(count):
        rows.append(
            {
                "request_id": f"req-{seed_id}-{i:06d}",
                "request_zone": random.choice(DISPATCH_ZONES),
                "request_time": now_utc - timedelta(minutes=random.randint(1, 180)),
                "expected_passenger_count": random.randint(1, 4),
                "urgency_score": round(random.uniform(0.1, 1.0), 4),
            }
        )
    return pd.DataFrame(rows)


def seed_dispatch_test_data(
    num_vehicles: int = 10, trips_per_vehicle: int = 30
) -> dict[str, int]:
    """Seed ingestion entities used by workflow 1 and workflow 2.

    Args:
        num_vehicles: Number of synthetic vehicles/drivers to create.
        trips_per_vehicle: Number of synthetic trips per vehicle.
    """
    db = DBInterface.from_settings()
    if not db.health_check():
        raise RuntimeError("Cannot connect to database")

    UTC = timezone.utc
    now_utc = datetime.now(UTC)
    seed_id = datetime.now(UTC).strftime("%Y%m%d%H%M%S") + f"-{uuid4().hex[:6]}"
    ride_request_count = max(1, num_vehicles * 2)

    logger.info(
        "Generating synthetic dispatch data",
        extra={
            "extra_fields": {
                "num_vehicles": num_vehicles,
                "trips_per_vehicle": trips_per_vehicle,
                "ride_request_count": ride_request_count,
            }
        },
    )

    try:
        vehicles_df = _build_vehicles(seed_id, num_vehicles, now_utc)
        drivers_df = _build_drivers(seed_id, num_vehicles)
        trips_df = _build_trips(
            seed_id, vehicles_df, drivers_df, trips_per_vehicle, now_utc
        )
        ride_requests_df = _build_ride_requests(seed_id, ride_request_count, now_utc)

        write_counts = {
            "VehicleProfile": db.bulk_write("VehicleProfile", vehicles_df),
            "DriverProfile": db.bulk_write("DriverProfile", drivers_df),
            "TaxiTrip": db.bulk_write("TaxiTrip", trips_df),
            "RideRequest": db.bulk_write("RideRequest", ride_requests_df),
        }

        logger.info(
            "Synthetic dispatch data seeded successfully",
            extra={"extra_fields": write_counts},
        )
        return write_counts
    finally:
        db.close()


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments for seeding test data."""
    parser = argparse.ArgumentParser(
        description="Seed synthetic NYC taxi dispatch test data"
    )
    # Keep positional args compatible with existing Makefile usage.
    parser.add_argument("num_vehicles", nargs="?", type=int, default=10)
    parser.add_argument("trips_per_vehicle", nargs="?", type=int, default=30)
    return parser.parse_args()


def main() -> None:
    """Main entry point for seeding synthetic dispatch test data."""
    args = parse_args()
    counts = seed_dispatch_test_data(args.num_vehicles, args.trips_per_vehicle)
    print("Seed complete:")
    for entity, count in counts.items():
        print(f"- {entity}: {count}")


if __name__ == "__main__":
    main()

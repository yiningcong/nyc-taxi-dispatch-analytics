"""Run workflow 1 and workflow 2 using real NYC TLC taxi trip data.

Downloads Parquet files from the official NYC TLC cloudfront CDN and
converts real trip records into Kafka-compatible event payloads, then
runs the full batch analytics pipeline.

Usage:
  python scripts/run_real_data_workflows.py --month 2026-01
  python scripts/run_real_data_workflows.py --month 2026-01 --car-type yellow --max-day-zone-rows 5000
  python scripts/run_real_data_workflows.py --sample-rows 100
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
from pathlib import Path
import sys

from sqlalchemy import text

from src.batch_analytics.demand_heatmap import run_demand_heatmap_pipeline
from src.batch_analytics.driver_earnings_optimization import (
    run_driver_earnings_optimization_pipeline,
)
from src.batch_analytics.supply_demand_imbalance import (
    run_supply_demand_imbalance_pipeline,
)
from src.db_interface.interface import DBInterface
from src.kafka_consumer.message_handler import route_and_handle
from src.real_data.tlc_data_adapter import (
    build_workflow1_events_from_tlc,
    load_tlc_month,
    load_tlc_sample,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


@dataclass(frozen=True)
class RunSummary:
    """Summary metrics for execution output."""

    workflow1_vehicle_events: int
    workflow1_driver_events: int
    workflow1_trip_events: int
    workflow1_dispatch_events: int
    ingestion_taxi_trip_rows: int
    ingestion_vehicle_rows: int
    ingestion_driver_rows: int
    ingestion_ride_request_rows: int
    workflow2_zone_hotspot_rows: int
    workflow2_forecast_rows: int
    workflow2_driver_assignment_rows: int


def _parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Execute workflow 1 + workflow 2 with NYC TLC taxi trip data"
    )
    parser.add_argument(
        "--month",
        type=str,
        default=None,
        help="Month to import in YYYY-MM format (e.g., 2026-01). "
        "Downloads that month's Parquet from the TLC cloudfront CDN.",
    )
    parser.add_argument(
        "--car-type",
        type=str,
        default="yellow",
        choices=["yellow", "green"],
        help="Taxi type: yellow (default) or green.",
    )
    parser.add_argument(
        "--max-day-zone-rows",
        type=int,
        default=None,
        help="Maximum total trip rows to load (for local testing).",
    )
    parser.add_argument("--sample-rows", type=int, default=60)
    parser.add_argument("--driver-vehicle-pool", type=int, default=40)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument(
        "--skip-reset",
        action="store_true",
        help="Do not truncate ingestion/dispatch tables before loading sample",
    )
    return parser.parse_args()


def _reset_tables(db: DBInterface) -> None:
    """Truncate ingestion and dispatch tables."""
    table_names = [
        "ingestion.raw_taxi_trips",
        "ingestion.raw_vehicles",
        "ingestion.raw_drivers",
        "ingestion.ride_requests",
        "dispatch.trip_summaries",
        "dispatch.dispatch_recommendations",
        "dispatch.zone_hotspots",
        "dispatch.dispatch_demand_forecasts",
        "dispatch.driver_shift_assignments",
    ]

    session = db.SessionLocal()
    try:
        for table in table_names:
            session.execute(text(f"TRUNCATE TABLE {table} RESTART IDENTITY CASCADE"))
        session.commit()
    finally:
        session.close()


def _ensure_schema(db: DBInterface) -> None:
    """Ensure that the required tables exist in the database, creating them if necessary."""
    required_tables = [
        "ingestion.raw_taxi_trips",
        "ingestion.raw_vehicles",
        "ingestion.raw_drivers",
        "ingestion.ride_requests",
        "dispatch.zone_hotspots",
        "dispatch.dispatch_demand_forecasts",
        "dispatch.driver_shift_assignments",
    ]

    session = db.SessionLocal()
    try:
        missing = []
        for table_name in required_tables:
            exists = session.execute(
                text("SELECT to_regclass(:table_name)"), {"table_name": table_name}
            ).scalar_one_or_none()
            if exists is None:
                missing.append(table_name)

        if missing:
            migration_path = (
                PROJECT_ROOT / "migrations" / "20260623103000_dispatch_demo_schema.sql"
            )
            if not migration_path.exists():
                raise FileNotFoundError(f"Migration file not found: {migration_path}")

            schema_sql = migration_path.read_text()
            session.execute(text(schema_sql))
            session.commit()

        raw_trip_columns = {
            row[0]
            for row in session.execute(
                text(
                    """
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema = 'ingestion' AND table_name = 'raw_taxi_trips'
                    """
                )
            ).fetchall()
        }

        alter_statements = []
        if "pickup_datetime" not in raw_trip_columns:
            alter_statements.append(
                "ALTER TABLE ingestion.raw_taxi_trips ADD COLUMN pickup_datetime TIMESTAMP WITH TIME ZONE"
            )
        if "dropoff_datetime" not in raw_trip_columns:
            alter_statements.append(
                "ALTER TABLE ingestion.raw_taxi_trips ADD COLUMN dropoff_datetime TIMESTAMP WITH TIME ZONE"
            )
        if "passenger_count" not in raw_trip_columns:
            alter_statements.append(
                "ALTER TABLE ingestion.raw_taxi_trips ADD COLUMN passenger_count INT"
            )

        for statement in alter_statements:
            session.execute(text(statement))

        if alter_statements:
            session.commit()
    finally:
        session.close()


def _run_workflow1(db: DBInterface, event_bundle) -> None:
    """Run workflow 1 by processing vehicle, driver, taxi trip, and dispatch request events."""
    for payload in event_bundle.vehicle_status_events:
        if not route_and_handle(payload["event_type"], payload, db):
            raise RuntimeError(f"Workflow 1 failed for event: {payload['event_type']}")

    for payload in event_bundle.driver_status_events:
        if not route_and_handle(payload["event_type"], payload, db):
            raise RuntimeError(f"Workflow 1 failed for event: {payload['event_type']}")

    for payload in event_bundle.taxi_trip_events:
        if not route_and_handle(payload["event_type"], payload, db):
            raise RuntimeError(f"Workflow 1 failed for event: {payload['event_type']}")

    for payload in event_bundle.dispatch_request_events:
        if not route_and_handle(payload["event_type"], payload, db):
            raise RuntimeError(f"Workflow 1 failed for event: {payload['event_type']}")


def _run_workflow2(db: DBInterface) -> None:
    """Run workflow 2 by executing batch analytics pipelines."""
    # Workflow 2 batch analytics chain (three core objectives)
    run_demand_heatmap_pipeline(db_interface=db, write_output=True)
    run_supply_demand_imbalance_pipeline(db_interface=db, write_output=True)
    run_driver_earnings_optimization_pipeline(db_interface=db, write_output=True)


def _collect_summary(db: DBInterface, event_bundle) -> RunSummary:
    """Collect summary metrics after executing workflows."""
    taxi_trip_rows = len(db.bulk_read("TaxiTrip"))
    vehicle_rows = len(db.bulk_read("VehicleProfile"))
    driver_rows = len(db.bulk_read("DriverProfile"))
    ride_request_rows = len(db.bulk_read("RideRequest"))

    zone_hotspot_rows = len(db.bulk_read("ZoneHotspot"))
    forecast_rows = len(db.bulk_read("DispatchDemandForecast"))
    driver_assignment_rows = len(db.bulk_read("DriverShiftAssignment"))

    return RunSummary(
        workflow1_vehicle_events=len(event_bundle.vehicle_status_events),
        workflow1_driver_events=len(event_bundle.driver_status_events),
        workflow1_trip_events=len(event_bundle.taxi_trip_events),
        workflow1_dispatch_events=len(event_bundle.dispatch_request_events),
        ingestion_taxi_trip_rows=taxi_trip_rows,
        ingestion_vehicle_rows=vehicle_rows,
        ingestion_driver_rows=driver_rows,
        ingestion_ride_request_rows=ride_request_rows,
        workflow2_zone_hotspot_rows=zone_hotspot_rows,
        workflow2_forecast_rows=forecast_rows,
        workflow2_driver_assignment_rows=driver_assignment_rows,
    )


def main() -> None:
    """Main entry point for running real data workflows."""
    args = _parse_args()

    if args.month:
        tlc_df = load_tlc_month(
            month=args.month,
            car_type=args.car_type,
            max_rows=args.max_day_zone_rows,
            seed=args.seed,
        )
    else:
        tlc_df = load_tlc_sample(
            sample_rows=args.sample_rows,
            car_type=args.car_type,
            seed=args.seed,
        )
    event_bundle = build_workflow1_events_from_tlc(
        tlc_trip_df=tlc_df,
        vehicles_per_zone=args.driver_vehicle_pool,
        seed=args.seed,
    )

    if not event_bundle.taxi_trip_events:
        raise RuntimeError("No trip events were generated from real-data sample")

    db = DBInterface.from_settings()
    try:
        _ensure_schema(db)
        if not args.skip_reset:
            _reset_tables(db)

        _run_workflow1(db, event_bundle)
        _run_workflow2(db)

        summary = _collect_summary(db, event_bundle)
        print(asdict(summary))
    finally:
        db.close()


if __name__ == "__main__":
    main()

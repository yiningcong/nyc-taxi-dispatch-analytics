"""Run workflow 1 and workflow 2 using real NYC TLC taxi trip data.

Downloads Parquet files from the official NYC TLC cloudfront CDN and
converts real trip records into Kafka-compatible event payloads, then
runs the full batch analytics pipeline.

Usage::

    python scripts/run_real_data_workflows.py --month 2026-01
    python scripts/run_real_data_workflows.py --month 2026-01 --car-type yellow --max-day-zone-rows 5000
    python scripts/run_real_data_workflows.py --sample-rows 10
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from time import perf_counter

from src.batch_analytics.demand_heatmap import run_demand_heatmap_pipeline
from src.batch_analytics.driver_earnings_optimization import (
    run_driver_earnings_optimization_pipeline,
)
from src.batch_analytics.supply_demand_imbalance import (
    run_supply_demand_imbalance_pipeline,
)
from src.db_interface.interface import DBInterface
from src.kafka_consumer.message_handler import route_and_handle
from src.real_data._schema_manager import SchemaManager
from src.real_data.tlc_data_adapter import (
    EventBundle,
    build_workflow1_events_from_tlc,
    load_tlc_month,
    load_tlc_sample,
)
from src.utils.logging import logger


# Ensure ``src`` is importable when the script is run directly (``python
# scripts/...``), without requiring the project to be installed as a package.
_PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))


# Module-level schema manager singleton
_schema_manager = SchemaManager(_PROJECT_ROOT)


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------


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


# ---------------------------------------------------------------------------
# Argument parsing
# ---------------------------------------------------------------------------


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse command-line arguments.

    Args:
        argv: Optional argument list (for testing). If None, uses
            sys.argv.

    Returns:
        Parsed arguments namespace.
    """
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
    parser.add_argument("--total-fleet-size", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument(
        "--skip-reset",
        action="store_true",
        help="Do not truncate ingestion/dispatch tables before loading sample",
    )
    return parser.parse_args(argv)


# ---------------------------------------------------------------------------
# Schema helpers (thin wrappers — delegate to SchemaManager)
# ---------------------------------------------------------------------------


def _ensure_schema(db: DBInterface) -> None:
    """Ensure required tables exist (delegates to 'SchemaManager')."""
    _schema_manager.ensure_schema(db)


def _reset_tables(db: DBInterface) -> None:
    """Truncate all ingestion and dispatch tables (delegates to 'SchemaManager')."""
    _schema_manager.reset_tables(db)


# ---------------------------------------------------------------------------
# Workflow runners
# ---------------------------------------------------------------------------


def _run_workflow1(db: DBInterface, event_bundle: EventBundle) -> None:
    """Run workflow 1 by processing all event types from an 'EventBundle'.

    Raises:
        RuntimeError: If any event fails to route and handle.
    """
    t0 = perf_counter()

    event_streams: list[tuple[list[dict], str]] = [
        (event_bundle.vehicle_status_events, "vehicle.status"),
        (event_bundle.driver_status_events, "driver.status"),
        (event_bundle.taxi_trip_events, "taxi.trip.created"),
        (event_bundle.dispatch_request_events, "dispatch.requested"),
    ]

    for events, label in event_streams:
        t_label = perf_counter()
        for payload in events:
            if not route_and_handle(payload["event_type"], payload, db):
                raise RuntimeError(f"Workflow 1 failed for event type: {label}")
        elapsed_ms = (perf_counter() - t_label) * 1000
        logger.info(
            "Workflow 1 event stream processed",
            extra={
                "extra_fields": {
                    "event_type": label,
                    "event_count": len(events),
                    "duration_ms": round(elapsed_ms, 2),
                }
            },
        )

    total_ms = (perf_counter() - t0) * 1000
    logger.info(
        "Workflow 1 completed",
        extra={"extra_fields": {"total_duration_ms": round(total_ms, 2)}},
    )


def _run_workflow2(db: DBInterface) -> None:
    """Run workflow 2 by executing batch analytics pipelines."""
    t0 = perf_counter()

    run_demand_heatmap_pipeline(db_interface=db, write_output=True)
    t1 = perf_counter()
    logger.info(
        "Demand heatmap pipeline completed",
        extra={"extra_fields": {"duration_ms": round((t1 - t0) * 1000, 2)}},
    )

    run_supply_demand_imbalance_pipeline(db_interface=db, write_output=True)
    t2 = perf_counter()
    logger.info(
        "Supply-demand imbalance pipeline completed",
        extra={"extra_fields": {"duration_ms": round((t2 - t1) * 1000, 2)}},
    )

    run_driver_earnings_optimization_pipeline(db_interface=db, write_output=True)
    t3 = perf_counter()
    logger.info(
        "Driver earnings optimization pipeline completed",
        extra={"extra_fields": {"duration_ms": round((t3 - t2) * 1000, 2)}},
    )

    total_ms = (perf_counter() - t0) * 1000
    logger.info(
        "Workflow 2 completed",
        extra={"extra_fields": {"total_duration_ms": round(total_ms, 2)}},
    )


# ---------------------------------------------------------------------------
# Summary collection
# ---------------------------------------------------------------------------


def _collect_summary(db: DBInterface, event_bundle: EventBundle) -> RunSummary:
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


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> None:
    """Main entry point for running real data workflows.

    Args:
        argv: Optional argument list (for testing). If 'None', uses
            'sys.argv'.
    """
    args = _parse_args(argv)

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
        total_fleet_size=args.total_fleet_size,
        seed=args.seed,
    )

    if not event_bundle.taxi_trip_events:
        raise RuntimeError("No trip events were generated from real-data sample")

    with DBInterface.from_settings() as db:
        _ensure_schema(db)
        if not args.skip_reset:
            _reset_tables(db)

        _run_workflow1(db, event_bundle)
        _run_workflow2(db)

        summary = _collect_summary(db, event_bundle)
        logger.info(
            "Workflow execution completed",
            extra={"extra_fields": asdict(summary)},
        )


if __name__ == "__main__":
    main()

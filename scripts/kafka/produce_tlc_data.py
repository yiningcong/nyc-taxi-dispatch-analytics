"""Publish NYC TLC trip record data to Kafka topics for dispatch analytics.

Downloads TLC Parquet data for a specified month via the TLC adapter, builds
EventBundle payloads, and publishes them to the 4 Kafka topics expected by the
dispatch analytics consumer (taxi.trip, vehicle.status, driver.status,
dispatch.requested).

Usage:
    poetry run python scripts/kafka/produce_tlc_data.py --month 2026-01
    poetry run python scripts/kafka/produce_tlc_data.py --month 2026-01 --max-rows 5000
    poetry run python scripts/kafka/produce_tlc_data.py --month 2026-01 --car-type green
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Optional

from confluent_kafka import Producer

from src.real_data.tlc_data_adapter import (
    build_workflow1_events_from_tlc,
    load_tlc_month,
)

# Resolve project root for sys.path
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

EVENT_TOPIC_MAP: dict[str, str] = {
    "taxi.trip.created": "taxi.trip",
    "vehicle.status": "vehicle.status",
    "driver.status": "driver.status",
    "dispatch.requested": "dispatch.requested",
}

DEFAULT_BOOTSTRAP_SERVERS = "127.0.0.1:9092"
DEFAULT_BATCH_SIZE = 5000
DEFAULT_VEHICLES_PER_ZONE = 200


# ---------------------------------------------------------------------------
# Argument parsing
# ---------------------------------------------------------------------------


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Publish TLC taxi trip data to Kafka topics for dispatch analytics."
    )
    parser.add_argument(
        "--month",
        type=str,
        required=True,
        help="Month in YYYY-MM format (e.g., 2026-01)",
    )
    parser.add_argument(
        "--car-type",
        type=str,
        default="yellow",
        choices=["yellow", "green"],
        help="Taxi type: yellow (default) or green",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=None,
        help="Cap number of trip rows for local testing (default: all rows)",
    )
    parser.add_argument(
        "--vehicles-per-zone",
        type=int,
        default=DEFAULT_VEHICLES_PER_ZONE,
        help=f"Number of synthetic vehicles/drivers per zone (default: {DEFAULT_VEHICLES_PER_ZONE})",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=7,
        help="Random seed for deterministic ID generation (default: 7)",
    )
    parser.add_argument(
        "--bootstrap-servers",
        type=str,
        default=DEFAULT_BOOTSTRAP_SERVERS,
        help=f"Kafka bootstrap servers (default: {DEFAULT_BOOTSTRAP_SERVERS})",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help=f"Flush Kafka producer every N trip events (default: {DEFAULT_BATCH_SIZE})",
    )
    parser.add_argument(
        "--cache-dir",
        type=str,
        default=None,
        help="Override cache directory for Parquet downloads",
    )
    return parser.parse_args(argv)


# ---------------------------------------------------------------------------
# Kafka publishing
# ---------------------------------------------------------------------------


def _delivery_callback(err: object, _: object) -> None:
    """Kafka delivery callback — logs errors to stderr."""
    if err is not None:
        print(f"  Kafka delivery error: {err}", file=sys.stderr)


def _publish_events(
    producer: Producer,
    events: list[dict],
    topic: str,
    batch_size: int,
    label: str,
) -> int:
    """Publish a list of event dicts to a Kafka topic with batching.

    Returns the number of events published.
    """
    total = len(events)
    if total == 0:
        return 0

    for i, payload in enumerate(events):
        value = json.dumps(payload).encode("utf-8")
        producer.produce(topic=topic, value=value, callback=_delivery_callback)

        # Flush in batches to control memory and provide progress feedback
        if (i + 1) % batch_size == 0:
            producer.flush()
            pct = (i + 1) / total * 100
            print(f"  {label}: {i + 1}/{total} ({pct:.0f}%) ...")

    # Final flush for remaining
    producer.flush()
    print(f"  {label}: {total}/{total} (100%) — done")
    return total


def publish_to_kafka(
    month: str,
    car_type: str = "yellow",
    max_rows: int | None = None,
    vehicles_per_zone: int = DEFAULT_VEHICLES_PER_ZONE,
    seed: int = 7,
    bootstrap_servers: str = DEFAULT_BOOTSTRAP_SERVERS,
    batch_size: int = DEFAULT_BATCH_SIZE,
    cache_dir: str | None = None,
) -> dict[str, int]:
    """Download TLC data and publish all events to Kafka topics.

    Returns a dict counting events published per topic.
    """
    cache_path = Path(cache_dir) if cache_dir else None

    # --- Load data ---
    print(f"\nLoading TLC {car_type} taxi data for {month} ...")
    start_time = time.time()

    tlc_df = load_tlc_month(
        month=month,
        car_type=car_type,
        max_rows=max_rows,
        vehicles_per_zone=vehicles_per_zone,
        cache_dir=cache_path,
        seed=seed,
    )
    load_elapsed = time.time() - start_time
    print(f"Loaded {len(tlc_df):,} trip records in {load_elapsed:.1f}s")

    # --- Build events ---
    print("Building workflow events ...")
    build_start = time.time()

    event_bundle = build_workflow1_events_from_tlc(
        tlc_trip_df=tlc_df,
        vehicles_per_zone=vehicles_per_zone,
        seed=seed,
    )
    build_elapsed = time.time() - build_start
    print(
        f"Built {len(event_bundle.vehicle_status_events)} vehicle, "
        f"{len(event_bundle.driver_status_events)} driver, "
        f"{len(event_bundle.taxi_trip_events):,} trip, "
        f"{len(event_bundle.dispatch_request_events):,} dispatch events "
        f"in {build_elapsed:.1f}s"
    )

    # --- Create Kafka producer ---
    producer_config = {
        "bootstrap.servers": bootstrap_servers,
        "client.id": f"tlc-producer-{month}",
    }
    producer = Producer(producer_config)

    counts: dict[str, int] = {}

    try:
        # Publish vehicle status events first (vehicles must exist before trips)
        print(f"\nPublishing to Kafka at {bootstrap_servers} ...")
        pub_start = time.time()

        counts["vehicle.status"] = _publish_events(
            producer,
            event_bundle.vehicle_status_events,
            topic=EVENT_TOPIC_MAP["vehicle.status"],
            batch_size=batch_size,
            label="Vehicle status",
        )

        # Publish driver status events
        counts["driver.status"] = _publish_events(
            producer,
            event_bundle.driver_status_events,
            topic=EVENT_TOPIC_MAP["driver.status"],
            batch_size=batch_size,
            label="Driver status",
        )

        # Publish trip and dispatch events (interleaved in batches for realism)
        trip_events = event_bundle.taxi_trip_events
        dispatch_events = event_bundle.dispatch_request_events
        total_trips = len(trip_events)
        trip_count = 0
        disp_count = 0

        for i, (trip, dispatch) in enumerate(zip(trip_events, dispatch_events)):
            value_trip = json.dumps(trip).encode("utf-8")
            value_disp = json.dumps(dispatch).encode("utf-8")
            producer.produce(
                topic=EVENT_TOPIC_MAP["taxi.trip.created"],
                value=value_trip,
                callback=_delivery_callback,
            )
            producer.produce(
                topic=EVENT_TOPIC_MAP["dispatch.requested"],
                value=value_disp,
                callback=_delivery_callback,
            )
            trip_count += 1
            disp_count += 1

            if (i + 1) % batch_size == 0:
                producer.flush()
                pct = (i + 1) / total_trips * 100
                print(f"  Trips + dispatch: {i + 1}/{total_trips} ({pct:.0f}%) ...")

        producer.flush()
        print(f"  Trips + dispatch: {total_trips}/{total_trips} (100%) — done")

        counts["taxi.trip"] = trip_count
        counts["dispatch.requested"] = disp_count

        pub_elapsed = time.time() - pub_start
        total_elapsed = time.time() - start_time

        # --- Summary ---
        print(f"\n{'=' * 60}")
        print(
            f"  Publishing complete in {pub_elapsed:.1f}s (total: {total_elapsed:.1f}s)"
        )
        print("  Events published by topic:")
        for topic, count in counts.items():
            print(f"    {topic}: {count:,}")
        print(f"{'=' * 60}\n")

    except Exception:
        producer.flush()
        raise

    return counts


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def main(argv: Optional[list[str]] = None) -> None:
    """Main entry point for the TLC Kafka producer."""
    args = parse_args(argv)

    try:
        publish_to_kafka(
            month=args.month,
            car_type=args.car_type,
            max_rows=args.max_rows,
            vehicles_per_zone=args.vehicles_per_zone,
            seed=args.seed,
            bootstrap_servers=args.bootstrap_servers,
            batch_size=args.batch_size,
            cache_dir=args.cache_dir,
        )
    except KeyboardInterrupt:
        print("\nInterrupted by user.", file=sys.stderr)
        sys.exit(130)
    except Exception as exc:
        print(f"\nError: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()

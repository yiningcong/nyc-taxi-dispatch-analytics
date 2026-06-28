"""Performance benchmarking for NYC taxi dispatch ingestion and analytics flows."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
import json
import random
from statistics import mean, median, quantiles
import time
from typing import Any
from uuid import uuid4

import pandas as pd

from src.db_interface.interface import DBInterface
from src.kafka_consumer.message_handler import route_and_handle
from src.utils.logging import logger

DISPATCH_ZONES = [
    "Lower Manhattan",
    "Midtown",
    "Upper East Side",
    "Harlem",
    "Long Island City",
    "Astoria",
]


class BenchmarkResult:
    """Holds benchmark results."""

    def __init__(self, operation_name: str):
        self.operation_name = operation_name
        self.durations: list[float] = []
        self.start_time = None

    def start(self):
        """Start timing."""
        self.start_time = time.time()

    def stop(self):
        """Stop timing and record."""
        if self.start_time:
            duration = time.time() - self.start_time
            self.durations.append(duration)

    @property
    def count(self) -> int:
        """Number of operations recorded."""
        return len(self.durations)

    @property
    def total_time(self) -> float:
        """Total time for all operations."""
        return sum(self.durations)

    @property
    def avg_time(self) -> float:
        """Average time per operation."""
        return mean(self.durations) if self.durations else 0

    @property
    def median_time(self) -> float:
        """Median time per operation."""
        return median(self.durations) if self.durations else 0

    @property
    def min_time(self) -> float:
        """Minimum time per operation."""
        return min(self.durations) if self.durations else 0

    @property
    def max_time(self) -> float:
        """Maximum time per operation."""
        return max(self.durations) if self.durations else 0

    @property
    def throughput(self) -> float:
        """Operations per second."""
        return self.count / self.total_time if self.total_time > 0 else 0

    def percentile(self, p: int) -> float:
        """Get percentile (p50, p95, p99)."""
        if not self.durations:
            return 0
        if len(self.durations) < 2:
            return self.durations[0]
        q = quantiles(self.durations, n=100, method="inclusive")
        return q[p - 1]

    def summary(self) -> dict[str, Any]:
        """Return summary statistics."""
        return {
            "operation": self.operation_name,
            "count": self.count,
            "total_time_s": round(self.total_time, 3),
            "avg_time_ms": round(self.avg_time * 1000, 2),
            "median_time_ms": round(self.median_time * 1000, 2),
            "min_time_ms": round(self.min_time * 1000, 2),
            "max_time_ms": round(self.max_time * 1000, 2),
            "p50_ms": round(self.percentile(50) * 1000, 2),
            "p95_ms": round(self.percentile(95) * 1000, 2),
            "p99_ms": round(self.percentile(99) * 1000, 2),
            "throughput_ops_sec": round(self.throughput, 2),
        }


def generate_vehicle_status_event(vehicle_id: str | None = None) -> dict[str, Any]:
    """Generate synthetic vehicle.status event."""
    vehicle_id = vehicle_id or f"veh-{uuid4().hex[:8]}"
    return {
        "event_type": "vehicle.status",
        "vehicle_id": vehicle_id,
        "status": random.choice(["available", "on_trip", "offline"]),
        "current_zone": random.choice(DISPATCH_ZONES),
        "available_at": datetime.now(timezone.utc).isoformat(),
    }


def generate_driver_status_event(driver_id: str | None = None) -> dict[str, Any]:
    """Generate synthetic driver.status event."""
    driver_id = driver_id or f"drv-{uuid4().hex[:8]}"
    return {
        "event_type": "driver.status",
        "driver_id": driver_id,
        "status": random.choice(["active", "inactive", "on_break"]),
        "current_zone": random.choice(DISPATCH_ZONES),
    }


def generate_dispatch_request_event(request_id: str | None = None) -> dict[str, Any]:
    """Generate synthetic dispatch.requested event."""
    request_id = request_id or f"req-{uuid4().hex[:8]}"
    return {
        "event_type": "dispatch.requested",
        "request_id": request_id,
        "request_zone": random.choice(DISPATCH_ZONES),
        "request_time": datetime.now(timezone.utc).isoformat(),
        "expected_passenger_count": random.randint(1, 4),
        "urgency_score": round(random.uniform(0.1, 1.0), 4),
    }


def generate_trip_event(
    trip_id: str | None = None,
    vehicle_id: str | None = None,
    driver_id: str | None = None,
) -> dict[str, Any]:
    """Generate synthetic taxi.trip.created event."""
    trip_id = trip_id or f"trip-{uuid4().hex[:8]}"
    vehicle_id = vehicle_id or f"veh-{uuid4().hex[:8]}"
    driver_id = driver_id or f"drv-{uuid4().hex[:8]}"
    pickup_time = datetime.now(timezone.utc) - timedelta(
        minutes=random.randint(10, 120)
    )
    dropoff_time = pickup_time + timedelta(minutes=random.randint(5, 55))
    distance = round(random.uniform(0.7, 18.0), 2)
    fare = round(max(5.0, distance * random.uniform(2.1, 3.8)), 2)
    tip = round(max(0.0, fare * random.uniform(0.0, 0.25)), 2)
    return {
        "event_type": "taxi.trip.created",
        "trip_id": trip_id,
        "vehicle_id": vehicle_id,
        "driver_id": driver_id,
        "pickup_zone": random.choice(DISPATCH_ZONES),
        "dropoff_zone": random.choice(DISPATCH_ZONES),
        "pickup_datetime": pickup_time.isoformat(),
        "dropoff_datetime": dropoff_time.isoformat(),
        "passenger_count": random.randint(1, 4),
        "trip_distance_miles": distance,
        "fare_amount": fare,
        "tip_amount": tip,
    }


def benchmark_single_operation(num_iterations: int = 100) -> dict[str, Any]:
    """Benchmark direct bulk_write operations with single-row DataFrames."""
    db = DBInterface.from_settings()

    if not db.health_check():
        logger.error("Cannot connect to database")
        return {}

    results = {
        "vehicle_profiles": BenchmarkResult("VehicleProfile Writes"),
        "driver_profiles": BenchmarkResult("DriverProfile Writes"),
        "ride_requests": BenchmarkResult("RideRequest Writes"),
        "taxi_trips": BenchmarkResult("TaxiTrip Writes"),
    }

    seeded_vehicle_ids: list[str] = []
    seeded_driver_ids: list[str] = []

    logger.info(f"Starting single operation benchmark ({num_iterations} iterations)")

    try:
        # Benchmark VehicleProfile writes
        for i in range(num_iterations):
            event = generate_vehicle_status_event()
            seeded_vehicle_ids.append(event["vehicle_id"])

            results["vehicle_profiles"].start()
            try:
                db.bulk_write(
                    "VehicleProfile",
                    pd.DataFrame(
                        [
                            {
                                "vehicle_id": event["vehicle_id"],
                                "status": event["status"],
                                "current_zone": event["current_zone"],
                                "active_since": event["available_at"],
                            }
                        ]
                    ),
                )
            except Exception as e:
                logger.error(f"Error writing vehicle profile: {e}")
            results["vehicle_profiles"].stop()

        # Benchmark DriverProfile writes
        for i in range(num_iterations):
            event = generate_driver_status_event()
            seeded_driver_ids.append(event["driver_id"])

            results["driver_profiles"].start()
            try:
                db.bulk_write(
                    "DriverProfile",
                    pd.DataFrame(
                        [
                            {
                                "driver_id": event["driver_id"],
                                "status": event["status"],
                                "current_zone": event["current_zone"],
                            }
                        ]
                    ),
                )
            except Exception as e:
                logger.error(f"Error writing driver profile: {e}")
            results["driver_profiles"].stop()

        # Benchmark RideRequest writes
        for i in range(num_iterations):
            event = generate_dispatch_request_event()

            results["ride_requests"].start()
            try:
                db.bulk_write(
                    "RideRequest",
                    pd.DataFrame(
                        [
                            {
                                "request_id": event["request_id"],
                                "request_zone": event["request_zone"],
                                "request_time": event["request_time"],
                                "expected_passenger_count": event[
                                    "expected_passenger_count"
                                ],
                                "urgency_score": event["urgency_score"],
                            }
                        ]
                    ),
                )
            except Exception as e:
                logger.error(f"Error writing ride request: {e}")
            results["ride_requests"].stop()

        # Benchmark TaxiTrip writes
        for i in range(num_iterations):
            event = generate_trip_event(
                vehicle_id=(
                    random.choice(seeded_vehicle_ids) if seeded_vehicle_ids else None
                ),
                driver_id=(
                    random.choice(seeded_driver_ids) if seeded_driver_ids else None
                ),
            )

            results["taxi_trips"].start()
            try:
                db.bulk_write(
                    "TaxiTrip",
                    pd.DataFrame(
                        [
                            {
                                "trip_id": event["trip_id"],
                                "vehicle_id": event["vehicle_id"],
                                "driver_id": event["driver_id"],
                                "pickup_zone": event["pickup_zone"],
                                "dropoff_zone": event["dropoff_zone"],
                                "pickup_datetime": event["pickup_datetime"],
                                "dropoff_datetime": event["dropoff_datetime"],
                                "passenger_count": event["passenger_count"],
                                "trip_distance_miles": event["trip_distance_miles"],
                                "fare_amount": event["fare_amount"],
                                "tip_amount": event["tip_amount"],
                            }
                        ]
                    ),
                )
            except Exception as e:
                logger.error(f"Error writing taxi trip: {e}")
            results["taxi_trips"].stop()

    finally:
        db.close()

    return {op: result.summary() for op, result in results.items()}


def benchmark_message_processing(num_messages: int = 100) -> dict[str, Any]:
    """Benchmark end-to-end message processing."""
    db = DBInterface.from_settings()

    if not db.health_check():
        logger.error("Cannot connect to database")
        return {}

    vehicle_ids: list[str] = []
    driver_ids: list[str] = []
    results = BenchmarkResult("Message Processing")

    logger.info(f"Starting message processing benchmark ({num_messages} messages)")

    try:
        for i in range(num_messages):
            event = generate_vehicle_status_event()
            vehicle_ids.append(event["vehicle_id"])
            results.start()
            try:
                route_and_handle(event["event_type"], event, db)
            except Exception as e:
                logger.error(f"Error processing message: {e}")
            results.stop()

        for i in range(num_messages):
            event = generate_driver_status_event()
            driver_ids.append(event["driver_id"])

            results.start()
            try:
                route_and_handle(event["event_type"], event, db)
            except Exception as e:
                logger.error(f"Error processing message: {e}")
            results.stop()

        for i in range(num_messages):
            event = generate_dispatch_request_event()

            results.start()
            try:
                route_and_handle(event["event_type"], event, db)
            except Exception as e:
                logger.error(f"Error processing message: {e}")
            results.stop()

        for i in range(num_messages):
            event = generate_trip_event(
                vehicle_id=(random.choice(vehicle_ids) if vehicle_ids else None),
                driver_id=(random.choice(driver_ids) if driver_ids else None),
            )

            results.start()
            try:
                route_and_handle(event["event_type"], event, db)
            except Exception as e:
                logger.error(f"Error processing message: {e}")
            results.stop()

    finally:
        db.close()

    return {"message_processing": results.summary()}


def benchmark_query_performance() -> dict[str, Any]:
    """Benchmark query performance using current ingestion entities."""
    db = DBInterface.from_settings()

    if not db.health_check():
        logger.error("Cannot connect to database")
        return {}

    results = BenchmarkResult("Read Queries")

    logger.info("Starting query benchmark")

    try:
        counts: dict[str, int] = {}
        for entity_name in [
            "TaxiTrip",
            "VehicleProfile",
            "DriverProfile",
            "RideRequest",
        ]:
            results.start()
            df = db.bulk_read(entity_name)
            results.stop()
            counts[entity_name] = len(df)

        return {"query_performance": {**results.summary(), "row_counts": counts}}

    finally:
        db.close()


def benchmark_concurrent_access(num_threads: int = 5, messages_per_thread: int = 20):
    """Benchmark concurrent access patterns."""
    logger.info(f"Starting concurrent benchmark ({num_threads} threads)")

    def worker(thread_id: int) -> BenchmarkResult:
        db = DBInterface.from_settings()
        result = BenchmarkResult(f"Thread-{thread_id}")

        try:
            for i in range(messages_per_thread):
                event = generate_vehicle_status_event()

                result.start()
                try:
                    db.bulk_write(
                        "VehicleProfile",
                        pd.DataFrame(
                            [
                                {
                                    "vehicle_id": event["vehicle_id"],
                                    "status": event["status"],
                                    "current_zone": event["current_zone"],
                                    "active_since": event["available_at"],
                                }
                            ]
                        ),
                    )
                except Exception as e:
                    logger.error(f"Error in thread {thread_id}: {e}")
                result.stop()
        finally:
            db.close()

        return result

    results = {}
    with ThreadPoolExecutor(max_workers=num_threads) as executor:
        futures = [executor.submit(worker, i) for i in range(num_threads)]

        for i, future in enumerate(as_completed(futures)):
            result = future.result()
            results[f"thread_{i}"] = result.summary()

    return results


def print_benchmark_results(results: dict[str, Any]):
    """Pretty print benchmark results."""
    print("\n" + "=" * 80)
    print("NYC TAXI DISPATCH - PERFORMANCE BENCHMARK RESULTS")
    print("=" * 80 + "\n")

    for category, data in results.items():
        print(f"\n{category.upper()}")
        print("-" * 80)

        if isinstance(data, dict):
            if "operation" in data:
                # Single result
                print(json.dumps(data, indent=2))
            else:
                # Multiple results
                for name, result in data.items():
                    if isinstance(result, dict) and "operation" in result:
                        print(f"\n{name}:")
                        print(json.dumps(result, indent=2))


def run_all_benchmarks():
    """Run all benchmarks."""
    all_results = {}

    # Single operation benchmark
    logger.info("Running single operation benchmark...")
    all_results["single_operations"] = benchmark_single_operation(num_iterations=100)

    # Message processing benchmark
    logger.info("Running message processing benchmark...")
    all_results["message_processing"] = benchmark_message_processing(num_messages=50)

    # Query performance benchmark
    logger.info("Running query performance benchmark...")
    all_results["query_performance"] = benchmark_query_performance()

    # Concurrent access benchmark
    logger.info("Running concurrent access benchmark...")
    all_results["concurrent_access"] = benchmark_concurrent_access(
        num_threads=5, messages_per_thread=20
    )

    # Print results
    print_benchmark_results(all_results)

    # Save to file
    with open("benchmark_results.json", "w") as f:
        json.dump(all_results, f, indent=2)
    print("\n✓ Results saved to benchmark_results.json")


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(description="Run dispatch benchmark scenarios")
    parser.add_argument(
        "benchmark_type",
        nargs="?",
        default="all",
        choices=["single", "messages", "query", "concurrent", "all"],
    )
    parser.add_argument("--iterations", type=int, default=100)
    parser.add_argument("--threads", type=int, default=5)
    parser.add_argument("--messages-per-thread", type=int, default=20)
    return parser.parse_args()


def main() -> None:
    """Main entry point for benchmark script."""
    args = parse_args()

    if args.benchmark_type == "all":
        print("Running all benchmarks...")
        run_all_benchmarks()
        return

    if args.benchmark_type == "single":
        results = {"single_operations": benchmark_single_operation(args.iterations)}
    elif args.benchmark_type == "messages":
        results = {"message_processing": benchmark_message_processing(args.iterations)}
    elif args.benchmark_type == "query":
        results = {"query_performance": benchmark_query_performance()}
    else:
        results = {
            "concurrent_access": benchmark_concurrent_access(
                num_threads=args.threads,
                messages_per_thread=args.messages_per_thread,
            )
        }

    print_benchmark_results(results)


if __name__ == "__main__":
    main()

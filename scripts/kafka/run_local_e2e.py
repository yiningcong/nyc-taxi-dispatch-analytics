from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import psycopg2
from confluent_kafka import Producer
from psycopg2.extensions import connection as PGConnection

PROJECT_ROOT = Path(__file__).resolve().parents[2]
LOG_DIR = PROJECT_ROOT / "logs"
API_LOG = LOG_DIR / "kafka_e2e_api.log"
CONSUMER_LOG = LOG_DIR / "kafka_e2e_consumer.log"
SCHEMA_FILE = PROJECT_ROOT / "migrations" / "20260623103000_dispatch_demo_schema.sql"

POSTGRES_HOST = "localhost"
POSTGRES_PORT = 5433
POSTGRES_USER = "postgres"
POSTGRES_PASSWORD = "password"
POSTGRES_DEFAULT_DB = "postgres"
APP_DB = "dispatch_analytics_db"
KAFKA_HOST = "127.0.0.1"
KAFKA_PORT = 9092
API_BASE_URL = "http://127.0.0.1:8000"

EVENT_TOPIC_MAP = {
    "taxi.trip.created": "taxi.trip",
    "vehicle.status": "vehicle.status",
    "driver.status": "driver.status",
    "dispatch.requested": "dispatch.requested",
}

TEST_EVENTS = [
    {
        "event_type": "vehicle.status",
        "vehicle_id": "vehicle-kafka-001",
        "status": "available",
        "current_zone": "Manhattan",
        "available_at": "2026-06-23T10:00:00+00:00",
    },
    {
        "event_type": "driver.status",
        "driver_id": "driver-kafka-001",
        "status": "active",
        "current_zone": "Manhattan",
    },
    {
        "event_type": "dispatch.requested",
        "request_id": "dispatch-test-001",
        "request_zone": "Manhattan",
        "request_time": "2026-06-23T10:02:00+00:00",
        "expected_passenger_count": 2,
        "urgency_score": 0.85,
    },
    {
        "event_type": "taxi.trip.created",
        "trip_id": "kafka-test-001",
        "vehicle_id": "vehicle-kafka-001",
        "driver_id": "driver-kafka-001",
        "pickup_zone": "Manhattan",
        "dropoff_zone": "Brooklyn",
        "pickup_datetime": "2026-06-23T10:05:00+00:00",
        "dropoff_datetime": "2026-06-23T10:35:00+00:00",
        "passenger_count": 2,
        "trip_distance_miles": 6.5,
        "fare_amount": 19.5,
        "tip_amount": 4.5,
    },
]


class ManagedProcess:
    """Manage a subprocess with logging and lifecycle control."""

    def __init__(self, name: str, command: list[str], log_path: Path):
        self.name = name
        self.command = command
        self.log_path = log_path
        self._log_handle = None
        self.process: subprocess.Popen[str] | None = None

    def start(self) -> None:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_handle = self.log_path.open("w", encoding="utf-8")
        env = os.environ.copy()
        env.setdefault("PYTHONUNBUFFERED", "1")
        self.process = subprocess.Popen(
            self.command,
            cwd=PROJECT_ROOT,
            stdout=self._log_handle,
            stderr=subprocess.STDOUT,
            text=True,
            env=env,
        )

    def assert_alive(self) -> None:
        """Assert that the subprocess is still running."""
        if self.process is None:
            raise RuntimeError(f"{self.name} was not started")
        return_code = self.process.poll()
        if return_code is not None:
            raise RuntimeError(
                f"{self.name} exited early with code {return_code}. See {self.log_path}"
            )

    def stop(self) -> None:
        """Stop the subprocess and close the log file."""
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
        if self._log_handle is not None:
            self._log_handle.close()


def run_command(
    command: list[str], *, check: bool = True
) -> subprocess.CompletedProcess[str]:
    """Run a shell command and return the completed process."""
    return subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        text=True,
        capture_output=True,
        check=check,
    )


def print_step(message: str) -> None:
    """Print a step message with formatting."""
    print(f"\n==> {message}")


def wait_for_port(host: str, port: int, timeout_seconds: int, label: str) -> None:
    """Wait for a TCP port to become available."""
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1):
                return
        except OSError:
            time.sleep(1)
    raise TimeoutError(f"Timed out waiting for {label} on {host}:{port}")


def wait_for_http(url: str, timeout_seconds: int) -> dict[str, Any]:
    """Wait for an HTTP endpoint to respond with valid JSON."""
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2) as response:
                payload = response.read().decode("utf-8")
                return json.loads(payload)
        except (urllib.error.URLError, json.JSONDecodeError):
            time.sleep(1)
    raise TimeoutError(f"Timed out waiting for HTTP endpoint {url}")


def connect(dbname: str) -> PGConnection:
    """Connect to a PostgreSQL database and return the connection."""
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        dbname=dbname,
    )


def wait_for_postgres_ready(dbname: str, timeout_seconds: int) -> None:
    """Wait for PostgreSQL to accept connections and respond to queries."""
    deadline = time.time() + timeout_seconds
    last_error: Exception | None = None
    while time.time() < deadline:
        try:
            with connect(dbname) as conn:
                with conn.cursor() as cursor:
                    cursor.execute("SELECT 1")
                    cursor.fetchone()
            return
        except psycopg2.OperationalError as exc:
            last_error = exc
            time.sleep(1)

    raise TimeoutError(
        f"Timed out waiting for PostgreSQL database {dbname} to accept queries"
    ) from last_error


def ensure_database_exists() -> None:
    """Ensure that the application database exists, creating it if necessary."""
    conn = connect(POSTGRES_DEFAULT_DB)
    conn.autocommit = True
    try:
        with conn.cursor() as cursor:
            cursor.execute("SELECT 1 FROM pg_database WHERE datname = %s", (APP_DB,))
            if cursor.fetchone() is None:
                cursor.execute(f'CREATE DATABASE "{APP_DB}"')
    finally:
        conn.close()


def apply_schema() -> None:
    """Apply the dispatch demo schema to the application database."""
    schema_sql = SCHEMA_FILE.read_text(encoding="utf-8")
    with connect(APP_DB) as conn:
        with conn.cursor() as cursor:
            cursor.execute(schema_sql)
        conn.commit()


def clear_test_rows() -> None:
    """Delete any existing test rows from the application database."""
    with connect(APP_DB) as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                "DELETE FROM ingestion.raw_taxi_trips WHERE trip_id = %s",
                ("kafka-test-001",),
            )
            cursor.execute(
                "DELETE FROM ingestion.raw_vehicles WHERE vehicle_id = %s",
                ("vehicle-kafka-001",),
            )
            cursor.execute(
                "DELETE FROM ingestion.raw_drivers WHERE driver_id = %s",
                ("driver-kafka-001",),
            )
            cursor.execute(
                "DELETE FROM ingestion.ride_requests WHERE request_id = %s",
                ("dispatch-test-001",),
            )
        conn.commit()


def query_scalar(sql: str, params: tuple[Any, ...]) -> Any:
    """Execute a SQL query that returns a single scalar value."""
    with connect(APP_DB) as conn:
        with conn.cursor() as cursor:
            cursor.execute(sql, params)
            row = cursor.fetchone()
            return row[0] if row else None


def wait_for_row(
    sql: str, params: tuple[Any, ...], timeout_seconds: int, label: str
) -> None:
    """Wait for a specific row to appear in the database."""
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        value = query_scalar(sql, params)
        if value:
            return
        time.sleep(1)
    raise TimeoutError(f"Timed out waiting for {label} to land in Postgres")


def fetch_json(path: str) -> dict[str, Any]:
    """Fetch JSON data from the API endpoint."""
    with urllib.request.urlopen(f"{API_BASE_URL}{path}", timeout=5) as response:
        return json.loads(response.read().decode("utf-8"))


def kill_existing_processes() -> None:
    """Kill any existing Kafka consumer and FastAPI server processes."""
    run_command(["pkill", "-f", "src.kafka_consumer.consumer"], check=False)
    run_command(["pkill", "-f", "uvicorn src.api.query_api:app"], check=False)


def start_services() -> tuple[ManagedProcess, ManagedProcess]:
    """Start the Kafka consumer and FastAPI server processes."""
    kill_existing_processes()
    consumer = ManagedProcess(
        "Kafka consumer",
        [sys.executable, "-m", "src.kafka_consumer.consumer"],
        CONSUMER_LOG,
    )
    api = ManagedProcess(
        "FastAPI server",
        [
            sys.executable,
            "-m",
            "uvicorn",
            "src.api.query_api:app",
            "--host",
            "0.0.0.0",
            "--port",
            "8000",
        ],
        API_LOG,
    )
    consumer.start()
    api.start()
    time.sleep(2)
    consumer.assert_alive()
    api.assert_alive()
    return consumer, api


def publish_test_events() -> None:
    """Publish test events to Kafka topics."""
    producer = Producer({"bootstrap.servers": f"{KAFKA_HOST}:{KAFKA_PORT}"})
    try:
        for payload in TEST_EVENTS:
            topic = EVENT_TOPIC_MAP[payload["event_type"]]
            producer.produce(topic=topic, value=json.dumps(payload).encode("utf-8"))
        producer.flush()
    finally:
        producer.flush()


def ensure_infrastructure(clean: bool) -> None:
    """Ensure that Docker infrastructure is running, optionally cleaning up first."""
    if clean:
        run_command(["docker", "compose", "down", "--volumes"], check=False)
    run_command(
        [
            "docker",
            "compose",
            "up",
            "-d",
            "postgres",
            "zookeeper",
            "kafka",
            "kafka-setup",
        ]
    )
    wait_for_port(POSTGRES_HOST, POSTGRES_PORT, 60, "PostgreSQL")
    wait_for_postgres_ready(POSTGRES_DEFAULT_DB, 60)
    wait_for_port(KAFKA_HOST, KAFKA_PORT, 60, "Kafka")


def teardown_infrastructure() -> None:
    """Tear down Docker infrastructure and clean up volumes."""
    run_command(["docker", "compose", "down", "--volumes"], check=False)


def run_end_to_end(
    *, clean: bool, teardown: bool, keep_running: bool, setup_only: bool
) -> None:
    """Run the end-to-end test suite for the dispatch analytics system."""
    consumer: ManagedProcess | None = None
    api: ManagedProcess | None = None
    try:
        print_step("Starting Docker infrastructure")
        ensure_infrastructure(clean=clean)

        print_step("Preparing dispatch analytics database")
        ensure_database_exists()
        apply_schema()
        clear_test_rows()

        if setup_only:
            print("Dispatch schema is ready.")
            return

        print_step("Starting Kafka consumer and API")
        consumer, api = start_services()

        print_step("Waiting for API health endpoint")
        health = wait_for_http(f"{API_BASE_URL}/health", timeout_seconds=30)
        print(json.dumps(health, indent=2))

        print_step("Publishing Kafka test events")
        publish_test_events()
        print(f"Published {len(TEST_EVENTS)} events")

        print_step("Waiting for records to land in Postgres")
        wait_for_row(
            "SELECT 1 FROM ingestion.raw_taxi_trips WHERE trip_id = %s",
            ("kafka-test-001",),
            30,
            "trip kafka-test-001",
        )
        wait_for_row(
            "SELECT 1 FROM ingestion.raw_vehicles WHERE vehicle_id = %s",
            ("vehicle-kafka-001",),
            30,
            "vehicle vehicle-kafka-001",
        )
        wait_for_row(
            "SELECT 1 FROM ingestion.raw_drivers WHERE driver_id = %s",
            ("driver-kafka-001",),
            30,
            "driver driver-kafka-001",
        )
        wait_for_row(
            "SELECT 1 FROM ingestion.ride_requests WHERE request_id = %s",
            ("dispatch-test-001",),
            30,
            "request dispatch-test-001",
        )
        print("Postgres checks passed")

        print_step("Calling API endpoints")
        trip = fetch_json("/trips/kafka-test-001")
        stats = fetch_json("/dispatch/stats")
        analytics = fetch_json("/analytics/stats")
        print(
            json.dumps(
                {"trip": trip, "dispatch_stats": stats, "analytics_stats": analytics},
                indent=2,
            )
        )

        print_step("End-to-end check succeeded")
        print(f"Consumer log: {CONSUMER_LOG}")
        print(f"API log: {API_LOG}")

        if keep_running:
            print("Services left running because --keep-running was provided.")
            return
    finally:
        if not keep_running:
            if consumer is not None:
                consumer.stop()
            if api is not None:
                api.stop()
        if teardown:
            teardown_infrastructure()


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments for running the end-to-end test."""
    parser = argparse.ArgumentParser(
        description="Run a local Kafka -> Postgres -> API verification for the dispatch demo."
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        help="Bring Docker down with volumes before starting, for a fully clean run.",
    )
    parser.add_argument(
        "--teardown",
        action="store_true",
        help="Bring Docker down with volumes after the verification finishes.",
    )
    parser.add_argument(
        "--keep-running",
        action="store_true",
        help="Leave the consumer and API running after the verification succeeds.",
    )
    parser.add_argument(
        "--setup-only",
        action="store_true",
        help="Only prepare Docker and the dispatch demo schema without publishing test events.",
    )
    return parser.parse_args()


def main() -> None:
    """Main entry point for running the end-to-end test."""
    args = parse_args()
    run_end_to_end(
        clean=args.clean,
        teardown=args.teardown,
        keep_running=args.keep_running,
        setup_only=args.setup_only,
    )


if __name__ == "__main__":
    main()

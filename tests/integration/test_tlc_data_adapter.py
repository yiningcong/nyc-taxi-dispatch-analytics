"""Integration tests for the TLC trip record data adapter."""


import pandas as pd
import pytest

from src.models.schemas import validate_kafka_message
from src.real_data._event_builder import (
    _generate_vehicle_driver_pools,
)
from src.real_data.tlc_data_adapter import (
    _build_zone_map,
    _make_request_id,
    _make_trip_id,
    _sanitize_zone,
    build_workflow1_events_from_tlc,
    load_tlc_sample,
)


# ---------------------------------------------------------------------------
# Helper utilities
# ---------------------------------------------------------------------------


def _make_minimal_tlc_df(num_rows: int = 5, seed: int = 7) -> pd.DataFrame:
    """Build a minimal synthetic TLC-like DataFrame for unit-level testing.

    This avoids network calls for tests that only need the correct column shape.
    """
    import numpy as np

    rng = np.random.default_rng(seed)
    base = pd.Timestamp("2026-01-15 10:00:00", tz="America/New_York")

    rows = []
    for i in range(num_rows):
        pickup = base + pd.Timedelta(minutes=i * 30)
        dropoff = pickup + pd.Timedelta(minutes=rng.integers(5, 60))
        rows.append(
            {
                "pickup_datetime": pickup.tz_convert("UTC"),
                "dropoff_datetime": dropoff.tz_convert("UTC"),
                "passenger_count": int(rng.integers(1, 5)),
                "trip_distance_miles": round(float(rng.uniform(0.5, 15.0)), 2),
                "fare_amount": round(float(rng.uniform(5.0, 60.0)), 2),
                "tip_amount": round(float(rng.uniform(0.0, 15.0)), 2),
                "PULocationID": int(rng.integers(1, 263)),
                "DOLocationID": int(rng.integers(1, 263)),
                "pickup_zone_name": f"Zone-{rng.integers(1, 263)}",
                "dropoff_zone_name": f"Zone-{rng.integers(1, 263)}",
            }
        )

    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# Tests: sanitize / ID generation
# ---------------------------------------------------------------------------


def test_sanitize_zone():
    """Sanitise zone names into safe identifier fragments."""
    assert _sanitize_zone("JFK Airport") == "jfk-airport"
    assert _sanitize_zone("East Harlem North") == "east-harlem-north"
    assert _sanitize_zone("St. George/Tompkinsville") == "st-george-tompkinsville"
    assert _sanitize_zone("  LaGuardia Airport  ") == "laguardia-airport"


def test_make_trip_id_deterministic():
    """Trip IDs are deterministic given the same inputs."""
    pickup = pd.Timestamp("2026-01-15 15:30:00", tz="UTC")
    id1 = _make_trip_id(42, pickup, 100, 200)
    id2 = _make_trip_id(42, pickup, 100, 200)
    assert id1 == id2
    assert id1.startswith("tlc-trip-")
    assert len(id1) == len("tlc-trip-") + 12  # 12 hex chars


def test_make_trip_id_unique_per_input():
    """Different inputs produce different trip IDs."""
    pickup = pd.Timestamp("2026-01-15 15:30:00", tz="UTC")
    ids = {_make_trip_id(i, pickup, 100, 200) for i in range(100)}
    assert len(ids) == 100


def test_make_request_id_deterministic():
    """Request IDs are deterministic given the same inputs."""
    pickup = pd.Timestamp("2026-01-15 15:30:00", tz="UTC")
    id1 = _make_request_id(42, pickup, 100)
    id2 = _make_request_id(42, pickup, 100)
    assert id1 == id2
    assert id1.startswith("tlc-req-")


# ---------------------------------------------------------------------------
# Tests: vehicle / driver pool generation
# ---------------------------------------------------------------------------


def test_generate_vehicle_driver_pools():
    """Generates correct number of vehicle and driver IDs."""
    zones = ["JFK Airport", "Midtown Center", "Upper East Side North"]
    per_zone = 5
    zone_counts = {z: per_zone for z in zones}
    v_ids, d_ids, v_zones = _generate_vehicle_driver_pools(zone_counts)

    expected_count = len(zones) * per_zone
    assert len(v_ids) == expected_count
    assert len(d_ids) == expected_count
    assert len(v_zones) == expected_count

    # First vehicle in first zone
    assert v_ids[0] == "veh-tlc-jfk-airport-0000"
    assert d_ids[0] == "drv-tlc-jfk-airport-0000"
    assert v_zones[0] == zones[0]

    # Last vehicle in last zone
    last_zone = _sanitize_zone(zones[-1])
    assert v_ids[-1] == f"veh-tlc-{last_zone}-0004"
    assert v_zones[-1] == zones[-1]

    # All IDs are unique
    assert len(set(v_ids)) == expected_count
    assert len(set(d_ids)) == expected_count


# ---------------------------------------------------------------------------
# Tests: zone map building
# ---------------------------------------------------------------------------


def test_build_zone_map():
    """Builds correct LocationID -> Zone mapping."""
    lookup_df = pd.DataFrame(
        {
            "LocationID": [1, 2, 3],
            "Borough": ["EWR", "Queens", "Bronx"],
            "Zone": ["Newark Airport", "Jamaica Bay", "Concourse"],
            "service_zone": ["Airports", "Boro Zone", "Boro Zone"],
        }
    )
    zone_map = _build_zone_map(lookup_df)
    assert zone_map == {1: "Newark Airport", 2: "Jamaica Bay", 3: "Concourse"}


# ---------------------------------------------------------------------------
# Tests: empty / edge cases
# ---------------------------------------------------------------------------


def test_build_workflow1_events_empty_dataframe():
    """Empty DataFrame returns an empty EventBundle."""
    empty_df = pd.DataFrame()
    bundle = build_workflow1_events_from_tlc(empty_df, total_fleet_size=10, seed=7)
    assert bundle.taxi_trip_events == []
    assert bundle.vehicle_status_events == []
    assert bundle.driver_status_events == []
    assert bundle.dispatch_request_events == []


def test_build_workflow1_events_missing_columns():
    """Missing required columns raises a clear ValueError."""
    bad_df = pd.DataFrame({"wrong_column": [1, 2, 3]})
    with pytest.raises(ValueError, match="missing required columns"):
        build_workflow1_events_from_tlc(bad_df, total_fleet_size=10, seed=7)


# ---------------------------------------------------------------------------
# Tests: event building from synthetic DataFrame (no network)
# ---------------------------------------------------------------------------


def test_build_workflow1_events_from_minimal_df():
    """Builds correct EventBundle from a synthetic TLC-like DataFrame."""
    df = _make_minimal_tlc_df(num_rows=10, seed=42)
    fleet_size = 30  # total across all zones, ~3 per zone for ~10 zones
    bundle = build_workflow1_events_from_tlc(df, total_fleet_size=fleet_size, seed=42)

    # Should have 10 taxi trip events and 10 dispatch request events
    assert len(bundle.taxi_trip_events) == 10
    assert len(bundle.dispatch_request_events) == 10

    # Vehicle & driver count = total_fleet_size (distributed proportionally)
    expected_pool = fleet_size
    assert len(bundle.vehicle_status_events) == expected_pool
    assert len(bundle.driver_status_events) == expected_pool

    # Check first trip event shape
    first_trip = bundle.taxi_trip_events[0]
    assert first_trip["event_type"] == "taxi.trip.created"
    assert first_trip["trip_id"].startswith("tlc-trip-")
    assert first_trip["vehicle_id"].startswith("veh-tlc-")
    assert first_trip["driver_id"].startswith("drv-tlc-")
    assert first_trip["pickup_zone"]
    assert first_trip["dropoff_zone"]
    assert isinstance(first_trip["passenger_count"], int)
    assert isinstance(first_trip["trip_distance_miles"], float)
    assert isinstance(first_trip["fare_amount"], float)
    assert first_trip["trip_distance_miles"] > 0
    assert first_trip["fare_amount"] > 0

    # Check dispatch event
    first_dispatch = bundle.dispatch_request_events[0]
    assert first_dispatch["event_type"] == "dispatch.requested"
    assert first_dispatch["request_id"].startswith("tlc-req-")
    assert first_dispatch["request_zone"] == first_trip["pickup_zone"]


def test_deterministic_event_generation():
    """Same seed + same DataFrame → identical events."""
    df = _make_minimal_tlc_df(num_rows=5, seed=11)

    bundle1 = build_workflow1_events_from_tlc(df, total_fleet_size=25, seed=11)
    bundle2 = build_workflow1_events_from_tlc(df, total_fleet_size=25, seed=11)

    # Trip IDs should match
    ids1 = [e["trip_id"] for e in bundle1.taxi_trip_events]
    ids2 = [e["trip_id"] for e in bundle2.taxi_trip_events]
    assert ids1 == ids2

    # Vehicle IDs should match
    vids1 = [e["vehicle_id"] for e in bundle1.taxi_trip_events]
    vids2 = [e["vehicle_id"] for e in bundle2.taxi_trip_events]
    assert vids1 == vids2


def test_different_seed_different_assignments():
    """Different seeds produce different vehicle/driver assignments."""
    df = _make_minimal_tlc_df(num_rows=5, seed=11)

    bundle1 = build_workflow1_events_from_tlc(df, total_fleet_size=25, seed=1)
    bundle2 = build_workflow1_events_from_tlc(df, total_fleet_size=25, seed=2)

    driver_ids1 = [e["driver_id"] for e in bundle1.taxi_trip_events]
    driver_ids2 = [e["driver_id"] for e in bundle2.taxi_trip_events]
    # Driver assignments should differ (driver uses seed as offset)
    assert driver_ids1 != driver_ids2


# ---------------------------------------------------------------------------
# Tests: schema validation of generated events
# ---------------------------------------------------------------------------


def test_event_payloads_validate_against_schemas():
    """Generated events pass Pydantic schema validation."""
    df = _make_minimal_tlc_df(num_rows=5, seed=99)
    bundle = build_workflow1_events_from_tlc(df, total_fleet_size=25, seed=99)

    # Validate trip events
    for payload in bundle.taxi_trip_events[:5]:
        validated = validate_kafka_message(payload, "taxi.trip.created")
        assert validated.trip_id == payload["trip_id"]
        assert validated.pickup_zone == payload["pickup_zone"]

    # Validate vehicle status events
    for payload in bundle.vehicle_status_events[:5]:
        validated = validate_kafka_message(payload, "vehicle.status")
        assert validated.vehicle_id == payload["vehicle_id"]

    # Validate driver status events
    for payload in bundle.driver_status_events[:5]:
        validated = validate_kafka_message(payload, "driver.status")
        assert validated.driver_id == payload["driver_id"]

    # Validate dispatch request events
    for payload in bundle.dispatch_request_events[:5]:
        validated = validate_kafka_message(payload, "dispatch.requested")
        assert validated.request_id == payload["request_id"]


# ---------------------------------------------------------------------------
# Tests: real TLC data download (requires network)
# ---------------------------------------------------------------------------


def test_load_tlc_sample_returns_real_rows():
    """Downloads a small sample from the real TLC cloudfront CDN."""
    sample_df = load_tlc_sample(sample_rows=5, seed=11)

    assert not sample_df.empty
    assert len(sample_df) <= 5

    expected_columns = {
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
    assert expected_columns.issubset(sample_df.columns)

    # No missing zone names
    assert sample_df["pickup_zone_name"].notna().all()
    assert sample_df["dropoff_zone_name"].notna().all()

    # Data quality
    assert (sample_df["trip_distance_miles"] > 0).all()
    assert (sample_df["fare_amount"] > 0).all()
    assert (sample_df["passenger_count"] >= 1).all()


def test_build_workflow1_events_from_real_rows():
    """Builds events from a small real TLC sample and verifies shapes."""
    sample_df = load_tlc_sample(sample_rows=5, seed=11)

    fleet_size = 50
    bundle = build_workflow1_events_from_tlc(
        sample_df, total_fleet_size=fleet_size, seed=11
    )

    assert len(bundle.taxi_trip_events) == len(sample_df)
    assert len(bundle.dispatch_request_events) == len(sample_df)
    assert len(bundle.vehicle_status_events) > 0
    assert len(bundle.driver_status_events) > 0

    # Vehicle/driver pool size should equal total_fleet_size
    assert len(bundle.vehicle_status_events) == fleet_size
    assert len(bundle.driver_status_events) == fleet_size


def test_load_tlc_sample_deterministic():
    """Same seed returns the same rows (sample is reproducible)."""
    df1 = load_tlc_sample(sample_rows=5, seed=42)
    df2 = load_tlc_sample(sample_rows=5, seed=42)

    # Same rows (by PULocationID + pickup time)
    keys1 = set(
        zip(
            df1["PULocationID"],
            df1["pickup_datetime"].astype(str),
        )
    )
    keys2 = set(
        zip(
            df2["PULocationID"],
            df2["pickup_datetime"].astype(str),
        )
    )
    assert keys1 == keys2


# ---------------------------------------------------------------------------
# Tests: message handler compatibility (requires DB fixture)
# ---------------------------------------------------------------------------


def test_tlc_eventbundle_compatible_with_message_handler(test_db_interface):
    """TLC-generated events are processed successfully by route_and_handle()."""
    from src.kafka_consumer.message_handler import route_and_handle

    df = _make_minimal_tlc_df(num_rows=3, seed=77)
    bundle = build_workflow1_events_from_tlc(df, total_fleet_size=15, seed=77)

    db = test_db_interface

    # Process vehicle status events
    for payload in bundle.vehicle_status_events:
        success = route_and_handle(payload["event_type"], payload, db)
        assert success, f"Vehicle status event failed: {payload['vehicle_id']}"

    # Process driver status events
    for payload in bundle.driver_status_events:
        success = route_and_handle(payload["event_type"], payload, db)
        assert success, f"Driver status event failed: {payload['driver_id']}"

    # Process trip events
    for payload in bundle.taxi_trip_events:
        success = route_and_handle(payload["event_type"], payload, db)
        assert success, f"Trip event failed: {payload['trip_id']}"

    # Process dispatch request events
    for payload in bundle.dispatch_request_events:
        success = route_and_handle(payload["event_type"], payload, db)
        assert success, f"Dispatch request event failed: {payload['request_id']}"

"""Integration tests for real external Todd Schneider data adapter."""

from src.real_data.todd_data_adapter import build_workflow1_events, load_todd_sample


def test_load_todd_sample_returns_real_rows():
    """Loads real rows from Todd repo and keeps expected normalized columns."""
    sample_df = load_todd_sample(sample_rows=5, seed=11)

    assert not sample_df.empty
    assert {"car_type", "date", "pickup_location_id", "trips", "zone"}.issubset(
        sample_df.columns
    )
    assert (sample_df["car_type"].str.lower() == "yellow").all()
    assert (sample_df["trips"] > 0).all()


def test_build_workflow1_events_from_real_rows():
    """Builds workflow 1 events from real Todd rows."""
    sample_df = load_todd_sample(sample_rows=5, seed=11)

    events = build_workflow1_events(
        todd_sample_df=sample_df,
        max_trips_per_row=2,
        max_driver_vehicle_pool=8,
        seed=11,
    )

    assert len(events.taxi_trip_events) > 0
    assert len(events.dispatch_request_events) > 0
    assert len(events.vehicle_status_events) == 8
    assert len(events.driver_status_events) == 8

    first_trip = events.taxi_trip_events[0]
    first_request = events.dispatch_request_events[0]

    assert first_trip["event_type"] == "taxi.trip.created"
    assert first_request["event_type"] == "dispatch.requested"
    assert first_trip["pickup_zone"]
    assert first_request["request_zone"]

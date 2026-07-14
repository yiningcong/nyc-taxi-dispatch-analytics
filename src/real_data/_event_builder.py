"""Event generation from cleaned TLC trip DataFrames.

Converts normalised trip rows into Kafka-compatible event payloads:
taxi.trip.created, dispatch.requested, vehicle.status, and driver.status.

The fleet is synthesised because the real TLC trip records contain no
vehicle or driver identifiers.  Vehicle counts are allocated to zones
in proportion to each zone's share of total trips, so high-demand zones
(Midtown) receive more vehicles than low-demand zones (residential areas).
This mirrors how a ride-hailing dispatch system positions supply to match
demand.
"""

from datetime import datetime, timezone

import pandas as pd

from src.real_data._constants import (
    _DRIVER_ID_PREFIX,
    _EVENT_DISPATCH_REQUESTED,
    _EVENT_DRIVER_STATUS,
    _EVENT_TAXI_TRIP_CREATED,
    _EVENT_VEHICLE_STATUS,
    _MAX_PASSENGER_COUNT,
    _MAX_URGENCY,
    _MIN_URGENCY,
    _VEHICLE_ID_PREFIX,
)


def _compute_zone_vehicle_allocation(
    trip_counts: dict[str, int],
    total_fleet_size: int,
) -> dict[str, int]:
    """Allocate a synthetic fleet to zones proportional to trip volume.

    Each zone receives at least 1 vehicle.  The remaining fleet is
    distributed according to each zone's share of total trips using
    the largest-remainder method, so the sum is guaranteed to equal
    *total_fleet_size* and high-demand zones get proportionally more
    supply.

    Args:
        trip_counts: Mapping of zone name to trip count.
        total_fleet_size: Total number of vehicles (and drivers) to
            allocate across all zones.

    Returns:
        Mapping of zone name to allocated vehicle count.
    """
    num_zones = len(trip_counts)
    if num_zones == 0:
        return {}

    total_trips = sum(trip_counts.values())

    # Every zone gets at least 1
    if total_fleet_size <= num_zones:
        # Not enough fleet for every zone; give 1 to the busiest zones
        sorted_zones = sorted(trip_counts, key=trip_counts.get, reverse=True)
        return {
            zone: (1 if i < total_fleet_size else 0)
            for i, zone in enumerate(sorted_zones)
        }

    # Step 1: give every zone a floor of 1
    allocation: dict[str, int] = {zone: 1 for zone in trip_counts}
    remaining = total_fleet_size - num_zones

    # Step 2: proportional allocation using largest-remainder method
    if total_trips > 0:
        fractions: list[tuple[float, float, str]] = []
        for zone, count in trip_counts.items():
            exact = remaining * count / total_trips
            floor = int(exact)
            allocation[zone] += floor
            fractions.append((exact - floor, exact, zone))

        # Distribute leftover seats to zones with largest fractional remainder
        leftover = remaining - sum(int(f[1]) for f in fractions)
        fractions.sort(key=lambda x: x[0], reverse=True)
        for i in range(leftover):
            zone = fractions[i][2]
            allocation[zone] += 1

    return allocation


def _generate_vehicle_driver_pools(
    zone_vehicle_counts: dict[str, int],
) -> tuple[list[str], list[str], list[str]]:
    """Generate deterministic vehicle and driver ID pools per zone.

    Each zone receives exactly the number of vehicles/drivers specified
    in *zone_vehicle_counts*, producing parallel ID lists and a companion
    zone list so downstream code knows which zone each asset belongs to.

    Args:
        zone_vehicle_counts: Mapping of zone name → number of
            vehicles/drivers to create for that zone.

    Returns:
        ``(vehicle_ids, driver_ids, vehicle_zones)`` — three parallel
        lists of equal length.  ``vehicle_zones[i]`` is the zone for
        ``vehicle_ids[i]`` and ``driver_ids[i]``.
    """
    from src.real_data.tlc_data_adapter import _sanitize_zone

    vehicle_ids: list[str] = []
    driver_ids: list[str] = []
    vehicle_zones: list[str] = []

    for zone, count in sorted(zone_vehicle_counts.items()):
        safe = _sanitize_zone(zone)
        for idx in range(count):
            vehicle_ids.append(f"{_VEHICLE_ID_PREFIX}{safe}-{idx:04d}")
            driver_ids.append(f"{_DRIVER_ID_PREFIX}{safe}-{idx:04d}")
            vehicle_zones.append(zone)

    return vehicle_ids, driver_ids, vehicle_zones


def _validate_dataframe_columns(
    df: pd.DataFrame,
    required: frozenset[str],
) -> None:
    """Validate that a DataFrame contains all required columns.

    Args:
        df: DataFrame to validate.
        required: Set of required column names.

    Raises:
        ValueError: If required columns are missing.
    """
    missing = required - set(df.columns)
    if missing:
        raise ValueError(
            f"tlc_trip_df is missing required columns: {missing}. "
            f"Use load_tlc_month() or load_tlc_sample() to produce a valid DataFrame."
        )


def _build_vehicle_driver_status_events(
    vehicle_ids: list[str],
    driver_ids: list[str],
    vehicle_zones: list[str],
) -> tuple[list[dict], list[dict]]:
    """Generate one vehicle.status and one driver.status event per pool member.

    Args:
        vehicle_ids: Ordered list of vehicle IDs.
        driver_ids: Ordered list of driver IDs (parallel to *vehicle_ids*).
        vehicle_zones: Ordered list of zone names (parallel to *vehicle_ids*).

    Returns:
        ``(vehicle_status_events, driver_status_events)`` tuple.
    """
    now = datetime.now(timezone.utc)
    vehicle_status_events: list[dict] = []
    driver_status_events: list[dict] = []

    for vid, did, zone in zip(vehicle_ids, driver_ids, vehicle_zones):
        vehicle_status_events.append(
            {
                "event_type": _EVENT_VEHICLE_STATUS,
                "vehicle_id": vid,
                "status": "available",
                "current_zone": zone,
                "available_at": now.isoformat(),
            }
        )
        driver_status_events.append(
            {
                "event_type": _EVENT_DRIVER_STATUS,
                "driver_id": did,
                "status": "available",
                "current_zone": zone,
            }
        )

    return vehicle_status_events, driver_status_events


def _build_trip_and_dispatch_events_from_rows(
    tlc_trip_df: pd.DataFrame,
    vehicle_ids: list[str],
    driver_ids: list[str],
    pool_size: int,
    seed: int,
) -> tuple[list[dict], list[dict]]:
    """Convert each row of the TLC DataFrame into trip and dispatch events.

    Args:
        tlc_trip_df: Cleaned TLC DataFrame.
        vehicle_ids: Vehicle ID pool.
        driver_ids: Driver ID pool.
        pool_size: Total number of vehicles/drivers.
        seed: Seed for driver assignment offset.

    Returns:
        ``(taxi_trip_events, dispatch_request_events)`` tuple.
    """
    from src.real_data.tlc_data_adapter import (
        _ensure_timestamp_utc,
        _make_request_id,
        _make_trip_id,
    )

    taxi_trip_events: list[dict] = []
    dispatch_request_events: list[dict] = []

    for row_idx, row in enumerate(tlc_trip_df.itertuples(index=False)):
        pickup_dt = _ensure_timestamp_utc(row.pickup_datetime)
        dropoff_dt = _ensure_timestamp_utc(row.dropoff_datetime)

        pickup_zone = str(row.pickup_zone_name)
        dropoff_zone = str(row.dropoff_zone_name)
        pu_loc_id = int(row.PULocationID)
        do_loc_id = int(row.DOLocationID)
        passenger_count = int(row.passenger_count)
        distance = round(float(row.trip_distance_miles), 2)
        fare = round(float(row.fare_amount), 2)
        tip = round(float(row.tip_amount), 2)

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
                "event_type": _EVENT_TAXI_TRIP_CREATED,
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
        urgency = round(
            min(
                _MAX_URGENCY,
                max(_MIN_URGENCY, passenger_count / _MAX_PASSENGER_COUNT),
            ),
            4,
        )

        dispatch_request_events.append(
            {
                "event_type": _EVENT_DISPATCH_REQUESTED,
                "request_id": request_id,
                "request_zone": pickup_zone,
                "request_time": pickup_dt.isoformat(),
                "expected_passenger_count": passenger_count,
                "urgency_score": urgency,
            }
        )

    return taxi_trip_events, dispatch_request_events

from __future__ import annotations

from typing import Dict, Tuple

EntityMapping = Dict[str, Tuple[str, str]]

READ_ENTITY_MAPPING: EntityMapping = {
    "TaxiTrip": ("ingestion", "raw_taxi_trips"),
    "VehicleProfile": ("ingestion", "raw_vehicles"),
    "DriverProfile": ("ingestion", "raw_drivers"),
    "DispatchZone": ("ingestion", "raw_dispatch_zones"),
    "DispatchDemandForecast": ("dispatch", "dispatch_demand_forecasts"),
    "DispatchRecommendation": ("dispatch", "dispatch_recommendations"),
    "DriverShiftAssignment": ("dispatch", "driver_shift_assignments"),
    "ZoneHotspot": ("dispatch", "zone_hotspots"),
    "TripSummary": ("dispatch", "trip_summaries"),
    "RideRequest": ("ingestion", "ride_requests"),
}

WRITE_ENTITY_MAPPING: EntityMapping = {
    "TaxiTrip": ("ingestion", "raw_taxi_trips"),
    "VehicleProfile": ("ingestion", "raw_vehicles"),
    "DriverProfile": ("ingestion", "raw_drivers"),
    "DispatchZone": ("ingestion", "raw_dispatch_zones"),
    "DispatchDemandForecast": ("dispatch", "dispatch_demand_forecasts"),
    "DispatchRecommendation": ("dispatch", "dispatch_recommendations"),
    "DriverShiftAssignment": ("dispatch", "driver_shift_assignments"),
    "ZoneHotspot": ("dispatch", "zone_hotspots"),
    "TripSummary": ("dispatch", "trip_summaries"),
    "RideRequest": ("ingestion", "ride_requests"),
}


def resolve_read_entity(entity_name: str) -> tuple[str, str]:
    """Resolve entity name to database schema and table for read operations.

    Args:
        entity_name: Logical entity name (e.g., 'TaxiTrip', 'DriverProfile').

    Returns:
        Tuple of (schema_name, table_name) for the entity.
    """
    if entity_name not in READ_ENTITY_MAPPING:
        raise ValueError(
            f"Unknown entity: {entity_name}. Must be one of {list(READ_ENTITY_MAPPING.keys())}"
        )
    return READ_ENTITY_MAPPING[entity_name]


def resolve_write_entity(entity_name: str) -> tuple[str, str]:
    """Resolve entity name to database schema and table for write operations.

    Args:
        entity_name: Logical entity name for output (e.g., 'DispatchRecommendation').

    Returns:
        Tuple of (schema_name, table_name) for the entity.
    """
    if entity_name not in WRITE_ENTITY_MAPPING:
        raise ValueError(
            f"Unknown output entity: {entity_name}. Must be one of {list(WRITE_ENTITY_MAPPING.keys())}"
        )
    return WRITE_ENTITY_MAPPING[entity_name]

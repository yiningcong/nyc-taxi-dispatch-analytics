"""NYC Taxi test fixtures based on https://github.com/toddwschneider/nyc-taxi-data.

Provides realistic sample data for testing dispatch analytics pipelines:
- Taxi trips with zones and timestamps
- Ride requests (synthetic dispatch requests)
- Driver profiles
- Vehicle profiles
- Dispatch zones
"""

from datetime import datetime, timedelta
from uuid import uuid4
import pandas as pd
import pytest


# ============================================================================
# NYC TAXI ZONES (Manhattan zones from official TLC data)
# ============================================================================

NYC_ZONES = [
    "Lower Manhattan",
    "Financial District",
    "Tribeca",
    "West Village",
    "East Village",
    "Midtown Downtown",
    "Midtown Midtown",
    "Midtown Uptown",
    "Upper West Side",
    "Upper East Side",
    "Harlem",
    "Astoria",
    "Long Island City",
    "Jamaica",
    "Flushing",
    "Forest Hills",
    "Brooklyn Heights",
    "Williamsburg",
    "Park Slope",
    "Coney Island",
]


# ============================================================================
# SAMPLE TAXI TRIPS (Workflow 1 & 2 test data)
# ============================================================================


@pytest.fixture
def sample_taxi_trip_data():
    """Generate realistic NYC taxi trip data based on TLC open data patterns.

    Columns match TaxiTrip ORM model:
    - trip_id: Unique identifier
    - vehicle_id: Medallion/license plate
    - driver_id: Driver license
    - pickup_zone: Zone code/name
    - dropoff_zone: Zone code/name
    - pickup_time: Pickup timestamp
    - dropoff_time: Dropoff timestamp
    - trip_distance: Distance in miles
    - fare_amount: Fare without tolls/tips
    - total_amount: Total including tolls/tips
    - is_deleted: Soft delete flag
    """
    base_time = datetime(2026, 6, 1, 10, 0, 0)

    return pd.DataFrame(
        {
            "trip_id": [str(uuid4()) for _ in range(10)],
            "vehicle_id": [
                "V001",
                "V002",
                "V001",
                "V003",
                "V002",
                "V001",
                "V004",
                "V002",
                "V005",
                "V001",
            ],
            "driver_id": [
                "D001",
                "D002",
                "D001",
                "D003",
                "D002",
                "D001",
                "D004",
                "D002",
                "D005",
                "D001",
            ],
            "pickup_zone": [
                "Lower Manhattan",
                "Midtown Midtown",
                "Financial District",
                "East Village",
                "Midtown Uptown",
                "Lower Manhattan",
                "Upper West Side",
                "Midtown Midtown",
                "Astoria",
                "Financial District",
            ],
            "dropoff_zone": [
                "Upper East Side",
                "Harlem",
                "Tribeca",
                "Midtown Downtown",
                "Upper East Side",
                "Upper West Side",
                "Harlem",
                "Upper East Side",
                "Long Island City",
                "Midtown Midtown",
            ],
            "pickup_time": [base_time + timedelta(minutes=i * 15) for i in range(10)],
            "dropoff_time": [
                base_time + timedelta(minutes=i * 15 + 12) for i in range(10)
            ],
            "trip_distance": [2.3, 1.8, 2.1, 3.5, 1.9, 2.7, 4.2, 2.2, 3.8, 1.6],
            "fare_amount": [
                11.50,
                10.00,
                11.00,
                15.50,
                9.50,
                12.00,
                18.50,
                11.50,
                16.50,
                9.00,
            ],
            "total_amount": [
                13.50,
                12.50,
                13.00,
                17.50,
                11.50,
                14.00,
                21.00,
                14.00,
                19.00,
                11.00,
            ],
            "is_deleted": [False] * 10,
        }
    )


@pytest.fixture
def sample_taxi_trip_with_nulls():
    """NYC taxi trips with nullable/missing fields (data quality testing)."""
    base_time = datetime(2026, 6, 1, 10, 0, 0)

    return pd.DataFrame(
        {
            "trip_id": [str(uuid4()) for _ in range(5)],
            "vehicle_id": ["V001", None, "V002", "V003", "V004"],  # One null
            "driver_id": ["D001", "D002", None, "D003", "D004"],  # One null
            "pickup_zone": [
                "Lower Manhattan",
                "Midtown Midtown",
                None,
                "East Village",
                "Midtown Uptown",
            ],  # One null
            "dropoff_zone": [
                "Upper East Side",
                "Harlem",
                "Tribeca",
                None,
                "Upper East Side",
            ],  # One null
            "pickup_time": [
                base_time,
                base_time + timedelta(hours=1),
                base_time + timedelta(hours=2),
                base_time + timedelta(hours=3),
                base_time + timedelta(hours=4),
            ],
            "dropoff_time": [
                base_time + timedelta(minutes=12),
                base_time + timedelta(hours=1, minutes=12),
                base_time + timedelta(hours=2, minutes=12),
                base_time + timedelta(hours=3, minutes=12),
                base_time + timedelta(hours=4, minutes=12),
            ],
            "trip_distance": [2.3, None, 2.1, 3.5, None],  # Missing values
            "fare_amount": [11.50, 10.00, None, 15.50, 9.50],
            "total_amount": [13.50, 12.50, 13.00, None, 11.50],
            "is_deleted": [False, False, False, True, False],  # One soft-deleted
        }
    )


@pytest.fixture
def sample_ride_requests_data():
    """Generate synthetic dispatch ride requests matching RideRequest ORM.

    Columns:
    - ride_request_id: Request identifier
    - zone: Pickup zone
    - requested_at: Request timestamp
    - desired_pickup_time: Passenger's preferred pickup
    - surge_multiplier: Current surge pricing
    - driver_matched: Whether driver was matched
    - is_deleted: Soft delete flag
    """
    base_time = datetime(2026, 6, 1, 10, 0, 0)

    return pd.DataFrame(
        {
            "ride_request_id": [str(uuid4()) for _ in range(8)],
            "zone": [
                "Lower Manhattan",
                "Midtown Midtown",
                "Financial District",
                "East Village",
                "Midtown Uptown",
                "Lower Manhattan",
                "Upper West Side",
                "Midtown Midtown",
            ],
            "requested_at": [base_time + timedelta(minutes=i * 20) for i in range(8)],
            "desired_pickup_time": [
                base_time + timedelta(minutes=i * 20 + 5) for i in range(8)
            ],
            "surge_multiplier": [1.0, 1.5, 1.2, 1.0, 1.8, 1.1, 2.0, 1.3],
            "driver_matched": [True, False, True, True, False, True, True, False],
            "is_deleted": [False] * 8,
        }
    )


@pytest.fixture
def sample_drivers_data():
    """Generate driver profiles matching DriverProfile ORM.

    Columns:
    - driver_id: Driver license/identifier
    - name: Driver name
    - phone: Contact number
    - active_status: Online/offline status
    - current_zone: Current operating zone
    - lifetime_trips: Total completed trips
    - rating: Average driver rating
    - is_deleted: Soft delete flag
    """
    return pd.DataFrame(
        {
            "driver_id": ["D001", "D002", "D003", "D004", "D005"],
            "name": [
                "Alice Johnson",
                "Bob Smith",
                "Carol White",
                "David Brown",
                "Emma Davis",
            ],
            "phone": ["555-0001", "555-0002", "555-0003", "555-0004", "555-0005"],
            "active_status": ["online", "offline", "online", "online", "offline"],
            "current_zone": [
                "Lower Manhattan",
                "Harlem",
                "Midtown Midtown",
                "Upper East Side",
                "Astoria",
            ],
            "lifetime_trips": [2534, 1876, 3421, 1245, 4056],
            "rating": [4.82, 4.91, 4.76, 4.88, 4.79],
            "is_deleted": [False] * 5,
        }
    )


@pytest.fixture
def sample_vehicles_data():
    """Generate vehicle profiles matching VehicleProfile ORM.

    Columns:
    - vehicle_id: License plate/medallion
    - make: Vehicle manufacturer
    - model: Vehicle model
    - model_year: Model year
    - license_type: Medallion type
    - seats: Passenger capacity
    - is_deleted: Soft delete flag
    """
    return pd.DataFrame(
        {
            "vehicle_id": ["V001", "V002", "V003", "V004", "V005"],
            "make": ["Toyota", "Nissan", "Hyundai", "Ford", "Toyota"],
            "model": ["Camry", "Altima", "Elantra", "Fusion", "Prius"],
            "model_year": [2022, 2021, 2023, 2022, 2024],
            "license_type": [
                "medallion",
                "medallion",
                "for-hire",
                "medallion",
                "for-hire",
            ],
            "seats": [4, 4, 4, 5, 4],
            "is_deleted": [False] * 5,
        }
    )


@pytest.fixture
def sample_dispatch_zones_data():
    """Generate dispatch zone reference data matching DispatchZone ORM.

    Columns:
    - zone_id: Zone identifier
    - zone_name: Official zone name
    - borough: NYC borough
    - service_area: Square miles
    - is_active: Whether zone is currently served
    - is_deleted: Soft delete flag
    """
    return pd.DataFrame(
        {
            "zone_id": [f"Z{i:03d}" for i in range(1, 6)],
            "zone_name": [
                "Lower Manhattan",
                "Midtown Midtown",
                "Upper East Side",
                "Harlem",
                "Long Island City",
            ],
            "borough": ["Manhattan", "Manhattan", "Manhattan", "Manhattan", "Queens"],
            "service_area": [2.5, 3.2, 2.8, 4.1, 1.9],
            "is_active": [True, True, True, True, True],
            "is_deleted": [False] * 5,
        }
    )


# ============================================================================
# SAMPLE KAFKA MESSAGE EVENTS (Workflow 1 - Real-time Ingestion)
# ============================================================================


@pytest.fixture
def sample_trip_created_event():
    """Valid taxi.trip.created Kafka event."""
    return {
        "event_type": "taxi.trip.created",
        "event_id": str(uuid4()),
        "timestamp": datetime(2026, 6, 1, 10, 15, 0).isoformat(),
        "trip_id": str(uuid4()),
        "vehicle_id": "V001",
        "driver_id": "D001",
        "pickup_zone": "Lower Manhattan",
        "dropoff_zone": "Upper East Side",
        "pickup_time": datetime(2026, 6, 1, 10, 10, 0).isoformat(),
        "dropoff_time": datetime(2026, 6, 1, 10, 22, 0).isoformat(),
        "trip_distance": 2.3,
        "fare_amount": 11.50,
        "total_amount": 13.50,
    }


@pytest.fixture
def sample_ride_request_event():
    """Valid ride.request.created Kafka event."""
    return {
        "event_type": "ride.request.created",
        "event_id": str(uuid4()),
        "timestamp": datetime(2026, 6, 1, 10, 20, 0).isoformat(),
        "ride_request_id": str(uuid4()),
        "zone": "Midtown Midtown",
        "requested_at": datetime(2026, 6, 1, 10, 20, 0).isoformat(),
        "desired_pickup_time": datetime(2026, 6, 1, 10, 25, 0).isoformat(),
        "surge_multiplier": 1.5,
        "driver_matched": False,
    }


@pytest.fixture
def sample_driver_status_event():
    """Valid driver.status.updated Kafka event."""
    return {
        "event_type": "driver.status.updated",
        "event_id": str(uuid4()),
        "timestamp": datetime(2026, 6, 1, 10, 30, 0).isoformat(),
        "driver_id": "D001",
        "status": "online",
        "current_zone": "Lower Manhattan",
        "latitude": 40.7128,
        "longitude": -74.0060,
    }


@pytest.fixture
def sample_vehicle_status_event():
    """Valid vehicle.status.updated Kafka event."""
    return {
        "event_type": "vehicle.status.updated",
        "event_id": str(uuid4()),
        "timestamp": datetime(2026, 6, 1, 10, 35, 0).isoformat(),
        "vehicle_id": "V001",
        "odometer_reading": 125430.2,
        "fuel_level": 85.5,
        "maintenance_status": "compliant",
    }


# ============================================================================
# PREPROCESSED/ENRICHED DATA (Workflow 2 - Batch Processing)
# ============================================================================


@pytest.fixture
def sample_demand_heatmap_output():
    """Sample output from demand_heatmap_pipeline.

    Represents hourly zone-level demand density for dispatch operations.
    """

    return pd.DataFrame(
        {
            "zone": [
                "Lower Manhattan",
                "Midtown Midtown",
                "Upper East Side",
                "Harlem",
                "Long Island City",
            ]
            * 2,
            "hour": [10, 10, 10, 10, 10, 11, 11, 11, 11, 11],
            "trip_count": [45, 78, 32, 18, 12, 52, 89, 38, 21, 14],
            "avg_fare": [
                13.50,
                11.20,
                15.30,
                9.80,
                14.10,
                12.80,
                10.90,
                14.50,
                9.20,
                13.95,
            ],
            "pickup_requests": [48, 82, 35, 20, 15, 55, 95, 40, 23, 18],
            "demand_intensity": [
                0.94,
                0.95,
                0.91,
                0.90,
                0.80,
                0.95,
                0.94,
                0.95,
                0.91,
                0.78,
            ],
        }
    )


@pytest.fixture
def sample_supply_demand_imbalance():
    """Sample output from supply_demand_imbalance_pipeline.

    Represents supply-demand gaps by zone and hour.
    """

    return pd.DataFrame(
        {
            "zone": [
                "Lower Manhattan",
                "Midtown Midtown",
                "Upper East Side",
                "Harlem",
                "Long Island City",
            ],
            "hour": [10, 10, 10, 10, 10],
            "available_drivers": [12, 28, 15, 5, 3],
            "pending_requests": [48, 82, 35, 20, 15],
            "imbalance_score": [4.0, 2.93, 2.33, 4.0, 5.0],
            "imbalance_type": [
                "shortage",
                "shortage",
                "shortage",
                "shortage",
                "critical_shortage",
            ],
            "surge_recommended": [True, True, True, True, True],
        }
    )


@pytest.fixture
def sample_driver_earnings_optimization():
    """Sample output from driver_earnings_optimization_pipeline.

    Represents driver earnings potential ranking for shift optimization.
    """
    return pd.DataFrame(
        {
            "driver_id": ["D001", "D002", "D003", "D004", "D005"],
            "zone": [
                "Lower Manhattan",
                "Midtown Midtown",
                "Upper East Side",
                "Harlem",
                "Long Island City",
            ],
            "hour": [10, 10, 10, 10, 10],
            "expected_hourly_earnings": [45.50, 52.30, 38.20, 28.60, 35.80],
            "trip_frequency_estimate": [5, 6, 4, 3, 4],
            "avg_fare_estimate": [9.10, 8.72, 9.55, 9.53, 8.95],
            "ranking": [2, 1, 3, 5, 4],
        }
    )


# ============================================================================
# EDGE CASE / ERROR SCENARIO DATA
# ============================================================================


@pytest.fixture
def malformed_kafka_event():
    """Malformed Kafka event (missing required fields)."""
    return {
        "event_type": "taxi.trip.created",
        "event_id": str(uuid4()),
        # Missing: timestamp, trip_id, vehicle_id, etc.
    }


@pytest.fixture
def invalid_trip_data():
    """Invalid trip data (negative distance, future dates, etc.)."""
    base_time = datetime(2026, 6, 1, 10, 0, 0)

    return pd.DataFrame(
        {
            "trip_id": [str(uuid4()) for _ in range(3)],
            "vehicle_id": ["V001", "V002", "V003"],
            "driver_id": ["D001", "D002", "D003"],
            "pickup_zone": ["Lower Manhattan", "Midtown Midtown", "Invalid Zone"],
            "dropoff_zone": ["Upper East Side", "Harlem", "Unknown"],
            "pickup_time": [
                base_time,
                base_time + timedelta(hours=1),
                base_time - timedelta(hours=48),
            ],
            "dropoff_time": [
                base_time - timedelta(minutes=5),
                base_time + timedelta(hours=1, minutes=12),
                base_time - timedelta(hours=47, minutes=50),
            ],
            "trip_distance": [-0.5, 0.0, 25.8],  # Negative and invalid distances
            "fare_amount": [-5.00, 0.00, 125.50],  # Negative and excessive fares
            "total_amount": [-3.50, 0.50, 150.00],
            "is_deleted": [False, True, False],
        }
    )


@pytest.fixture
def empty_dataframe():
    """Empty DataFrame for testing edge cases."""
    return pd.DataFrame(
        {
            "trip_id": [],
            "vehicle_id": [],
            "driver_id": [],
            "pickup_zone": [],
            "dropoff_zone": [],
            "pickup_time": [],
            "dropoff_time": [],
            "trip_distance": [],
            "fare_amount": [],
            "total_amount": [],
            "is_deleted": [],
        }
    )


# ============================================================================
# UTILITY FIXTURES
# ============================================================================


@pytest.fixture
def base_timestamp():
    """Base timestamp for all test data."""
    return datetime(2026, 6, 1, 10, 0, 0)

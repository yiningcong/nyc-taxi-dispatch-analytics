"""Preprocessing layer - data transformation and normalization for dispatch analytics.

Converts raw data into normalized format suitable for dispatch optimization
without introducing business-specific logic.

This is the second layer: Raw Data → Preprocessing → Dispatch Analytics
"""

import pandas as pd

from src.utils.io_and_cli import run_with_io
from src.preprocessing.quality import DataQualityValidator
from src.utils.logging import logger


@run_with_io(
    input_table_mapping={
        "raw_trips": "TaxiTrip",
    },
    output_table_name="TripSummary",
)
def preprocess_trips_pipeline(
    raw_trips: pd.DataFrame,
    **params,
) -> pd.DataFrame:
    """Transform raw trip data into normalized preprocessing format.

    Pre-processing Layer responsibilities:
    1. Data Transformation - Convert to normalized format
    2. Data Quality Checks - Apply semantic/structural validation
    3. Flag non-compliant data - Store in DLQ for review

    This layer does NOT apply business logic. That's the dispatch analytics layer's job.

    Args:
        raw_trips: Raw trip data from ingestion layer
        **params: Additional parameters

    Returns:
        DataFrame with preprocessed trips (normalized, validated)

    Output columns (TripSummary schema):
    - summary_id: Unique summary identifier
    - trip_id: Trip identifier
    - zone_id: Pickup zone identifier
    - trip_distance_miles: Trip distance
    - trip_duration_minutes: Duration from pickup/dropoff timestamps
    - fare_amount: Fare amount
    - tip_amount: Tip amount
    - driver_earnings: Derived fare+tip proxy metric
    - total_revenue: Derived fare+tip metric
    - efficiency_score: Revenue per mile proxy
    """
    logger.info(
        "Starting trip preprocessing pipeline",
        extra={"extra_fields": {"input_count": len(raw_trips)}},
    )

    # Apply quality validation
    valid_trips, quality_issues = DataQualityValidator.validate_taxi_trips(raw_trips)

    # Normalize fields
    valid_trips = valid_trips.copy()
    for column in ["pickup_zone", "dropoff_zone"]:
        if column in valid_trips.columns:
            valid_trips[column] = valid_trips[column].str.lower().str.strip()

    if (
        "pickup_datetime" in valid_trips.columns
        and "dropoff_datetime" in valid_trips.columns
    ):
        pickup_dt = pd.to_datetime(valid_trips["pickup_datetime"], errors="coerce")
        dropoff_dt = pd.to_datetime(valid_trips["dropoff_datetime"], errors="coerce")
        duration_minutes = (dropoff_dt - pickup_dt).dt.total_seconds().div(60)
        valid_trips["trip_duration_minutes"] = duration_minutes.clip(lower=0)
    else:
        valid_trips["trip_duration_minutes"] = None

    valid_trips["zone_id"] = valid_trips.get("pickup_zone", None)
    valid_trips["total_revenue"] = pd.to_numeric(
        valid_trips.get("fare_amount"), errors="coerce"
    ).fillna(0) + pd.to_numeric(valid_trips.get("tip_amount"), errors="coerce").fillna(
        0
    )
    valid_trips["driver_earnings"] = valid_trips["total_revenue"]
    valid_trips["efficiency_score"] = (
        valid_trips["total_revenue"]
        / pd.to_numeric(
            valid_trips.get("trip_distance_miles"), errors="coerce"
        ).replace(0, pd.NA)
    ).fillna(0)
    valid_trips["summary_id"] = (
        valid_trips["trip_id"].astype(str).map(lambda x: f"sum-{x}")
    )

    logger.info(
        f"Trip preprocessing complete: {len(valid_trips)} valid records",
        extra={
            "extra_fields": {
                "valid_count": len(valid_trips),
                "issues_flagged": len(quality_issues),
            }
        },
    )

    output_columns = [
        "summary_id",
        "trip_id",
        "zone_id",
        "trip_distance_miles",
        "trip_duration_minutes",
        "fare_amount",
        "tip_amount",
        "driver_earnings",
        "total_revenue",
        "efficiency_score",
    ]
    for column in output_columns:
        if column not in valid_trips.columns:
            valid_trips[column] = None

    return valid_trips[output_columns].drop_duplicates(subset=["trip_id"])


@run_with_io(
    input_table_mapping={
        "dispatch_requests": "RideRequest",
    },
    output_table_name="DispatchRecommendation",
)
def preprocess_dispatch_requests_pipeline(
    dispatch_requests: pd.DataFrame,
    **params,
) -> pd.DataFrame:
    """Transform raw dispatch request data into normalized preprocessing format.

    Pre-processing Layer responsibilities:
    1. Data Transformation - Normalize fields, dates, values
    2. Data Quality Checks - Apply validation rules
    3. Flag non-compliant data - Store in DLQ for review

    Args:
        dispatch_requests: Raw dispatch requests from ingestion layer
        **params: Additional parameters

    Returns:
        DataFrame with preprocessed dispatch requests

    Output columns (DispatchRecommendation schema):
    - recommendation_id: Unique recommendation key
    - zone_id: Request zone
    - recommended_vehicle_id: Placeholder vehicle id for downstream assignment
    - recommended_driver_id: Placeholder driver id for downstream assignment
    - recommendation_type: Recommendation category
    - priority_score: Derived from urgency_score
    - expected_wait_reduction_minutes: Derived proxy
    - expected_driver_earnings_delta: Derived proxy
    - status: Recommendation status
    - recommendation_window_start: Request time
    - recommendation_window_end: Request time + 30 minutes
    """
    logger.info(
        "Starting dispatch request preprocessing pipeline",
        extra={"extra_fields": {"input_count": len(dispatch_requests)}},
    )

    # Apply quality validation
    valid_requests, quality_issues = DataQualityValidator.validate_dispatch_requests(
        dispatch_requests
    )

    # Normalize fields
    valid_requests = valid_requests.copy()

    # Ensure request_time is datetime
    if "request_time" in valid_requests.columns:
        valid_requests["request_time"] = pd.to_datetime(valid_requests["request_time"])

    if "urgency_score" in valid_requests.columns:
        valid_requests["urgency_score"] = pd.to_numeric(valid_requests["urgency_score"])

    valid_requests["recommendation_id"] = (
        valid_requests["request_id"].astype(str).map(lambda x: f"rec-{x}")
    )
    valid_requests["zone_id"] = valid_requests.get("request_zone", None)
    valid_requests["recommended_vehicle_id"] = "veh-pending"
    valid_requests["recommended_driver_id"] = "drv-pending"
    valid_requests["recommendation_type"] = "preprocess_dispatch_request"
    valid_requests["priority_score"] = pd.to_numeric(
        valid_requests.get("urgency_score"), errors="coerce"
    ).fillna(0.5)
    valid_requests["expected_wait_reduction_minutes"] = (
        valid_requests["priority_score"] * 5
    ).round(2)
    valid_requests["expected_driver_earnings_delta"] = (
        valid_requests["priority_score"] * 3
    ).round(2)
    valid_requests["status"] = "generated"
    valid_requests["recommendation_window_start"] = valid_requests.get("request_time")
    valid_requests["recommendation_window_end"] = pd.to_datetime(
        valid_requests.get("request_time"), errors="coerce"
    ) + pd.Timedelta(minutes=30)

    logger.info(
        f"Dispatch request preprocessing complete: {len(valid_requests)} valid records",
        extra={
            "extra_fields": {
                "valid_count": len(valid_requests),
                "issues_flagged": len(quality_issues),
            }
        },
    )

    output_columns = [
        "recommendation_id",
        "zone_id",
        "recommended_vehicle_id",
        "recommended_driver_id",
        "recommendation_type",
        "priority_score",
        "expected_wait_reduction_minutes",
        "expected_driver_earnings_delta",
        "status",
        "recommendation_window_start",
        "recommendation_window_end",
    ]
    for column in output_columns:
        if column not in valid_requests.columns:
            valid_requests[column] = None

    return valid_requests[output_columns].drop_duplicates(subset=["recommendation_id"])

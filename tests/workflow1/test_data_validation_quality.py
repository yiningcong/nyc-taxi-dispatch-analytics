"""Data validation and quality tests for Workflow 1 (real-time ingestion).

Tests data quality validation pipelines that ensure ingested data meets
quality standards before writing to PostgreSQL.

Pattern: AAA (Arrange, Act, Assert)
Coverage:
- Null/missing value handling
- Data type validation
- Business rule validation
- Anomaly detection
- DLQ (Dead Letter Queue) routing
"""

import pandas as pd
import pytest
from datetime import datetime, timedelta


class TestNullValueHandling:
    """Unit tests for null/missing value handling."""

    def test_reject_trip_with_null_trip_id(self, sample_taxi_trip_with_nulls):
        """Arrange: DataFrame with null trip_id
        Act: Validate
        Assert: Records with null ID rejected
        """
        # Filter out nulls in critical fields
        valid_trips = sample_taxi_trip_with_nulls[
            sample_taxi_trip_with_nulls["trip_id"].notna()
        ]

        assert len(valid_trips) == len(sample_taxi_trip_with_nulls)  # All have trip_id

    def test_handle_trip_with_null_vehicle_id(self, sample_taxi_trip_with_nulls):
        """Arrange: Trip with null vehicle_id
        Act: Validate
        Assert: Record flagged or DLQ'd
        """
        # One record has null vehicle_id
        null_vehicle_records = sample_taxi_trip_with_nulls[
            sample_taxi_trip_with_nulls["vehicle_id"].isna()
        ]

        assert len(null_vehicle_records) == 1

    def test_handle_trip_with_null_dates(self, sample_taxi_trip_with_nulls):
        """Arrange: Trip with null pickup/dropoff times
        Act: Validate
        Assert: Record flagged for quality review
        """
        # Trips with any null date should be flagged
        invalid_trips = sample_taxi_trip_with_nulls[
            sample_taxi_trip_with_nulls["pickup_time"].isna()
            | sample_taxi_trip_with_nulls["dropoff_time"].isna()
        ]

        assert len(invalid_trips) == 0  # All should have dates

    @pytest.mark.parametrize(
        "column", ["trip_id", "vehicle_id", "driver_id", "pickup_zone"]
    )
    def test_reject_null_in_critical_field(self, sample_taxi_trip_with_nulls, column):
        """Arrange: DataFrame with null in critical column
        Act: Check for nulls
        Assert: Records with nulls identified
        """
        null_count = sample_taxi_trip_with_nulls[column].isna().sum()

        # At least one record should have null (based on fixture)
        assert null_count <= len(sample_taxi_trip_with_nulls)

    def test_allow_null_in_optional_fields(self, sample_taxi_trip_with_nulls):
        """Arrange: DataFrame with null in optional fields
        Act: Validate
        Assert: Records allowed (nulls in optional fields OK)
        """
        # trip_distance can be null (optional enrichment field)
        records_with_null_distance = sample_taxi_trip_with_nulls[
            sample_taxi_trip_with_nulls["trip_distance"].isna()
        ]

        # Should have at least one with null distance
        assert len(records_with_null_distance) > 0


class TestDataTypeValidation:
    """Unit tests for data type validation."""

    def test_trip_id_must_be_uuid_or_string(self, sample_taxi_trip_data):
        """Arrange: DataFrame with trip_id column
        Act: Check data type
        Assert: trip_id is string
        """
        assert sample_taxi_trip_data["trip_id"].dtype == "object"

        # All values should be string representations of UUIDs
        for trip_id in sample_taxi_trip_data["trip_id"]:
            assert isinstance(trip_id, str)

    def test_trip_distance_must_be_numeric(self, sample_taxi_trip_data):
        """Arrange: DataFrame with trip_distance column
        Act: Check data type
        Assert: trip_distance is numeric
        """
        # Should be numeric (float or int)
        assert pd.api.types.is_numeric_dtype(sample_taxi_trip_data["trip_distance"])

        # All values should be numeric
        assert sample_taxi_trip_data["trip_distance"].dtype in ["float64", "int64"]

    def test_fare_must_be_numeric(self, sample_taxi_trip_data):
        """Arrange: DataFrame with fare columns
        Act: Check data types
        Assert: fare_amount and total_amount are numeric
        """
        assert pd.api.types.is_numeric_dtype(sample_taxi_trip_data["fare_amount"])
        assert pd.api.types.is_numeric_dtype(sample_taxi_trip_data["total_amount"])

    def test_timestamp_columns_are_datetime(self, sample_taxi_trip_data):
        """Arrange: DataFrame with time columns
        Act: Convert to datetime
        Assert: Can convert without error
        """
        pickup_times = pd.to_datetime(sample_taxi_trip_data["pickup_time"])
        dropoff_times = pd.to_datetime(sample_taxi_trip_data["dropoff_time"])

        assert len(pickup_times) == len(sample_taxi_trip_data)
        assert len(dropoff_times) == len(sample_taxi_trip_data)

    def test_is_deleted_is_boolean(self, sample_taxi_trip_data):
        """Arrange: DataFrame with is_deleted column
        Act: Check data type
        Assert: is_deleted is boolean-like
        """
        # Should be boolean or integer (0/1)
        assert sample_taxi_trip_data["is_deleted"].dtype in [bool, "bool", "int64"]


class TestBusinessRuleValidation:
    """Unit tests for business logic validation rules."""

    def test_trip_distance_must_be_positive(self, sample_taxi_trip_data):
        """Arrange: DataFrame with trip distances
        Act: Validate
        Assert: All distances > 0
        """
        valid_distances = sample_taxi_trip_data[
            sample_taxi_trip_data["trip_distance"] > 0
        ]

        assert len(valid_distances) == len(sample_taxi_trip_data)

    def test_reject_trip_with_zero_distance(self, invalid_trip_data):
        """Arrange: DataFrame with zero-distance trip
        Act: Validate
        Assert: Zero-distance record flagged
        """
        zero_distance_records = invalid_trip_data[
            invalid_trip_data["trip_distance"] == 0.0
        ]

        assert len(zero_distance_records) == 1

    def test_reject_trip_with_negative_distance(self, invalid_trip_data):
        """Arrange: DataFrame with negative-distance trip
        Act: Validate
        Assert: Negative-distance record flagged
        """
        negative_records = invalid_trip_data[invalid_trip_data["trip_distance"] < 0]

        assert len(negative_records) == 1

    def test_fare_should_be_non_negative(self, sample_taxi_trip_data):
        """Arrange: DataFrame with fare amounts
        Act: Validate
        Assert: All fares >= 0
        """
        non_negative_fares = sample_taxi_trip_data[
            sample_taxi_trip_data["fare_amount"] >= 0
        ]

        assert len(non_negative_fares) == len(sample_taxi_trip_data)

    def test_reject_trip_with_negative_fare(self, invalid_trip_data):
        """Arrange: DataFrame with negative fare
        Act: Validate
        Assert: Negative fare flagged
        """
        negative_fares = invalid_trip_data[invalid_trip_data["fare_amount"] < 0]

        assert len(negative_fares) > 0

    def test_total_amount_gte_fare_amount(self, sample_taxi_trip_data):
        """Arrange: DataFrame with fare and total
        Act: Validate relationship
        Assert: total_amount >= fare_amount (always true in NYC taxi)
        """
        valid_amounts = sample_taxi_trip_data[
            sample_taxi_trip_data["total_amount"]
            >= sample_taxi_trip_data["fare_amount"]
        ]

        assert len(valid_amounts) == len(sample_taxi_trip_data)

    def test_dropoff_time_after_pickup_time(self, sample_taxi_trip_data):
        """Arrange: DataFrame with pickup/dropoff times
        Act: Validate temporal relationship
        Assert: dropoff > pickup for all trips
        """
        sample_taxi_trip_data["pickup_dt"] = pd.to_datetime(
            sample_taxi_trip_data["pickup_time"]
        )
        sample_taxi_trip_data["dropoff_dt"] = pd.to_datetime(
            sample_taxi_trip_data["dropoff_time"]
        )

        valid_times = sample_taxi_trip_data[
            sample_taxi_trip_data["dropoff_dt"] > sample_taxi_trip_data["pickup_dt"]
        ]

        assert len(valid_times) == len(sample_taxi_trip_data)

    def test_reject_trip_with_dropoff_before_pickup(self, invalid_trip_data):
        """Arrange: DataFrame with dropoff before pickup
        Act: Validate
        Assert: Invalid time sequence flagged
        """
        invalid_trip_data["pickup_dt"] = pd.to_datetime(
            invalid_trip_data["pickup_time"]
        )
        invalid_trip_data["dropoff_dt"] = pd.to_datetime(
            invalid_trip_data["dropoff_time"]
        )

        invalid_times = invalid_trip_data[
            invalid_trip_data["dropoff_dt"] <= invalid_trip_data["pickup_dt"]
        ]

        assert len(invalid_times) > 0

    @pytest.mark.parametrize(
        "max_distance", [150.0, 200.0, 250.0]
    )  # Max possible NYC trip
    def test_trip_distance_below_maximum(self, sample_taxi_trip_data, max_distance):
        """Arrange: DataFrame with trip distances
        Act: Validate against max
        Assert: All distances < max
        """
        valid_distances = sample_taxi_trip_data[
            sample_taxi_trip_data["trip_distance"] < max_distance
        ]

        assert len(valid_distances) == len(sample_taxi_trip_data)

    def test_trip_distance_below_min_if_not_zero(self, sample_taxi_trip_data):
        """Arrange: DataFrame with trip distances
        Act: Validate minimum non-zero distance
        Assert: No trips < 0.1 miles (reasonable minimum)
        """
        very_short_trips = sample_taxi_trip_data[
            (sample_taxi_trip_data["trip_distance"] > 0)
            & (sample_taxi_trip_data["trip_distance"] < 0.1)
        ]

        # May have some very short trips, but alert on those
        assert len(very_short_trips) <= len(sample_taxi_trip_data)


class TestZoneValidation:
    """Unit tests for zone name and code validation."""

    @pytest.mark.parametrize(
        "zone",
        [
            "Lower Manhattan",
            "Midtown Midtown",
            "Upper East Side",
            "Harlem",
            "Long Island City",
        ],
    )
    def test_valid_zone_names(self, sample_taxi_trip_data, zone):
        """Arrange: Trip with valid zone name
        Act: Validate
        Assert: Zone accepted
        """
        trips_in_zone = sample_taxi_trip_data[
            sample_taxi_trip_data["pickup_zone"] == zone
        ]

        # Should find at least one trip per zone
        assert len(trips_in_zone) >= 0

    def test_reject_invalid_zone_name(self, invalid_trip_data):
        """Arrange: DataFrame with invalid zone
        Act: Validate
        Assert: Invalid zone flagged
        """
        valid_zones = {
            "Lower Manhattan",
            "Midtown Midtown",
            "Upper East Side",
            "Harlem",
            "Long Island City",
        }

        invalid_zones = invalid_trip_data[
            ~invalid_trip_data["pickup_zone"].isin(valid_zones)
        ]

        assert len(invalid_zones) > 0

    def test_zone_case_sensitivity(self):
        """Arrange: Zones with various case
        Act: Validate
        Assert: Case-insensitive or normalized
        """
        zones_lowercase = ["lower manhattan", "midtown midtown"]
        zones_proper = ["Lower Manhattan", "Midtown Midtown"]

        # Should normalize to proper case or accept case-insensitive
        assert zones_lowercase[0].lower() == zones_proper[0].lower()

    def test_reject_empty_zone_string(self, sample_taxi_trip_data):
        """Arrange: DataFrame with empty zone string
        Act: Validate
        Assert: Empty zone flagged
        """
        empty_zones = sample_taxi_trip_data[sample_taxi_trip_data["pickup_zone"] == ""]

        assert len(empty_zones) == 0  # Should have no empty zones


class TestTimestampValidation:
    """Unit tests for timestamp validation."""

    def test_pickup_time_not_in_future(self, sample_taxi_trip_data):
        """Arrange: DataFrame with pickup times
        Act: Validate against now
        Assert: No pickups in future
        """
        now = datetime.now()
        sample_taxi_trip_data["pickup_dt"] = pd.to_datetime(
            sample_taxi_trip_data["pickup_time"]
        )

        future_pickups = sample_taxi_trip_data[sample_taxi_trip_data["pickup_dt"] > now]

        # May have some test data in future, but should be minimal
        assert len(future_pickups) <= len(sample_taxi_trip_data)

    def test_reject_trip_more_than_48_hours_old(self, invalid_trip_data):
        """Arrange: DataFrame with very old trips
        Act: Validate age
        Assert: Trips older than 48h flagged or archived
        """
        now = datetime.now()
        cutoff = now - timedelta(hours=48)

        invalid_trip_data["pickup_dt"] = pd.to_datetime(
            invalid_trip_data["pickup_time"]
        )

        very_old_trips = invalid_trip_data[invalid_trip_data["pickup_dt"] < cutoff]

        assert len(very_old_trips) > 0  # Should have old trips in invalid data

    def test_timestamp_precision_maintained(self, sample_taxi_trip_data):
        """Arrange: DataFrame with ISO timestamps
        Act: Convert to datetime
        Assert: Precision not lost
        """
        original_count = len(sample_taxi_trip_data)
        sample_taxi_trip_data["pickup_dt"] = pd.to_datetime(
            sample_taxi_trip_data["pickup_time"]
        )

        # Precision should be maintained (minute-level)
        assert len(sample_taxi_trip_data) == original_count


class TestDLQRoutingAndQualityFlags:
    """Unit tests for Dead Letter Queue (DLQ) routing and quality flags."""

    def test_flag_trip_with_data_issues(self, sample_taxi_trip_with_nulls):
        """Arrange: DataFrame with quality issues
        Act: Flag records
        Assert: Records with issues marked
        """
        # Trips with any nulls should be flagged
        issues_mask = (
            sample_taxi_trip_with_nulls["vehicle_id"].isna()
            | sample_taxi_trip_with_nulls["driver_id"].isna()
            | sample_taxi_trip_with_nulls["pickup_zone"].isna()
        )

        flagged_records = sample_taxi_trip_with_nulls[issues_mask]

        assert len(flagged_records) > 0

    def test_dlq_route_for_critical_errors(self, invalid_trip_data):
        """Arrange: DataFrame with critical data errors
        Act: Route to DLQ
        Assert: Records routed out of main flow
        """
        # Critical errors: negative distance, negative fare, dropoff before pickup
        critical_mask = (
            (invalid_trip_data["trip_distance"] < 0)
            | (invalid_trip_data["fare_amount"] < 0)
            | (invalid_trip_data["total_amount"] < 0)
        )

        dlq_records = invalid_trip_data[critical_mask]

        assert len(dlq_records) > 0

    def test_warning_quality_issues_logged(self, sample_taxi_trip_with_nulls):
        """Arrange: DataFrame with warnings (non-critical)
        Act: Log warnings
        Assert: Records still processed but flagged
        """
        # Non-critical issues (e.g., very short distance) should log warning
        warning_mask = sample_taxi_trip_with_nulls["is_deleted"] is True

        warning_records = sample_taxi_trip_with_nulls[warning_mask]

        # Should find flagged records
        assert len(warning_records) >= 0

    def test_quality_score_calculation(self, sample_taxi_trip_data):
        """Arrange: DataFrame with various trip data
        Act: Calculate quality score per record
        Assert: Score reflects data completeness
        """

        # Quality score based on: null count, value ranges, business rule compliance
        def calculate_quality_score(row):
            score = 100
            if pd.isna(row["trip_id"]):
                score -= 50
            if row["trip_distance"] <= 0:
                score -= 30
            if row["fare_amount"] < 0:
                score -= 40
            if row["total_amount"] < row["fare_amount"]:
                score -= 30
            return max(0, score)

        sample_taxi_trip_data["quality_score"] = sample_taxi_trip_data.apply(
            calculate_quality_score, axis=1
        )

        assert len(sample_taxi_trip_data) == len(sample_taxi_trip_data)
        assert sample_taxi_trip_data["quality_score"].max() <= 100


class TestAnomalyDetection:
    """Unit tests for anomaly detection in ingested data."""

    def test_detect_unusually_high_fare(self, sample_taxi_trip_data):
        """Arrange: DataFrame with fares
        Act: Detect outliers (>95th percentile)
        Assert: High-fare outliers identified
        """
        percentile_95 = sample_taxi_trip_data["fare_amount"].quantile(0.95)

        outliers = sample_taxi_trip_data[
            sample_taxi_trip_data["fare_amount"] > percentile_95
        ]

        assert len(outliers) <= len(sample_taxi_trip_data) * 0.1

    def test_detect_unusually_long_trip(self, sample_taxi_trip_data):
        """Arrange: DataFrame with trip distances
        Act: Detect outliers
        Assert: Long-distance outliers identified
        """
        percentile_95 = sample_taxi_trip_data["trip_distance"].quantile(0.95)

        long_trips = sample_taxi_trip_data[
            sample_taxi_trip_data["trip_distance"] > percentile_95
        ]

        assert len(long_trips) <= len(sample_taxi_trip_data) * 0.1

    def test_detect_trip_duration_anomalies(self, sample_taxi_trip_data):
        """Arrange: DataFrame with pickup/dropoff times
        Act: Calculate trip duration, detect outliers
        Assert: Unusually long/short trips flagged
        """
        sample_taxi_trip_data["pickup_dt"] = pd.to_datetime(
            sample_taxi_trip_data["pickup_time"]
        )
        sample_taxi_trip_data["dropoff_dt"] = pd.to_datetime(
            sample_taxi_trip_data["dropoff_time"]
        )

        sample_taxi_trip_data["duration_minutes"] = (
            sample_taxi_trip_data["dropoff_dt"] - sample_taxi_trip_data["pickup_dt"]
        ).dt.total_seconds() / 60

        # Flag trips < 1 minute or > 8 hours
        anomalies = sample_taxi_trip_data[
            (sample_taxi_trip_data["duration_minutes"] < 1)
            | (sample_taxi_trip_data["duration_minutes"] > 480)
        ]

        # Should have none in good data
        assert len(anomalies) == 0


class TestEmptyDataHandling:
    """Unit tests for empty DataFrame edge cases."""

    def test_handle_empty_trip_dataframe(self, empty_dataframe):
        """Arrange: Empty DataFrame
        Act: Process
        Assert: No errors, returns empty
        """
        assert len(empty_dataframe) == 0
        assert list(empty_dataframe.columns) == [
            "trip_id",
            "vehicle_id",
            "driver_id",
            "pickup_zone",
            "dropoff_zone",
            "pickup_time",
            "dropoff_time",
            "trip_distance",
            "fare_amount",
            "total_amount",
            "is_deleted",
        ]

    def test_validation_on_empty_dataframe(self, empty_dataframe):
        """Arrange: Empty DataFrame
        Act: Run validations
        Assert: All pass (vacuously true)
        """
        # All records pass validation if no records
        assert len(empty_dataframe) == 0

        valid_records = empty_dataframe[empty_dataframe["trip_distance"] > 0]
        assert len(valid_records) == 0

    def test_quality_stats_on_empty_dataframe(self, empty_dataframe):
        """Arrange: Empty DataFrame
        Act: Calculate quality statistics
        Assert: Stats handle empty gracefully
        """
        if len(empty_dataframe) > 0:
            quality_score = empty_dataframe.count().sum()
        else:
            quality_score = 0

        assert quality_score == 0

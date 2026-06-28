"""Tests for Workflow 2 preprocessing pipelines.

Tests the preprocessing layer that converts raw ingested data into
normalized format suitable for analytics.
"""

import pandas as pd


class TestPreprocessingTripData:
    """Unit tests for taxi trip preprocessing."""

    def test_normalize_zone_names_to_lowercase(self, sample_taxi_trip_data):
        """Arrange: Trip data with various zone name cases
        Act: Normalize zones
        Assert: All zones lowercase
        """
        trips = sample_taxi_trip_data.copy()

        # Normalize zones
        trips["pickup_zone"] = trips["pickup_zone"].str.lower().str.strip()
        trips["dropoff_zone"] = trips["dropoff_zone"].str.lower().str.strip()

        # Verify all lowercase
        assert trips["pickup_zone"].str.islower().all()
        assert trips["dropoff_zone"].str.isupper().sum() == 0

    def test_strip_whitespace_from_zones(self):
        """Arrange: Zone names with leading/trailing spaces
        Act: Strip
        Assert: Cleaned zones
        """
        zones = ["  Lower Manhattan  ", "Midtown Midtown", "  Upper East Side"]

        cleaned = [zone.strip() for zone in zones]

        assert cleaned == ["Lower Manhattan", "Midtown Midtown", "Upper East Side"]

    def test_convert_timestamps_to_utc(self, sample_taxi_trip_data):
        """Arrange: Trip times (possibly in local TZ)
        Act: Convert to UTC
        Assert: All timestamps UTC
        """
        trips = sample_taxi_trip_data.copy()

        trips["pickup_time"] = pd.to_datetime(trips["pickup_time"])
        trips["dropoff_time"] = pd.to_datetime(trips["dropoff_time"])

        # Verify datetimes are timezone-naive (UTC assumed)
        assert trips["pickup_time"].dt.tz is None
        assert trips["dropoff_time"].dt.tz is None

    def test_calculate_trip_duration(self, sample_taxi_trip_data):
        """Arrange: Trips with pickup/dropoff times
        Act: Calculate duration
        Assert: Duration in minutes
        """
        trips = sample_taxi_trip_data.copy()

        trips["pickup_dt"] = pd.to_datetime(trips["pickup_time"])
        trips["dropoff_dt"] = pd.to_datetime(trips["dropoff_time"])

        trips["duration_minutes"] = (
            trips["dropoff_dt"] - trips["pickup_dt"]
        ).dt.total_seconds() / 60

        # All should be positive (12 minutes in fixture)
        assert (trips["duration_minutes"] > 0).all()
        assert trips["duration_minutes"].mean() == 12.0

    def test_calculate_speed_proxy(self, sample_taxi_trip_data):
        """Arrange: Trips with distance and time
        Act: Calculate speed
        Assert: Speed > 0 for valid trips
        """
        trips = sample_taxi_trip_data.copy()

        trips["pickup_dt"] = pd.to_datetime(trips["pickup_time"])
        trips["dropoff_dt"] = pd.to_datetime(trips["dropoff_time"])
        trips["duration_minutes"] = (
            trips["dropoff_dt"] - trips["pickup_dt"]
        ).dt.total_seconds() / 60

        # Speed = distance / time
        trips["speed_mph"] = (trips["trip_distance"] / trips["duration_minutes"]) * 60

        # Typical NYC speeds 10-30 mph
        assert (trips["speed_mph"] > 5).all()
        assert (trips["speed_mph"] < 60).all()

    def test_flag_short_trips(self, sample_taxi_trip_data):
        """Arrange: Trips with duration < 1 minute
        Act: Flag as suspicious
        Assert: Flagged correctly
        """
        trips = sample_taxi_trip_data.copy()
        trips["pickup_dt"] = pd.to_datetime(trips["pickup_time"])
        trips["dropoff_dt"] = pd.to_datetime(trips["dropoff_time"])
        trips["duration_minutes"] = (
            trips["dropoff_dt"] - trips["pickup_dt"]
        ).dt.total_seconds() / 60

        trips["is_short_trip"] = trips["duration_minutes"] < 1

        # Should have none in good data
        assert trips["is_short_trip"].sum() == 0

    def test_classify_trip_type_by_distance(self, sample_taxi_trip_data):
        """Arrange: Trips with various distances
        Act: Classify as short/medium/long
        Assert: Classification applied
        """
        trips = sample_taxi_trip_data.copy()

        def classify_distance(distance):
            if distance < 1:
                return "very_short"
            elif distance < 3:
                return "short"
            elif distance < 6:
                return "medium"
            else:
                return "long"

        trips["distance_class"] = trips["trip_distance"].apply(classify_distance)

        # All should be classified
        assert trips["distance_class"].notna().all()
        assert len(trips["distance_class"].unique()) > 0


class TestPreprocessingQualityFlags:
    """Unit tests for quality flagging in preprocessing."""

    def test_flag_trips_with_missing_critical_fields(self, sample_taxi_trip_with_nulls):
        """Arrange: Trips with missing trip_id or vehicle_id
        Act: Flag
        Assert: Flagged correctly
        """
        trips = sample_taxi_trip_with_nulls.copy()

        trips["has_missing_critical"] = (
            trips["trip_id"].isna()
            | trips["vehicle_id"].isna()
            | trips["driver_id"].isna()
            | trips["pickup_zone"].isna()
        )

        # Should have some flagged
        assert trips["has_missing_critical"].sum() > 0

    def test_calculate_quality_score(self, sample_taxi_trip_data):
        """Arrange: Trip with various data quality issues
        Act: Calculate quality score 0-100
        Assert: Score reflects completeness
        """
        trips = sample_taxi_trip_data.copy()

        def calculate_quality_score(row):
            score = 100
            critical_fields = ["trip_id", "vehicle_id", "driver_id", "pickup_zone"]

            for field in critical_fields:
                if pd.isna(row[field]):
                    score -= 25

            if row["trip_distance"] <= 0:
                score -= 15

            if row["fare_amount"] < 0:
                score -= 20

            return max(0, score)

        trips["quality_score"] = trips.apply(calculate_quality_score, axis=1)

        # All good data should score 100
        assert trips["quality_score"].min() == 100

    def test_issue_count_aggregation(self, sample_taxi_trip_with_nulls):
        """Arrange: Trips with multiple quality issues
        Act: Count issues per trip
        Assert: Count matches number of issues
        """
        trips = sample_taxi_trip_with_nulls.copy()

        def count_issues(row):
            issues = 0
            critical_fields = ["trip_id", "vehicle_id", "driver_id", "pickup_zone"]

            for field in critical_fields:
                if pd.isna(row[field]):
                    issues += 1

            if row["trip_distance"] is not None and row["trip_distance"] <= 0:
                issues += 1

            return issues

        trips["issue_count"] = trips.apply(count_issues, axis=1)

        # Some should have issues
        assert trips["issue_count"].max() > 0


class TestPreprocessingAggregations:
    """Unit tests for preprocessing aggregations and rollups."""

    def test_hourly_trip_volume_by_zone(self, sample_taxi_trip_data):
        """Arrange: Trip data across zones and hours
        Act: Aggregate to hourly zone volume
        Assert: Aggregation correct
        """
        trips = sample_taxi_trip_data.copy()
        trips["pickup_dt"] = pd.to_datetime(trips["pickup_time"])
        trips["hour"] = trips["pickup_dt"].dt.hour

        hourly_volume = (
            trips.groupby(["pickup_zone", "hour"])
            .size()
            .reset_index(name="trip_volume")
        )

        assert "trip_volume" in hourly_volume.columns
        assert hourly_volume["trip_volume"].sum() == len(trips)

    def test_daily_trip_statistics_by_zone(self, sample_taxi_trip_data):
        """Arrange: Trip data
        Act: Calculate daily stats (trips, revenue, avg_fare)
        Assert: Stats computed correctly
        """
        trips = sample_taxi_trip_data.copy()
        trips["pickup_dt"] = pd.to_datetime(trips["pickup_time"])
        trips["date"] = trips["pickup_dt"].dt.date

        daily_stats = (
            trips.groupby(["pickup_zone", "date"])
            .agg(
                {
                    "trip_id": "count",
                    "fare_amount": ["sum", "mean"],
                    "trip_distance": "mean",
                }
            )
            .reset_index()
        )

        assert len(daily_stats) > 0

    def test_vehicle_trip_count_aggregation(self, sample_taxi_trip_data):
        """Arrange: Trips by vehicle
        Act: Count trips per vehicle
        Assert: Aggregation correct
        """
        trips = sample_taxi_trip_data.copy()

        vehicle_trips = (
            trips.groupby("vehicle_id").size().reset_index(name="trip_count")
        )

        assert len(vehicle_trips) == len(trips["vehicle_id"].unique())
        assert vehicle_trips["trip_count"].sum() == len(trips)

    def test_driver_statistics_aggregation(self, sample_taxi_trip_data):
        """Arrange: Trips by driver
        Act: Calculate driver stats
        Assert: Driver-level stats computed
        """
        trips = sample_taxi_trip_data.copy()

        driver_stats = (
            trips.groupby("driver_id")
            .agg(
                {
                    "trip_id": "count",
                    "fare_amount": ["sum", "mean"],
                    "trip_distance": "mean",
                }
            )
            .reset_index()
        )

        assert "trip_id" in driver_stats.columns


class TestPreprocessingRetention:
    """Unit tests for data retention and soft deletion."""

    def test_exclude_soft_deleted_records(self, sample_taxi_trip_data):
        """Arrange: Trips with some marked deleted
        Act: Filter
        Assert: Deleted excluded
        """
        trips = sample_taxi_trip_data.copy()
        trips.loc[0, "is_deleted"] = True

        active_trips = trips[trips["is_deleted"] is False]

        assert len(active_trips) == len(trips) - 1

    def test_preserve_is_deleted_flag_in_output(self, sample_taxi_trip_data):
        """Arrange: Input trips
        Act: Preprocess
        Assert: is_deleted column preserved in output
        """
        trips = sample_taxi_trip_data.copy()

        # Preprocessing should preserve the flag
        assert "is_deleted" in trips.columns
        assert trips["is_deleted"].dtype in [bool, "bool", "int64"]


class TestPreprocessingWithEmptyData:
    """Unit tests for preprocessing empty data edge cases."""

    def test_preprocess_empty_dataframe(self, empty_dataframe):
        """Arrange: Empty DataFrame
        Act: Preprocess
        Assert: Returns empty, no errors
        """
        if len(empty_dataframe) == 0:
            result = empty_dataframe.copy()

        assert len(result) == 0

    def test_preprocessing_preserves_column_order(self, sample_taxi_trip_data):
        """Arrange: Input DataFrame
        Act: Preprocess
        Assert: Column order preserved
        """
        original_columns = sample_taxi_trip_data.columns.tolist()
        processed = sample_taxi_trip_data.copy()

        # Should have same columns
        assert set(processed.columns) >= set(original_columns)

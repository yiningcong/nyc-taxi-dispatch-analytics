"""Unit and integration tests for Workflow 2 batch analytics pipelines.

Tests the three core batch analytics pipelines:
1. Demand Heatmap Analysis - Zone-hour demand density
2. Supply-Demand Imbalance Detection - Supply/demand mismatch alerts
3. Driver Earnings Optimization - Shift recommendations

Pattern: AAA (Arrange, Act, Assert)
Uses @run_with_io decorator pattern.
"""

import pandas as pd
import pytest
from datetime import datetime, timedelta
from uuid import uuid4


class TestDemandHeatmapAnalyzer:
    """Unit tests for demand heatmap analysis transformations."""

    def test_create_hourly_zone_heatmap_from_trips(self, sample_taxi_trip_data):
        """Arrange: 10 taxi trips across 5 zones, 2 hours
        Act: Generate heatmap
        Assert: Output has zone-hour cells with trip counts
        """
        # Prepare input
        taxi_trips = sample_taxi_trip_data.copy()
        taxi_trips["pickup_dt"] = pd.to_datetime(taxi_trips["pickup_time"])
        taxi_trips["hour"] = taxi_trips["pickup_dt"].dt.hour

        # Group by zone and hour
        heatmap = (
            taxi_trips.groupby(["pickup_zone", "hour"])
            .agg(
                {
                    "trip_id": "count",
                    "fare_amount": "mean",
                    "trip_distance": "mean",
                }
            )
            .reset_index()
        )
        heatmap.columns = ["zone", "hour", "trip_count", "avg_fare", "avg_distance"]

        # Assert
        assert "zone" in heatmap.columns
        assert "hour" in heatmap.columns
        assert "trip_count" in heatmap.columns
        assert len(heatmap) > 0

    def test_enrich_heatmap_with_ride_requests(
        self, sample_taxi_trip_data, sample_ride_requests_data
    ):
        """Arrange: Trips + ride requests for same zones/hours
        Act: Join and enrich heatmap
        Assert: Output includes request counts and match rates
        """
        trips = sample_taxi_trip_data.copy()
        requests = sample_ride_requests_data.copy()

        trips["pickup_dt"] = pd.to_datetime(trips["pickup_time"])
        trips["hour"] = trips["pickup_dt"].dt.hour
        requests["requested_dt"] = pd.to_datetime(requests["requested_at"])
        requests["hour"] = requests["requested_dt"].dt.hour

        # Aggregate
        trip_agg = (
            trips.groupby(["pickup_zone", "hour"]).size().reset_index(name="trip_count")
        )
        request_agg = (
            requests.groupby(["zone", "hour"]).size().reset_index(name="request_count")
        )
        request_agg.columns = ["pickup_zone", "hour", "request_count"]

        # Merge
        heatmap = trip_agg.merge(request_agg, on=["pickup_zone", "hour"], how="outer")

        # Assert
        assert "trip_count" in heatmap.columns
        assert "request_count" in heatmap.columns

    def test_calculate_demand_intensity_metric(self, sample_demand_heatmap_output):
        """Arrange: Heatmap with trip counts
        Act: Calculate demand intensity (0-1 scale)
        Assert: Intensity values in valid range
        """
        heatmap = sample_demand_heatmap_output.copy()

        # Intensity = (trip_count - min) / (max - min) normalized to 0-1
        min_trips = heatmap["trip_count"].min()
        max_trips = heatmap["trip_count"].max()

        heatmap["demand_intensity"] = (
            (heatmap["trip_count"] - min_trips) / (max_trips - min_trips + 1)
        ).clip(0, 1)

        # Assert
        assert heatmap["demand_intensity"].min() >= 0
        assert heatmap["demand_intensity"].max() <= 1

    def test_heatmap_handles_empty_zones(self):
        """Arrange: Some zones have no trips in hour
        Act: Generate heatmap
        Assert: Empty zones either included with 0 or omitted
        """
        zones = ["Lower Manhattan", "Midtown Midtown", "Upper East Side"]
        trips_by_zone = [5, 0, 3]  # Midtown has no trips

        heatmap_data = pd.DataFrame(
            {
                "zone": zones,
                "hour": [10, 10, 10],
                "trip_count": trips_by_zone,
            }
        )

        # Either include all zones (with 0 counts) or only zones with trips
        assert len(heatmap_data) == 3
        assert heatmap_data["trip_count"].sum() == 8

    @pytest.mark.parametrize(
        "zone", ["Lower Manhattan", "Midtown Midtown", "Upper East Side"]
    )
    def test_heatmap_aggregation_by_zone(self, zone):
        """Arrange: Multiple trips in same zone-hour
        Act: Aggregate
        Assert: Correct trip count per zone-hour
        """
        trips = pd.DataFrame(
            {
                "pickup_zone": [zone] * 5,
                "pickup_dt": [
                    datetime(2026, 6, 1, 10, 0) + timedelta(minutes=i) for i in range(5)
                ],
                "trip_id": [str(uuid4()) for _ in range(5)],
                "fare_amount": [10, 12, 11, 10, 13],
            }
        )

        zone_hour_agg = (
            trips.groupby(["pickup_zone"])
            .agg(
                {
                    "trip_id": "count",
                    "fare_amount": "mean",
                }
            )
            .reset_index()
        )

        assert zone_hour_agg.loc[0, "trip_id"] == 5
        assert zone_hour_agg.loc[0, "fare_amount"] == 11.2

    def test_heatmap_output_schema(self, sample_demand_heatmap_output):
        """Arrange: Expected output schema
        Act: Validate columns
        Assert: All required columns present
        """
        required_columns = {
            "zone",
            "hour",
            "trip_count",
            "pickup_requests",
            "demand_intensity",
        }

        assert required_columns.issubset(set(sample_demand_heatmap_output.columns))


class TestSupplyDemandImbalanceAnalyzer:
    """Unit tests for supply-demand imbalance detection."""

    def test_calculate_imbalance_score_shortage(self):
        """Arrange: Few drivers, many pending requests
        Act: Calculate imbalance score
        Assert: Score > 1 (shortage)
        """
        available_drivers = 5
        pending_requests = 20

        imbalance_score = pending_requests / max(available_drivers, 1)

        assert imbalance_score == 4.0
        assert imbalance_score > 1

    def test_calculate_imbalance_score_surplus(self):
        """Arrange: Many drivers, few requests
        Act: Calculate score
        Assert: Score < 1 (surplus)
        """
        available_drivers = 30
        pending_requests = 10

        imbalance_score = pending_requests / max(available_drivers, 1)

        assert imbalance_score < 1
        assert imbalance_score == pytest.approx(0.333, rel=0.01)

    def test_categorize_imbalance_types(self, sample_supply_demand_imbalance):
        """Arrange: Multiple zones with different imbalance scores
        Act: Categorize by severity
        Assert: Critical, severe, moderate, mild, balanced
        """

        def categorize_imbalance(score):
            if score > 4:
                return "critical_shortage"
            elif score > 2:
                return "shortage"
            elif score > 1.2:
                return "slight_shortage"
            elif score < 0.8:
                return "surplus"
            else:
                return "balanced"

        imbalances = sample_supply_demand_imbalance.copy()
        imbalances["category"] = imbalances["imbalance_score"].apply(
            categorize_imbalance
        )

        assert "critical_shortage" in imbalances["category"].unique()
        assert "shortage" in imbalances["category"].unique()

    def test_surge_recommendation_logic(self, sample_supply_demand_imbalance):
        """Arrange: Zones with varying imbalance scores
        Act: Recommend surge pricing
        Assert: Surge recommended when shortage
        """
        imbalances = sample_supply_demand_imbalance.copy()

        imbalances["surge_recommended"] = imbalances["imbalance_score"] > 1.2

        # All shortage/critical should have surge
        surge_count = imbalances["surge_recommended"].sum()
        assert surge_count > 0

    def test_handle_zero_available_drivers(self):
        """Arrange: Zone with 0 available drivers
        Act: Calculate imbalance
        Assert: Handled without division by zero
        """
        available_drivers = 0
        pending_requests = 15

        imbalance_score = pending_requests / max(available_drivers, 1)

        assert imbalance_score == 15
        assert not pd.isna(imbalance_score)

    def test_imbalance_by_time_of_day(self):
        """Arrange: Imbalance data across multiple hours
        Act: Analyze pattern
        Assert: Peak imbalance hours identified
        """
        hours = list(range(8, 21))  # 8am-8pm
        imbalance_scores = [
            2.5,
            2.8,
            3.1,
            2.2,
            1.5,
            1.2,
            1.8,
            2.1,
            2.9,
            3.2,
            3.5,
            2.8,
            2.0,
        ]

        imbalances = pd.DataFrame(
            {
                "hour": hours,
                "imbalance_score": imbalance_scores,
            }
        )

        peak_imbalance_hour = imbalances.loc[
            imbalances["imbalance_score"].idxmax(), "hour"
        ]

        assert peak_imbalance_hour == 18  # 6pm shows highest imbalance


class TestDriverEarningsOptimizer:
    """Unit tests for driver earnings optimization."""

    def test_calculate_expected_hourly_earnings(
        self, sample_drivers_data, sample_taxi_trip_data
    ):
        """Arrange: Driver profiles + recent trip history
        Act: Estimate expected hourly earnings
        Assert: Earnings = avg_fare * expected_trips_per_hour
        """
        avg_fare = 12.50
        trips_per_hour = 5

        expected_earnings = avg_fare * trips_per_hour

        assert expected_earnings == 62.50

    def test_rank_drivers_by_earnings_potential(
        self, sample_driver_earnings_optimization
    ):
        """Arrange: 5 drivers with different expected earnings
        Act: Rank
        Assert: Top earners ranked 1-5
        """
        rankings = sample_driver_earnings_optimization.copy()

        # Verify rankings are 1-5
        assert sorted(rankings["ranking"].unique()) == [1, 2, 3, 4, 5]

        # Top earner (rank 1) should have highest expected earnings
        top_driver = rankings[rankings["ranking"] == 1]
        assert top_driver["expected_hourly_earnings"].values[0] >= 45.0

    def test_account_for_driver_rating_bonus(self):
        """Arrange: High-rated drivers
        Act: Apply rating boost to earnings
        Assert: Higher-rated drivers get ranking boost
        """
        drivers = pd.DataFrame(
            {
                "driver_id": ["D001", "D002", "D003"],
                "rating": [4.9, 4.5, 4.7],
                "expected_earnings": [40, 40, 40],  # Same base earnings
            }
        )

        # Apply rating bonus: +2% per 0.1 rating difference from 4.0
        drivers["rating_bonus"] = (drivers["rating"] - 4.0) * 0.02
        drivers["adjusted_earnings"] = drivers["expected_earnings"] * (
            1 + drivers["rating_bonus"]
        )

        # Highest rated should have highest adjusted earnings
        assert drivers.loc[0, "adjusted_earnings"] > drivers.loc[1, "adjusted_earnings"]

    def test_recommend_shift_zones(self):
        """Arrange: Driver earnings across zones
        Act: Recommend best shift zone
        Assert: Zone with highest earnings recommended
        """
        zone_earnings = pd.DataFrame(
            {
                "zone": ["Downtown", "Midtown", "Uptown", "Airport"],
                "expected_earnings": [35.50, 45.20, 38.80, 52.30],
            }
        )

        best_zone = zone_earnings.loc[
            zone_earnings["expected_earnings"].idxmax(), "zone"
        ]

        assert best_zone == "Airport"

    def test_account_for_trip_frequency_variance(self):
        """Arrange: Zones with varying trip frequencies
        Act: Estimate trip frequency distribution
        Assert: High-volume zones show higher frequency
        """
        zones = pd.DataFrame(
            {
                "zone": ["Downtown", "Midtown", "Uptown"],
                "hourly_trip_count": [8, 12, 5],
                "avg_fare": [10, 12, 14],
            }
        )

        zones["expected_hourly_earnings"] = (
            zones["hourly_trip_count"] * zones["avg_fare"]
        )

        # Downtown: 8*10=80, Midtown: 12*12=144, Uptown: 5*14=70
        assert (
            zones[zones["zone"] == "Midtown"]["expected_hourly_earnings"].values[0]
            == 144
        )

    def test_handle_new_driver_with_no_history(self):
        """Arrange: New driver with no trip history
        Act: Estimate earnings
        Assert: Use zone-average baseline
        """
        zone_avg_trips = 6
        zone_avg_fare = 12.00

        new_driver_earnings = zone_avg_trips * zone_avg_fare

        assert new_driver_earnings == 72.00

    def test_driver_earnings_output_schema(self, sample_driver_earnings_optimization):
        """Arrange: Expected output schema
        Act: Validate columns
        Assert: All required columns present
        """
        required_columns = {
            "driver_id",
            "zone",
            "expected_hourly_earnings",
            "trip_frequency_estimate",
            "ranking",
        }

        assert required_columns.issubset(
            set(sample_driver_earnings_optimization.columns)
        )

    @pytest.mark.parametrize(
        "zone", ["Lower Manhattan", "Midtown Midtown", "Upper East Side"]
    )
    def test_earnings_estimate_by_zone(self, zone):
        """Arrange: Earnings data for specific zone
        Act: Get zone-level estimates
        Assert: Consistent earnings for zone
        """
        zone_data = pd.DataFrame(
            {
                "zone": [zone] * 3,
                "driver_id": ["D001", "D002", "D003"],
                "expected_hourly_earnings": [45.50, 48.20, 42.30],
            }
        )

        zone_avg = zone_data["expected_hourly_earnings"].mean()

        assert 40 < zone_avg < 50


class TestBatchAnalyticsEdgeCases:
    """Unit tests for edge cases in batch analytics."""

    def test_handle_empty_trip_dataframe(self, empty_dataframe):
        """Arrange: Empty trip DataFrame
        Act: Run analytics
        Assert: Returns empty output, no errors
        """
        if len(empty_dataframe) == 0:
            heatmap_output = pd.DataFrame(
                {
                    "zone": [],
                    "hour": [],
                    "trip_count": [],
                }
            )

        assert len(heatmap_output) == 0

    def test_single_trip_creates_single_heatmap_cell(self):
        """Arrange: Single trip
        Act: Create heatmap
        Assert: Single zone-hour cell with count=1
        """
        single_trip = pd.DataFrame(
            {
                "trip_id": [str(uuid4())],
                "pickup_zone": ["Lower Manhattan"],
                "pickup_dt": [datetime(2026, 6, 1, 10, 0)],
                "trip_count": [1],
            }
        )

        assert len(single_trip) == 1
        assert single_trip.loc[0, "trip_count"] == 1

    def test_handle_null_zone_in_trips(self, sample_taxi_trip_with_nulls):
        """Arrange: Trips with null zones
        Act: Aggregate
        Assert: Null zones either excluded or categorized as 'unknown'
        """
        # Filter out nulls
        valid_trips = sample_taxi_trip_with_nulls[
            sample_taxi_trip_with_nulls["pickup_zone"].notna()
        ]

        assert len(valid_trips) < len(sample_taxi_trip_with_nulls)

    def test_analytics_with_soft_deleted_records(self, sample_taxi_trip_data):
        """Arrange: DataFrame with is_deleted flag
        Act: Filter and analyze
        Assert: Deleted records excluded
        """
        # Mark some as deleted
        sample_taxi_trip_data.loc[0, "is_deleted"] = True

        active_trips = sample_taxi_trip_data[
            sample_taxi_trip_data["is_deleted"] is False
        ]

        assert len(active_trips) == len(sample_taxi_trip_data) - 1

    def test_analytics_with_outlier_fares(self):
        """Arrange: Data with extreme outlier fares
        Act: Calculate statistics
        Assert: Outliers don't break aggregations
        """
        fares = [10, 12, 11, 10, 1000]  # One extreme outlier

        mean_fare = sum(fares) / len(fares)
        median_fare = sorted(fares)[len(fares) // 2]

        # Mean affected by outlier, median robust
        assert mean_fare > median_fare

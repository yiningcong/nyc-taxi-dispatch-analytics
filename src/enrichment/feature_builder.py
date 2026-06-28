"""Multi-stage dispatch feature engineering for the enrichment layer."""

import pandas as pd

from src.batch_analytics.transformations import (
    DemandHeatmapAnalyzer,
    DriverEarningsOptimizer,
    SupplyDemandImbalanceAnalyzer,
)


class DispatchFeatureBuilder:
    """Build stage outputs for demand, imbalance, and earnings optimization."""

    @staticmethod
    def build_stage1_demand_heatmap(
        taxi_trips: pd.DataFrame,
        ride_requests: pd.DataFrame,
    ) -> pd.DataFrame:
        return DemandHeatmapAnalyzer.analyze(
            taxi_trips_df=taxi_trips, ride_requests_df=ride_requests
        )

    @staticmethod
    def build_stage2_imbalance_alerts(
        zone_hotspots: pd.DataFrame,
        vehicle_profiles: pd.DataFrame,
        ride_requests: pd.DataFrame,
    ) -> pd.DataFrame:
        """Analyze supply-demand imbalance and generate alerts."""
        return SupplyDemandImbalanceAnalyzer.analyze(
            zone_hotspots_df=zone_hotspots,
            vehicle_profiles_df=vehicle_profiles,
            ride_requests_df=ride_requests,
        )

    @staticmethod
    def build_stage2_driver_earnings_rankings(
        dispatch_forecasts: pd.DataFrame,
        driver_profiles: pd.DataFrame,
        vehicle_profiles: pd.DataFrame,
    ) -> pd.DataFrame:
        """Rank driver shift assignments by earnings opportunity."""
        return DriverEarningsOptimizer.rank_assignments(
            dispatch_forecasts_df=dispatch_forecasts,
            driver_profiles_df=driver_profiles,
            vehicle_profiles_df=vehicle_profiles,
        )

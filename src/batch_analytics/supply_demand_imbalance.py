"""Batch pipeline for real-time supply-demand imbalance alerts."""

import pandas as pd
from typing import cast

from src.utils.io_and_cli import run_with_io, run_script_from_cli
from src.batch_analytics.transformations import SupplyDemandImbalanceAnalyzer
from src.utils.logging import logger


def _filter_active_records(df: pd.DataFrame) -> pd.DataFrame:
    if "is_deleted" not in df.columns:
        return df

    deleted_mask = df["is_deleted"].fillna(False).astype(bool)
    return cast(pd.DataFrame, df.loc[~deleted_mask, :])


@run_with_io(
    input_table_mapping={
        "zone_hotspots_df": "ZoneHotspot",
        "vehicle_profiles_df": "VehicleProfile",
        "ride_requests_df": "RideRequest",
    },
    output_table_name="DispatchDemandForecast",
)
def run_supply_demand_imbalance_pipeline(
    zone_hotspots_df: pd.DataFrame,
    vehicle_profiles_df: pd.DataFrame,
    ride_requests_df: pd.DataFrame,
    **params,
) -> pd.DataFrame:
    """Generate zonal imbalance-index forecasts for dispatch alert dashboards."""
    logger.info(
        "Starting supply-demand imbalance pipeline",
        extra={
            "extra_fields": {
                "hotspots_count": len(zone_hotspots_df),
                "vehicles_count": len(vehicle_profiles_df),
                "requests_count": len(ride_requests_df),
            }
        },
    )

    zone_hotspots_df = _filter_active_records(zone_hotspots_df)
    vehicle_profiles_df = _filter_active_records(vehicle_profiles_df)
    ride_requests_df = _filter_active_records(ride_requests_df)

    logger.info(
        f"Filtered to active records: {len(zone_hotspots_df)} hotspots, "
        f"{len(vehicle_profiles_df)} vehicles, {len(ride_requests_df)} requests"
    )

    imbalance_forecasts = SupplyDemandImbalanceAnalyzer.analyze(
        zone_hotspots_df=zone_hotspots_df,
        vehicle_profiles_df=vehicle_profiles_df,
        ride_requests_df=ride_requests_df,
    )

    logger.info(
        f"Supply-demand imbalance pipeline complete: {len(imbalance_forecasts)} zone alerts generated",
        extra={"extra_fields": {"alert_count": len(imbalance_forecasts)}},
    )

    return imbalance_forecasts


if __name__ == "__main__":
    run_script_from_cli(run_supply_demand_imbalance_pipeline)

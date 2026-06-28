"""Batch pipeline for driver earnings potential ranking."""

import pandas as pd
from typing import cast

from src.utils.io_and_cli import run_with_io, run_script_from_cli
from src.batch_analytics.transformations import DriverEarningsOptimizer
from src.utils.logging import logger


def _filter_active_records(df: pd.DataFrame) -> pd.DataFrame:
    if "is_deleted" not in df.columns:
        return df

    deleted_mask = df["is_deleted"].fillna(False).astype(bool)
    return cast(pd.DataFrame, df.loc[~deleted_mask, :])


@run_with_io(
    input_table_mapping={
        "dispatch_forecasts_df": "DispatchDemandForecast",
        "driver_profiles_df": "DriverProfile",
        "vehicle_profiles_df": "VehicleProfile",
    },
    output_table_name="DriverShiftAssignment",
)
def run_driver_earnings_optimization_pipeline(
    dispatch_forecasts_df: pd.DataFrame,
    driver_profiles_df: pd.DataFrame,
    vehicle_profiles_df: pd.DataFrame,
    **params,
) -> pd.DataFrame:
    """Create ranked driver-to-zone shift assignments by expected earnings."""
    logger.info(
        "Starting driver earnings optimization pipeline",
        extra={
            "extra_fields": {
                "forecasts_count": len(dispatch_forecasts_df),
                "drivers_count": len(driver_profiles_df),
                "vehicles_count": len(vehicle_profiles_df),
            }
        },
    )

    dispatch_forecasts_df = _filter_active_records(dispatch_forecasts_df)
    driver_profiles_df = _filter_active_records(driver_profiles_df)
    vehicle_profiles_df = _filter_active_records(vehicle_profiles_df)

    logger.info(
        f"Filtered to active records: {len(dispatch_forecasts_df)} forecasts, "
        f"{len(driver_profiles_df)} drivers, {len(vehicle_profiles_df)} vehicles"
    )

    assignments = DriverEarningsOptimizer.rank_assignments(
        dispatch_forecasts_df=dispatch_forecasts_df,
        driver_profiles_df=driver_profiles_df,
        vehicle_profiles_df=vehicle_profiles_df,
    )

    logger.info(
        f"Driver earnings optimization complete: {len(assignments)} ranked assignments generated",
        extra={"extra_fields": {"assignment_count": len(assignments)}},
    )

    return assignments


run_anomaly_detection_pipeline = run_driver_earnings_optimization_pipeline


if __name__ == "__main__":
    run_script_from_cli(run_driver_earnings_optimization_pipeline)

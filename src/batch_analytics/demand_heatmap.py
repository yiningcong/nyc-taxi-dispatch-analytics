"""Batch pipeline for hourly and zonal demand heatmap analysis."""

import pandas as pd
from typing import cast

from src.utils.io_and_cli import run_with_io, run_script_from_cli
from src.batch_analytics.transformations import DemandHeatmapAnalyzer
from src.utils.logging import logger


def _filter_active_records(df: pd.DataFrame) -> pd.DataFrame:
    if "is_deleted" not in df.columns:
        return df

    deleted_mask = df["is_deleted"].fillna(False).astype(bool)
    return cast(pd.DataFrame, df.loc[~deleted_mask, :])


@run_with_io(
    input_table_mapping={
        "taxi_trips_df": "TaxiTrip",
        "ride_requests_df": "RideRequest",
    },
    output_table_name="ZoneHotspot",
)
def run_demand_heatmap_pipeline(
    taxi_trips_df: pd.DataFrame,
    ride_requests_df: pd.DataFrame,
    **params,
) -> pd.DataFrame:
    """Build zonal/hourly demand density heatmap output for dispatch operations."""
    logger.info(
        "Starting demand heatmap pipeline",
        extra={
            "extra_fields": {
                "trips_count": len(taxi_trips_df),
                "requests_count": len(ride_requests_df),
            }
        },
    )

    taxi_trips_df = _filter_active_records(taxi_trips_df)
    ride_requests_df = _filter_active_records(ride_requests_df)

    logger.info(
        f"Filtered to active records: {len(taxi_trips_df)} trips, {len(ride_requests_df)} requests"
    )

    heatmap = DemandHeatmapAnalyzer.analyze(
        taxi_trips_df=taxi_trips_df,
        ride_requests_df=ride_requests_df,
    )

    logger.info(
        f"Demand heatmap analysis complete: {len(heatmap)} zone-hour cells generated",
        extra={"extra_fields": {"heatmap_cells": len(heatmap)}},
    )

    return heatmap


if __name__ == "__main__":
    run_script_from_cli(run_demand_heatmap_pipeline)

"""Enrichment layer pipelines for dispatch analytics objectives."""

import pandas as pd

from src.utils.io_and_cli import run_with_io, run_script_from_cli
from src.enrichment.feature_builder import DispatchFeatureBuilder
from src.utils.logging import logger


@run_with_io(
    input_table_mapping={
        "taxi_trips": "TaxiTrip",
        "ride_requests": "RideRequest",
    },
    output_table_name="ZoneHotspot",
)
def run_stage1_demand_heatmap_pipeline(
    taxi_trips: pd.DataFrame,
    ride_requests: pd.DataFrame,
    **params,
) -> pd.DataFrame:
    """Stage 1 objective: hourly/zonal order density heatmap."""
    logger.info(
        "Running Stage 1 demand heatmap pipeline",
        extra={
            "extra_fields": {
                "trips_count": len(taxi_trips),
                "requests_count": len(ride_requests),
            }
        },
    )

    stage1_features = DispatchFeatureBuilder.build_stage1_demand_heatmap(
        taxi_trips=taxi_trips.loc[~taxi_trips["is_deleted"].astype(bool), :],
        ride_requests=ride_requests.loc[~ride_requests["is_deleted"].astype(bool), :],
    )

    logger.info(
        f"Stage 1 demand heatmap pipeline complete: {len(stage1_features)} cells generated"
    )

    return stage1_features


@run_with_io(
    input_table_mapping={
        "zone_hotspots": "ZoneHotspot",
        "vehicle_profiles": "VehicleProfile",
        "ride_requests": "RideRequest",
    },
    output_table_name="DispatchDemandForecast",
)
def run_stage2_supply_demand_imbalance_pipeline(
    zone_hotspots: pd.DataFrame,
    vehicle_profiles: pd.DataFrame,
    ride_requests: pd.DataFrame,
    **params,
) -> pd.DataFrame:
    """Stage 2 objective: real-time zonal imbalance index alerts."""
    logger.info(
        "Running Stage 2 supply-demand imbalance pipeline",
        extra={
            "extra_fields": {
                "hotspots_count": len(zone_hotspots),
                "vehicles_count": len(vehicle_profiles),
                "requests_count": len(ride_requests),
            }
        },
    )

    imbalance_alerts = DispatchFeatureBuilder.build_stage2_imbalance_alerts(
        zone_hotspots=zone_hotspots.loc[~zone_hotspots["is_deleted"].astype(bool), :],
        vehicle_profiles=vehicle_profiles.loc[
            ~vehicle_profiles["is_deleted"].astype(bool), :
        ],
        ride_requests=ride_requests.loc[~ride_requests["is_deleted"].astype(bool), :],
    )

    logger.info(
        f"Stage 2 imbalance pipeline complete: {len(imbalance_alerts)} alerts generated"
    )

    return imbalance_alerts


@run_with_io(
    input_table_mapping={
        "dispatch_forecasts": "DispatchDemandForecast",
        "driver_profiles": "DriverProfile",
        "vehicle_profiles": "VehicleProfile",
    },
    output_table_name="DriverShiftAssignment",
)
def run_stage2_driver_earnings_pipeline(
    dispatch_forecasts: pd.DataFrame,
    driver_profiles: pd.DataFrame,
    vehicle_profiles: pd.DataFrame,
    **params,
) -> pd.DataFrame:
    """Stage 2 objective: driver earnings potential ranking table."""
    logger.info("Running Stage 2 driver earnings optimization pipeline")

    assignments = DispatchFeatureBuilder.build_stage2_driver_earnings_rankings(
        dispatch_forecasts=dispatch_forecasts.loc[
            ~dispatch_forecasts["is_deleted"].astype(bool), :
        ],
        driver_profiles=driver_profiles.loc[
            ~driver_profiles["is_deleted"].astype(bool), :
        ],
        vehicle_profiles=vehicle_profiles.loc[
            ~vehicle_profiles["is_deleted"].astype(bool), :
        ],
    )

    logger.info(
        f"Stage 2 driver earnings pipeline complete: {len(assignments)} assignments generated"
    )

    return assignments


if __name__ == "__main__":
    import sys

    if "stage1" in sys.argv:
        run_script_from_cli(run_stage1_demand_heatmap_pipeline)
    elif "imbalance" in sys.argv:
        run_script_from_cli(run_stage2_supply_demand_imbalance_pipeline)
    else:
        run_script_from_cli(run_stage2_driver_earnings_pipeline)

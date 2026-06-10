"""Batch pipeline for sustainability score calculation.

@run_with_io decorated batch pipeline.
"""

import pandas as pd
from uuid import UUID

from utils.io_and_cli import run_with_io, run_script_from_cli
from src.batch_analytics.transformations import SustainabilityScoreCalculator
from src.utils.logging import logger


@run_with_io(
    input_table_mapping={
        "buildings_df": "RawBuilding",
        "meter_readings_df": "RawMeterReading",
    },
    output_table_name="SustainabilityScores",
)
def run_sustainability_score_pipeline(
    buildings_df: pd.DataFrame,
    meter_readings_df: pd.DataFrame,
    tenant_id: UUID,
    **params,
) -> pd.DataFrame:
    """Calculate composite sustainability index for buildings.

    Calculates composite sustainability score (0-100) from:
    - Energy efficiency (40% weight) - based on consumption
    - Renewable energy potential (20% weight) - estimated
    - Water efficiency (20% weight) - estimated
    - Waste management (20% weight) - estimated

    Args:
        buildings_df: Building information (building_id, name)
        meter_readings_df: Historical meter readings for energy analysis
        tenant_id: Tenant UUID for filtering
        **params: Additional parameters

    Returns:
        DataFrame with sustainability scores:
        - building_id
        - name
        - sustainability_score (0-100)
        - sustainability_level (Excellent/Good/Fair/Poor)
        - energy_score (0-100)
        - renewable_score (0-100)
        - water_score (0-100)
        - waste_score (0-100)
        - calculation_date

    Invocation modes:

    1. Database I/O (with write_output):
        from src.db_interface.interface import DBInterface
        db = DBInterface.from_settings()
        result = run_sustainability_score_pipeline(
            db_interface=db,
            tenant_id=tenant_id,
            write_output=True
        )

    2. Direct mode (for testing):
        result = run_sustainability_score_pipeline(
            buildings_df=buildings_df,
            meter_readings_df=meter_readings_df,
            tenant_id=tenant_id
        )

    3. CLI mode:
        python -m src.batch_analytics.sustainability_score \\
            --tenant-id 12345678-1234-5678-1234-567812345678 \\
            --write-output
    """
    logger.info(
        "Starting sustainability score calculation",
        extra={
            "extra_fields": {
                "buildings_count": len(buildings_df),
                "readings_count": len(meter_readings_df),
                "tenant_id": str(tenant_id),
            }
        },
    )

    # Filter for non-deleted records
    buildings_df = buildings_df[buildings_df.get("is_deleted", False) is False]
    meter_readings_df = meter_readings_df[
        meter_readings_df.get("is_deleted", False) is False
    ]

    logger.info(
        f"Filtered to active records: {len(buildings_df)} buildings, {len(meter_readings_df)} readings"
    )

    # Calculate sustainability scores
    sustainability_scores = SustainabilityScoreCalculator.calculate(
        buildings_df=buildings_df,
        meter_readings_df=meter_readings_df,
    )

    logger.info(
        f"Sustainability score calculation complete: {len(sustainability_scores)} buildings scored",
        extra={"extra_fields": {"score_count": len(sustainability_scores)}},
    )

    return sustainability_scores


if __name__ == "__main__":
    # Enable CLI execution
    run_script_from_cli(run_sustainability_score_pipeline)

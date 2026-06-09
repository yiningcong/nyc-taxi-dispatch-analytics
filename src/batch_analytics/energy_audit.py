"""Batch pipeline for energy audit analysis.

@run_with_io decorated function。
Can be invoked in three modes:
1. Database I/O: Loads data from DB, processes, writes results
2. Direct: Accepts DataFrames directly (testing)
3. CLI: Command-line execution with argument parsing
"""

import pandas as pd
from uuid import UUID

from src.util.io_and_cli import run_with_io, run_script_from_cli
from src.batch_analytics.transformations import EnergyAuditAnalyzer
from src.utils.logging import logger


@run_with_io(
    input_table_mapping={
        "buildings_df": "RawBuilding",
        "meter_readings_df": "RawMeterReading",
    },
    output_table_name="EnergyAuditResults",
)
def run_energy_audit_pipeline(
    buildings_df: pd.DataFrame,
    meter_readings_df: pd.DataFrame,
    tenant_id: UUID,
    **params,
) -> pd.DataFrame:
    """Run energy audit analysis on building energy consumption data.

    This is a batch pipeline using @run_with_io decorator.

    Calculates:
    - Efficiency scores (0-100) based on building type benchmarks
    - Audit status (Excellent, Good, Fair, Poor)
    - Recommendations for energy improvements

    Args:
        buildings_df: Building information (building_id, building_type, name)
        meter_readings_df: Historical meter readings (building_id, consumption_kwh, reading_date)
        tenant_id: Tenant UUID for filtering
        **params: Additional parameters

    Returns:
        DataFrame with audit results:
        - building_id
        - name
        - building_type
        - avg_consumption (kWh)
        - median_consumption (kWh)
        - efficiency_score (0-100)
        - audit_status (Excellent/Good/Fair/Poor)
        - recommendations
        - reading_count
        - audit_date

    Invocation modes:

    1. Database I/O (with write_output):
        from src.db_interface.interface import DBInterface
        db = DBInterface.from_settings()
        result = run_energy_audit_pipeline(
            db_interface=db,
            tenant_id=tenant_id,
            write_output=True
        )

    2. Direct mode (for testing):
        result = run_energy_audit_pipeline(
            buildings_df=buildings_df,
            meter_readings_df=meter_readings_df,
            tenant_id=tenant_id
        )

    3. CLI mode:
        python -m src.batch_analytics.energy_audit \\
            --tenant-id 12345678-1234-5678-1234-567812345678 \\
            --write-output
    """
    logger.info(
        "Starting energy audit pipeline",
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

    # Run audit analysis
    audit_results = EnergyAuditAnalyzer.analyze(
        buildings_df=buildings_df,
        meter_readings_df=meter_readings_df,
    )

    logger.info(
        f"Energy audit analysis complete: {len(audit_results)} buildings analyzed",
        extra={"extra_fields": {"audit_count": len(audit_results)}},
    )

    return audit_results


if __name__ == "__main__":
    # Enable CLI execution
    run_script_from_cli(run_energy_audit_pipeline)

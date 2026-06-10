"""Batch pipeline for consumption anomaly detection.

@run_with_io decorated function following BMCL pattern.
"""

import pandas as pd
from uuid import UUID

from utils.io_and_cli import run_with_io, run_script_from_cli
from src.batch_analytics.transformations import AnomalyDetector
from src.utils.logging import logger


@run_with_io(
    input_table_mapping={
        "meter_readings_df": "RawMeterReading",
    },
    output_table_name="ConsumptionAnomalies",
)
def run_anomaly_detection_pipeline(
    meter_readings_df: pd.DataFrame,
    tenant_id: UUID,
    **params,
) -> pd.DataFrame:
    """Detect anomalous consumption patterns in meter readings.

    This is a BMCL-style batch pipeline using @run_with_io decorator.

    Identifies:
    - Consumption spikes (> 1.5x building median)
    - Negative anomalies (unusually low consumption)
    - Statistical outliers (z-score based)

    Potential causes identified:
    - HVAC system issues (large positive deviations)
    - Occupancy spikes (moderate positive deviations)
    - Building shutdowns (negative deviations)
    - Seasonal variations

    Args:
        meter_readings_df: Meter readings (building_id, consumption_kwh, reading_date)
        tenant_id: Tenant UUID for filtering
        **params: Additional parameters

    Returns:
        DataFrame with detected anomalies:
        - building_id
        - meter_id
        - reading_date
        - consumption_kwh
        - baseline_consumption
        - deviation_percent
        - anomaly_score (0-100)
        - severity (critical/high/medium/low)
        - potential_cause
        - detected_date

    Invocation modes:

    1. Database I/O (with write_output):
        from src.db_interface.interface import DBInterface
        db = DBInterface.from_settings()
        result = run_anomaly_detection_pipeline(
            db_interface=db,
            tenant_id=tenant_id,
            write_output=True
        )

    2. Direct mode (for testing):
        result = run_anomaly_detection_pipeline(
            meter_readings_df=meter_readings_df,
            tenant_id=tenant_id
        )

    3. CLI mode:
        python -m src.batch_analytics.anomaly_detection \\
            --tenant-id 12345678-1234-5678-1234-567812345678 \\
            --write-output
    """
    logger.info(
        "Starting anomaly detection pipeline",
        extra={
            "extra_fields": {
                "readings_count": len(meter_readings_df),
                "tenant_id": str(tenant_id),
            }
        },
    )

    # Filter for non-deleted records
    meter_readings_df = meter_readings_df[
        meter_readings_df.get("is_deleted", False) is False
    ]

    logger.info(f"Filtered to active records: {len(meter_readings_df)} readings")

    # Detect anomalies
    anomalies = AnomalyDetector.detect(
        meter_readings_df=meter_readings_df,
    )

    logger.info(
        f"Anomaly detection complete: {len(anomalies)} anomalies detected",
        extra={"extra_fields": {"anomaly_count": len(anomalies)}},
    )

    return anomalies


if __name__ == "__main__":
    # Enable CLI execution
    run_script_from_cli(run_anomaly_detection_pipeline)

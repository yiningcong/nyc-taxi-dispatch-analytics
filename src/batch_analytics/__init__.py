"""Batch Analytics Module - bulk ETL pipelines.

This module provides batch processing pipelines for complex energy sustainability analysis.

Pipelines:
1. Energy Audit - Efficiency scoring and recommendations
2. Sustainability Score - Composite sustainability metrics
3. Anomaly Detection - Consumption outlier detection

All pipelines use @run_with_io decorator for flexible invocation:
- Database I/O mode: Load from DB, process, write results
- Direct mode: Accept DataFrames directly (testing)
- CLI mode: Command-line execution

Usage:
    # Database I/O mode
    from src.db_interface.interface import DBInterface
    db = DBInterface.from_settings()
    result = run_energy_audit_pipeline(
        db_interface=db,
        tenant_id=tenant_id,
        write_output=True
    )

    # Direct mode (testing)
    result = run_energy_audit_pipeline(
        buildings_df=df1,
        meter_readings_df=df2,
        tenant_id=tenant_id
    )

    # CLI mode
    python -m src.batch_analytics.energy_audit --tenant-id UUID --write-output
"""

from .loader import BulkDataLoader, BulkDataWriter
from .transformations import (
    EnergyAuditAnalyzer,
    SustainabilityScoreCalculator,
    AnomalyDetector,
)
from .energy_audit import run_energy_audit_pipeline
from .sustainability_score import run_sustainability_score_pipeline
from .anomaly_detection import run_anomaly_detection_pipeline

__all__ = [
    "BulkDataLoader",
    "BulkDataWriter",
    "EnergyAuditAnalyzer",
    "SustainabilityScoreCalculator",
    "AnomalyDetector",
    "run_energy_audit_pipeline",
    "run_sustainability_score_pipeline",
    "run_anomaly_detection_pipeline",
]

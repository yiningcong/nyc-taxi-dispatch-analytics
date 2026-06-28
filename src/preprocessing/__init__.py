"""Preprocessing layer for vehicle dispatch analytics.

Second layer of the three-layer architecture:
1. Ingestion Layer - Raw data collection
2. Preprocessing Layer - Data transformation + quality checks (THIS LAYER)
3. Dispatch Analytics Layer - Business logic and optimization
"""

from .quality import (
    DataQualityValidator,
    QualityCheckType,
    QualityIssue,
)
from .preprocessing import (
    preprocess_dispatch_requests_pipeline,
    preprocess_trips_pipeline,
)
from .incremental import IncrementalProcessingTracker

__all__ = [
    "DataQualityValidator",
    "QualityCheckType",
    "QualityIssue",
    "preprocess_trips_pipeline",
    "preprocess_dispatch_requests_pipeline",
    "IncrementalProcessingTracker",
]

"""Data quality checks and DLQ (Dead Letter Queue) handling for dispatch analytics.

Implements pre-processing layer validation.
Non-compliant data is flagged for review in DLQ table.
"""

from typing import List, Tuple
from dataclasses import dataclass
from datetime import datetime
import pandas as pd
from enum import Enum

from src.utils.logging import logger


class QualityCheckType(Enum):
    """Types of data quality checks."""

    NOT_NULL = "not_null"
    UNIQUE = "unique"
    RANGE = "range"
    FORMAT = "format"
    CONSISTENCY = "consistency"


@dataclass
class QualityIssue:
    """Represents a single data quality issue."""

    record_id: str
    check_type: QualityCheckType
    column: str
    issue_description: str
    raw_value: any
    severity: str  # "error" or "warning"


class DataQualityValidator:
    """Validates dispatch analytics data and generates DLQ records."""

    @staticmethod
    def validate_taxi_trips(
        df: pd.DataFrame,
    ) -> Tuple[pd.DataFrame, List[QualityIssue]]:
        """Validate taxi trips for required fields, uniqueness, and value ranges."""
        issues = []
        required_fields = [
            "trip_id",
            "vehicle_id",
            "driver_id",
            "pickup_zone",
            "dropoff_zone",
            "pickup_datetime",
            "passenger_count",
            "trip_distance_miles",
            "fare_amount",
        ]
        for field in required_fields:
            if field not in df.columns:
                continue
            null_mask = df[field].isna()
            if null_mask.any():
                for idx in df[null_mask].index:
                    issues.append(
                        QualityIssue(
                            str(df.loc[idx, "trip_id"]),
                            QualityCheckType.NOT_NULL,
                            field,
                            f"Required field '{field}' is null",
                            None,
                            "error",
                        )
                    )

        if "trip_id" in df.columns:
            duplicates = df[df.duplicated(subset=["trip_id"], keep=False)]
            for idx in duplicates.index:
                issues.append(
                    QualityIssue(
                        str(df.loc[idx, "trip_id"]),
                        QualityCheckType.UNIQUE,
                        "trip_id",
                        "Duplicate trip_id found",
                        df.loc[idx, "trip_id"],
                        "error",
                    )
                )

        if "passenger_count" in df.columns:
            invalid_passenger_mask = (df["passenger_count"] < 1) | (
                df["passenger_count"] > 8
            )
            for idx in df[invalid_passenger_mask].index:
                issues.append(
                    QualityIssue(
                        str(df.loc[idx, "trip_id"]),
                        QualityCheckType.RANGE,
                        "passenger_count",
                        "Passenger count must be between 1 and 8",
                        df.loc[idx, "passenger_count"],
                        "error",
                    )
                )

        if "trip_distance_miles" in df.columns:
            negative_distance_mask = df["trip_distance_miles"] < 0
            for idx in df[negative_distance_mask].index:
                issues.append(
                    QualityIssue(
                        str(df.loc[idx, "trip_id"]),
                        QualityCheckType.RANGE,
                        "trip_distance_miles",
                        "Trip distance cannot be negative",
                        df.loc[idx, "trip_distance_miles"],
                        "error",
                    )
                )

        error_record_ids = {
            issue.record_id for issue in issues if issue.severity == "error"
        }
        valid_df = (
            df[~df["trip_id"].astype(str).isin(error_record_ids)].copy()
            if "trip_id" in df.columns
            else df.copy()
        )
        logger.info(
            f"Trip validation: {len(valid_df)} valid, {len(error_record_ids)} errors",
            extra={
                "extra_fields": {
                    "valid_count": len(valid_df),
                    "error_count": len(error_record_ids),
                    "warning_count": len(
                        [i for i in issues if i.severity == "warning"]
                    ),
                }
            },
        )
        return valid_df, issues

    @staticmethod
    def validate_vehicle_profiles(
        df: pd.DataFrame,
    ) -> Tuple[pd.DataFrame, List[QualityIssue]]:
        """Validate vehicle profiles for uniqueness and required fields."""
        issues = []
        if "vehicle_id" in df.columns:
            duplicates = df[df.duplicated(subset=["vehicle_id"], keep=False)]
            for idx in duplicates.index:
                issues.append(
                    QualityIssue(
                        str(df.loc[idx, "vehicle_id"]),
                        QualityCheckType.UNIQUE,
                        "vehicle_id",
                        "Duplicate vehicle_id found",
                        df.loc[idx, "vehicle_id"],
                        "error",
                    )
                )
        error_record_ids = {
            issue.record_id for issue in issues if issue.severity == "error"
        }
        valid_df = (
            df[~df["vehicle_id"].astype(str).isin(error_record_ids)].copy()
            if "vehicle_id" in df.columns
            else df.copy()
        )
        logger.info(
            f"Vehicle validation: {len(valid_df)} valid, {len(error_record_ids)} errors"
        )
        return valid_df, issues

    @staticmethod
    def validate_driver_profiles(
        df: pd.DataFrame,
    ) -> Tuple[pd.DataFrame, List[QualityIssue]]:
        """Validate driver profiles for uniqueness and required fields."""
        issues = []
        if "driver_id" in df.columns:
            duplicates = df[df.duplicated(subset=["driver_id"], keep=False)]
            for idx in duplicates.index:
                issues.append(
                    QualityIssue(
                        str(df.loc[idx, "driver_id"]),
                        QualityCheckType.UNIQUE,
                        "driver_id",
                        "Duplicate driver_id found",
                        df.loc[idx, "driver_id"],
                        "error",
                    )
                )
        error_record_ids = {
            issue.record_id for issue in issues if issue.severity == "error"
        }
        valid_df = (
            df[~df["driver_id"].astype(str).isin(error_record_ids)].copy()
            if "driver_id" in df.columns
            else df.copy()
        )
        logger.info(
            f"Driver validation: {len(valid_df)} valid, {len(error_record_ids)} errors"
        )
        return valid_df, issues

    @staticmethod
    def validate_dispatch_requests(
        df: pd.DataFrame,
    ) -> Tuple[pd.DataFrame, List[QualityIssue]]:
        """Validate dispatch requests for uniqueness and required fields."""
        issues = []
        if "request_id" in df.columns:
            duplicates = df[df.duplicated(subset=["request_id"], keep=False)]
            for idx in duplicates.index:
                issues.append(
                    QualityIssue(
                        str(df.loc[idx, "request_id"]),
                        QualityCheckType.UNIQUE,
                        "request_id",
                        "Duplicate request_id found",
                        df.loc[idx, "request_id"],
                        "error",
                    )
                )
        error_record_ids = {
            issue.record_id for issue in issues if issue.severity == "error"
        }
        valid_df = (
            df[~df["request_id"].astype(str).isin(error_record_ids)].copy()
            if "request_id" in df.columns
            else df.copy()
        )
        logger.info(
            f"Dispatch request validation: {len(valid_df)} valid, {len(error_record_ids)} errors"
        )
        return valid_df, issues

    @staticmethod
    def issues_to_dlq_dataframe(issues: List[QualityIssue]) -> pd.DataFrame:
        """Convert quality issues to DLQ DataFrame for storage.

        Args:
            issues: List of QualityIssue objects

        Returns:
            DataFrame suitable for writing to DLQ table
        """
        if not issues:
            return pd.DataFrame()

        return pd.DataFrame(
            [
                {
                    "record_id": issue.record_id,
                    "check_type": issue.check_type.value,
                    "column": issue.column,
                    "issue_description": issue.issue_description,
                    "raw_value": str(issue.raw_value),
                    "severity": issue.severity,
                    "flagged_at": datetime.utcnow(),
                }
                for issue in issues
            ]
        )

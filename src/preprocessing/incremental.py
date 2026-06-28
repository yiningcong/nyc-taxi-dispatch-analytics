"""Incremental processing trackers for dispatch entities."""

from datetime import datetime
from typing import Optional, Tuple

import pandas as pd

from src.utils.logging import logger


class IncrementalProcessingTracker:
    """Tracks created/modified/deleted records for dispatch processing deltas."""

    @staticmethod
    def track_trip_changes(
        current_data: pd.DataFrame,
        last_run_snapshot: Optional[pd.DataFrame] = None,
    ) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
        """Identify created, modified, and deleted taxi trips by trip_id.

        Args:
            current_data: Current raw trip data
            last_run_snapshot: Snapshot from previous run (if any)

        Returns:
            Tuple of (created, modified, deleted) DataFrames
        """
        if last_run_snapshot is None or len(last_run_snapshot) == 0:
            logger.info(
                f"Incremental tracking: first run, all {len(current_data)} trips treated as created"
            )
            return current_data, pd.DataFrame(), pd.DataFrame()

        current_ids = set(current_data["trip_id"].unique())
        previous_ids = set(last_run_snapshot["trip_id"].unique())

        created_ids = current_ids - previous_ids
        created = current_data[current_data["trip_id"].isin(created_ids)].copy()

        deleted_ids = previous_ids - current_ids
        deleted = last_run_snapshot[
            last_run_snapshot["trip_id"].isin(deleted_ids)
        ].copy()

        common_ids = current_ids & previous_ids
        current_common = current_data[
            current_data["trip_id"].isin(common_ids)
        ].set_index("trip_id")
        previous_common = last_run_snapshot[
            last_run_snapshot["trip_id"].isin(common_ids)
        ].set_index("trip_id")

        compare_cols = [
            col for col in current_common.columns if col not in ["updated_at", "id"]
        ]
        modified_ids = []

        for trip_id in common_ids:
            if trip_id in current_common.index and trip_id in previous_common.index:
                for col in compare_cols:
                    curr_val = current_common.loc[trip_id, col]
                    prev_val = previous_common.loc[trip_id, col]

                    if pd.isna(curr_val) and pd.isna(prev_val):
                        continue
                    elif pd.isna(curr_val) or pd.isna(prev_val) or curr_val != prev_val:
                        modified_ids.append(trip_id)
                        break

        modified = current_data[current_data["trip_id"].isin(modified_ids)].copy()

        logger.info(
            f"Trip incremental changes: {len(created)} created, {len(modified)} modified, {len(deleted)} deleted",
            extra={
                "extra_fields": {
                    "created_count": len(created),
                    "modified_count": len(modified),
                    "deleted_count": len(deleted),
                }
            },
        )

        return created, modified, deleted

    @staticmethod
    def track_request_changes(
        current_data: pd.DataFrame,
        last_run_snapshot: Optional[pd.DataFrame] = None,
    ) -> Tuple[pd.DataFrame, pd.DataFrame]:
        """Identify created and deleted ride requests by (request_id, request_time).

        Args:
            current_data: Current request data
            last_run_snapshot: Snapshot from previous run

        Returns:
            Tuple of (new_requests, deleted_requests) DataFrames
        """
        if last_run_snapshot is None or len(last_run_snapshot) == 0:
            logger.info(
                f"Incremental tracking: first run, all {len(current_data)} requests treated as new"
            )
            return current_data, pd.DataFrame()

        current_request_pairs = set(
            zip(current_data["request_id"], current_data["request_time"])
        )
        previous_request_pairs = set(
            zip(last_run_snapshot["request_id"], last_run_snapshot["request_time"])
        )

        new_pairs = current_request_pairs - previous_request_pairs
        new_requests = current_data.loc[
            current_data.apply(
                lambda row: (row["request_id"], row["request_time"]) in new_pairs,
                axis=1,
            )
        ].copy()

        deleted_pairs = previous_request_pairs - current_request_pairs
        deleted_requests = last_run_snapshot.loc[
            last_run_snapshot.apply(
                lambda row: (row["request_id"], row["request_time"]) in deleted_pairs,
                axis=1,
            )
        ].copy()

        logger.info(
            f"Ride request incremental changes: {len(new_requests)} new, {len(deleted_requests)} deleted",
            extra={
                "extra_fields": {
                    "new_count": len(new_requests),
                    "deleted_count": len(deleted_requests),
                }
            },
        )

        return new_requests, deleted_requests

    @staticmethod
    def create_incremental_snapshot(
        df: pd.DataFrame,
        entity_type: str,
    ) -> pd.DataFrame:
        """Create a snapshot for tracking changes in the next run.

        Args:
            df: Current data
            entity_type: Type of entity ('trip', 'ride_request')

        Returns:
            Snapshot DataFrame to store for next run comparison
        """
        snapshot = df.copy()
        snapshot["snapshot_created_at"] = datetime.utcnow()
        return snapshot

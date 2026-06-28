"""Database command implementations for dispatch analytics operations."""
from __future__ import annotations

import pandas as pd
from sqlalchemy import bindparam, text

from src.utils.logging import logger

from .context import DBContext


class BaseCommand:
    """Base class for all database commands.

    Args:
        context: Database context containing connection engine and metadata.
    """

    def __init__(self, context: DBContext):
        """Initialize base command with database context.

        Args:
            context: Database context for SQL operations.
        """
        self.context = context


class HealthCheckCommand(BaseCommand):
    """Command to verify database connectivity and health."""

    def execute(self) -> bool:
        """Execute database health check.

        Returns:
            True if health check passed, False otherwise.
        """
        try:
            with self.context.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            logger.info("Database health check passed")
            return True
        except Exception as exc:
            logger.error(f"Database health check failed: {exc}")
            return False


class BulkReadCommand(BaseCommand):
    """Command to bulk read data from a database table."""

    def execute(self, schema: str, table: str, entity_name: str) -> pd.DataFrame:
        """Read all active records from a table into a DataFrame.

        Args:
            schema: Database schema name.
            table: Table name within the schema.
            entity_name: Human-readable entity name for logging.

        Returns:
            DataFrame containing all non-deleted records from the table.

        Raises:
            Exception: If database query fails.
        """
        try:
            df = pd.read_sql(
                f"SELECT * FROM {schema}.{table} WHERE is_deleted = FALSE",
                con=self.context.engine,
            )
            logger.info(
                f"Bulk read {entity_name}: {len(df)} records",
                extra={
                    "extra_fields": {"entity": entity_name, "record_count": len(df)}
                },
            )
            return df
        except Exception:
            logger.exception(f"Error bulk reading {entity_name}")
            raise


class BulkWriteCommand(BaseCommand):
    _TABLE_UNIQUE_KEY_COLUMN = {
        "raw_taxi_trips": "trip_id",
        "raw_vehicles": "vehicle_id",
        "raw_drivers": "driver_id",
        "raw_dispatch_zones": "zone_id",
        "ride_requests": "request_id",
        "dispatch_demand_forecasts": "id",
        "dispatch_recommendations": "recommendation_id",
        "driver_shift_assignments": "assignment_id",
        "zone_hotspots": "hotspot_id",
        "trip_summaries": "summary_id",
    }

    def _get_unique_key_column(self, table: str) -> str | None:
        """Get the unique key column for a given table."""
        return self._TABLE_UNIQUE_KEY_COLUMN.get(table)

    def _delete_existing_for_unique_keys(
        self, schema: str, table: str, unique_key_column: str, df: pd.DataFrame
    ) -> pd.DataFrame:
        """Delete existing records in the database that match unique keys in the DataFrame."""
        if unique_key_column not in df.columns:
            return df

        working_df = df.copy()
        working_df = working_df.loc[working_df[unique_key_column].notna(), :]
        working_df = working_df.drop_duplicates(subset=[unique_key_column], keep="last")

        if working_df.empty:
            return working_df

        unique_values = working_df[unique_key_column].astype(str).tolist()
        quoted_schema = self.context.quoted_identifier(schema, "schema")
        quoted_table = self.context.quoted_identifier(table, "table")
        quoted_key = self.context.quoted_identifier(unique_key_column, "column")

        delete_stmt = text(
            f"DELETE FROM {quoted_schema}.{quoted_table} WHERE {quoted_key} IN :keys"
        ).bindparams(bindparam("keys", expanding=True))

        with self.context.engine.begin() as conn:
            conn.execute(delete_stmt, {"keys": unique_values})

        return working_df

    def execute(
        self, schema: str, table: str, entity_name: str, df: pd.DataFrame
    ) -> int:
        """Write a DataFrame to a database table, handling unique key conflicts."""
        if df is None or len(df) == 0:
            logger.warning(f"No data to write for {entity_name}")
            return 0

        try:
            unique_key_column = self._get_unique_key_column(table)
            working_df = df
            if unique_key_column:
                working_df = self._delete_existing_for_unique_keys(
                    schema=schema,
                    table=table,
                    unique_key_column=unique_key_column,
                    df=df,
                )

            record_count = len(working_df)
            if record_count == 0:
                logger.warning(
                    f"No data to write for {entity_name} after deduplication"
                )
                return 0

            working_df.to_sql(
                name=table,
                con=self.context.engine,
                schema=schema,
                if_exists="append",
                index=False,
                method="multi",
            )
            logger.info(
                f"Bulk write {entity_name}: {record_count} records",
                extra={
                    "extra_fields": {
                        "entity": entity_name,
                        "record_count": record_count,
                    }
                },
            )
            return record_count
        except Exception:
            logger.exception(f"Error bulk writing {entity_name}")
            raise

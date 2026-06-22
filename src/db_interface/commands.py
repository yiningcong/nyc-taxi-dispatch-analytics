"""Database command implementations for dispatch analytics operations."""
from __future__ import annotations

import pandas as pd
from sqlalchemy import text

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
    def execute(
        self, schema: str, table: str, entity_name: str, df: pd.DataFrame
    ) -> int:
        if df is None or len(df) == 0:
            logger.warning(f"No data to write for {entity_name}")
            return 0

        try:
            record_count = len(df)
            df.to_sql(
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

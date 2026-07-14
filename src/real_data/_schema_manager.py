"""Database schema management for dispatch analytics workflows.

Centralises table name lists (DRY) and provides methods for schema
creation, column migration, and table reset operations.

Usage::

    from src.real_data._schema_manager import SchemaManager

    mgr = SchemaManager(project_root=Path("."))
    mgr.ensure_schema(db)
    mgr.reset_tables(db)
"""

from pathlib import Path

from sqlalchemy import text

from src.db_interface.interface import DBInterface
from src.utils.logging import logger


class SchemaManager:
    """Manage database schema for dispatch analytics workflows.

    Centralises table name lists (DRY) and provides methods for
    schema creation, column migration, and table reset operations.
    """

    INGESTION_TABLES: list[str] = [
        "ingestion.raw_taxi_trips",
        "ingestion.raw_vehicles",
        "ingestion.raw_drivers",
        "ingestion.ride_requests",
    ]

    DISPATCH_TABLES: list[str] = [
        "dispatch.trip_summaries",
        "dispatch.dispatch_recommendations",
        "dispatch.zone_hotspots",
        "dispatch.dispatch_demand_forecasts",
        "dispatch.driver_shift_assignments",
    ]

    ALL_TABLES: list[str] = INGESTION_TABLES + DISPATCH_TABLES

    # Tables required for schema creation (subset that must exist).
    REQUIRED_TABLES: list[str] = [
        "ingestion.raw_taxi_trips",
        "ingestion.raw_vehicles",
        "ingestion.raw_drivers",
        "ingestion.ride_requests",
        "dispatch.zone_hotspots",
        "dispatch.dispatch_demand_forecasts",
        "dispatch.driver_shift_assignments",
    ]

    # Columns that may need migration onto raw_taxi_trips.
    _MIGRATION_COLUMNS: dict[str, str] = {
        "pickup_datetime": "TIMESTAMP WITH TIME ZONE",
        "dropoff_datetime": "TIMESTAMP WITH TIME ZONE",
        "passenger_count": "INT",
    }

    def __init__(self, project_root: Path) -> None:
        self._project_root = project_root

    @property
    def _migration_path(self) -> Path:
        return (
            self._project_root
            / "migrations"
            / "20260623103000_dispatch_demo_schema.sql"
        )

    def ensure_schema(self, db: DBInterface) -> None:
        """Ensure that the required tables exist, creating them if necessary."""
        session = db.SessionLocal()
        try:
            missing: list[str] = []
            for table_name in self.REQUIRED_TABLES:
                exists = session.execute(
                    text("SELECT to_regclass(:table_name)"),
                    {"table_name": table_name},
                ).scalar_one_or_none()
                if exists is None:
                    missing.append(table_name)

            if missing:
                if not self._migration_path.exists():
                    raise FileNotFoundError(
                        f"Migration file not found: {self._migration_path}"
                    )
                schema_sql = self._migration_path.read_text()
                session.execute(text(schema_sql))
                session.commit()
                logger.info(
                    "Created missing tables from migration",
                    extra={
                        "extra_fields": {
                            "migration_path": str(self._migration_path),
                            "tables_created": missing,
                        }
                    },
                )

            # Column-level migration for raw_taxi_trips
            raw_trip_columns = {
                row[0]
                for row in session.execute(
                    text(
                        "SELECT column_name FROM information_schema.columns "
                        "WHERE table_schema = 'ingestion' "
                        "AND table_name = 'raw_taxi_trips'"
                    )
                ).fetchall()
            }

            alter_statements: list[str] = []
            for col_name, col_type in self._MIGRATION_COLUMNS.items():
                if col_name not in raw_trip_columns:
                    alter_statements.append(
                        f"ALTER TABLE ingestion.raw_taxi_trips "
                        f"ADD COLUMN {col_name} {col_type}"
                    )

            for statement in alter_statements:
                session.execute(text(statement))

            if alter_statements:
                session.commit()
        finally:
            session.close()

    def reset_tables(self, db: DBInterface) -> None:
        """Truncate all ingestion and dispatch tables."""
        session = db.SessionLocal()
        try:
            for table_name in self.ALL_TABLES:
                session.execute(
                    text(f"TRUNCATE TABLE {table_name} RESTART IDENTITY CASCADE")
                )
            session.commit()
            logger.info(
                "All ingestion and dispatch tables truncated",
                extra={
                    "extra_fields": {
                        "table_count": len(self.ALL_TABLES),
                    }
                },
            )
        finally:
            session.close()

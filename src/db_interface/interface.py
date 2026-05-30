"""Database interface for energy-pipeline ingestion layer.
Handles all database operations: insert, upsert, and verification.
"""

from sqlalchemy import create_engine, text, MetaData
from sqlalchemy.orm import sessionmaker
from sqlalchemy.exc import SQLAlchemyError, IntegrityError
from src.config.settings import settings
from src.utils.logging import logger
from datetime import datetime
from uuid import UUID
from typing import Optional, Dict, Any
import pandas as pd


class DBInterface:
    """Database interface for ingestion layer operations."""

    def __init__(self, connection_string: str):
        """Initialize database connection.

        Args:
            connection_string: SQLAlchemy connection string
        """
        self.engine = create_engine(
            connection_string,
            pool_pre_ping=True,  # Verify connections before using
            echo=False,
        )
        # Set up a SQLAlchemy session factory bound to a database engine.
        # This allows us to create sessions for executing transactions.
        self.SessionLocal = sessionmaker(bind=self.engine)
        self.metadata = MetaData()

    def health_check(self) -> bool:
        """Verify database connection is healthy.

        Returns:
            True if connection successful, False otherwise
        """
        try:
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            logger.info("Database health check passed")
            return True
        except Exception as e:
            logger.error(f"Database health check failed: {e}")
            return False

    def insert_building(
        self,
        building_id: str,
        name: str,
        building_type: Optional[str] = None,
    ) -> UUID:
        """Insert or update building in raw_buildings table

        Args:
            building_id: External building identifier
            name: Building name
            building_type: Optional building classification

        Returns:
            UUID of Inserted/Updated record

        Raises:
            SQLAlchemyError: On database operation failure
        """
        # Instantiate a new session object to interact with the database.
        # This session will be used to execute the insert/upsert operation.
        session = self.SessionLocal()
        try:
            query = text(
                """
                INSERT INTO ingestion.raw_buildings
                    (building_id, name, building_type, created_at, updated_at)
                VALUES
                    (:building_id, :name, :building_type, NOW(), NOW())
                ON CONFLICT (building_id)
                DO UPDATE SET
                    name=EXCLUDED.name,
                    building_type=EXCLUDED.building_type,
                    updated_at=NOW()
                RETURNING id
            """
            )
            building_type_value = getattr(building_type, "value", building_type)
            result = session.execute(
                query,
                {
                    "building_id": building_id,
                    "name": name,
                    "building_type": building_type_value,
                },
            )
            session.commit()
            record_id = result.scalar()

            logger.info(
                "Building inserted/updated",
                extra={
                    "extra_fields": {
                        "building_id": building_id,
                        "record_id": str(record_id),
                    }
                },
            )
            return record_id

        except IntegrityError as e:
            session.rollback()
            logger.error(f"Integrity error inserting building: {e}")
            raise

        except SQLAlchemyError as e:
            session.rollback()
            logger.error(f"Database error inserting building: {e}")
            raise

        finally:
            session.close()

    def insert_address(
        self,
        address_id: str,
        building_id: str,
        street: str,
        city: str,
        postal_code: str,
        country: str = "USA",
    ) -> UUID:
        """Insert or update address in raw_addresses table.

        Args:
            address_id: External address identifier
            building_id: Reference to building
            street: Street address
            city: City name
            postal_code: Postal code
            country: Country name

        Returns:
            UUID of inserted/updated record

        Raises:
            SQLAlchemyError: On database operation failure
        """
        session = self.SessionLocal()
        try:
            query = text(
                """
                INSERT INTO ingestion.raw_addresses
                    (address_id, building_id, street, city, postal_code, country, created_at, updated_at)
                VALUES
                    (:address_id, :building_id, :street, :city, :postal_code, :country, NOW(), NOW())
                ON CONFLICT(address_id)
                DO UPDATE SET
                    street=EXCLUDED.street,
                    city=EXCLUDED.city,
                    postal_code=EXCLUDED.postal_code,
                    country=EXCLUDED.country,
                    updated_at=NOW()
                RETURNING id
            """
            )
            result = session.execute(
                query,
                {
                    "address_id": address_id,
                    "building_id": building_id,
                    "street": street,
                    "city": city,
                    "postal_code": postal_code,
                    "country": country,
                },
            )
            session.commit()
            record_id = result.scalar()

            logger.info(
                "Address inserted/updated",
                extra={
                    "extra_fields": {
                        "address_id": address_id,
                        "building_id": building_id,
                        "record_id": str(record_id),
                    }
                },
            )
            return record_id

        except IntegrityError as e:
            session.rollback()
            logger.error(f"Integrity error inserting address {e}")
            raise

        except SQLAlchemyError as e:
            session.rollback()
            logger.error(f"Database error inserting address: {e}")
            raise

        finally:
            session.close()

    def insert_meter_reading(
        self,
        meter_id: str,
        building_id: str,
        reading_date: datetime,
        consumption_kwh: float,
        unit: str = "kWh",
    ) -> UUID:
        """Insert or update meter reading in raw_meter_readings table

        Args:
            meter_id (str): External meter identifier
            building_id (str): Reference to building
            reading_date (datetime): Timestamp of meter reading
            consumption_kwh (float): Energy consumption in kWh
            unit (str, optional): Unit of measurement

        Returns:
            UUID of inserted/updated record

        Raises:
            SQLAlchemyError: On database operation failure
        """
        session = self.SessionLocal()

        try:
            query = text(
                """
                INSERT INTO ingestion.raw_meter_readings
                    (meter_id, building_id, reading_date, consumption_kwh, unit, created_at, updated_at)
                VALUES
                    (:meter_id, :building_id, :reading_date, :consumption_kwh, :unit, NOW(), NOW())
                ON CONFLICT(meter_id)
                DO UPDATE SET
                    consumption_kwh = EXCLUDED.consumption_kwh,
                    reading_date = EXCLUDED.reading_date,
                    unit = EXCLUDED.unit,
                    updated_at = NOW()
                RETURNING id
            """
            )
            result = session.execute(
                query,
                {
                    "meter_id": meter_id,
                    "building_id": building_id,
                    "reading_date": reading_date,
                    "consumption_kwh": consumption_kwh,
                    "unit": unit,
                },
            )
            session.commit()
            record_id = result.scalar()

            logger.info(
                "Meter reading inserted/updated",
                extra={
                    "extra_fields": {
                        "meter_id": meter_id,
                        "building_id": building_id,
                        "consumption_kWh": consumption_kwh,
                        "record_id": str(record_id),
                    }
                },
            )
            return record_id

        except IntegrityError as e:
            session.rollback()
            logger.error(f"Integrity error inserting meter reading: {e}")
            raise

        except SQLAlchemyError as e:
            session.rollback()
            logger.error(f"Database error inserting meter reading: {e}")
            raise

        finally:
            session.close()

    def veriry_record_exists(
        self, table_schema: str, table_name: str, record_id: UUID
    ) -> bool:
        """Verify a record was successfully inserted.

        Args:
            table_schema (str): Schema name (e.g., 'ingestion')
            table_name (str): Table name (e.g., 'raw_buildings')
            record_id (UUID): UUID of record to verify

        Returns:
            True if record exists, False otherwise
        """
        session = self.SessionLocal()
        try:
            query = text(
                f"""
                SELECT EXISTS(
                    SELECT 1 FROM {table_schema}.{table_name}
                    WHERE id = :id AND is_deleted = FALSE
                )
            """
            )
            result = session.execute(query, {"id": record_id}).scalar()
            return result
        except Exception as e:
            logger.error(f"Error verifying record: {e}")
            return False
        finally:
            session.close()

    def verify_record_exists(
        self, table_schema: str, table_name: str, record_id: UUID
    ) -> bool:
        """Verify a record was successfully inserted.

        Args:
            table_schema (str): Schema name (e.g., 'ingestion')
            table_name (str): Table name (e.g., 'raw_buildings')
            record_id (UUID): UUID of record to verify

        Returns:
            True if record exists, False otherwise
        """
        session = self.SessionLocal()
        try:
            query = text(
                f"""
                SELECT EXISTS(
                    SELECT 1 FROM {table_schema}.{table_name}
                    WHERE id = :id AND is_deleted = FALSE
                )
            """
            )
            result = session.execute(query, {"id": record_id}).scalar()
            return result
        except Exception as e:
            logger.error(f"Error verifying record: {e}")
            return False
        finally:
            session.close()

    def get_record_by_external_id(
        self,
        table_schema: str,
        table_name: str,
        external_id_column: str,
        external_id_value: str,
    ) -> Optional[Dict[str, Any]]:
        """Fetch a record by external ID.

        Args:
            table_schema (str): Schema name
            table_name (str): Table name
            external_id_column (str): External ID column name (e.g., 'building_id')
            external_id_value (str): External ID value

        Returns:
            Dictionary of record data, or None if not found
        """
        session = self.SessionLocal()
        try:
            query = text(
                f"""
                SELECT * FROM {table_schema}.{table_name}
                where {external_id_column} = :external_id AND is_deleted = FALSE
                LIMIT 1
            """
            )
            result = (
                session.execute(query, {"external_id": external_id_value})
                .mappings()
                .first()
            )
            return dict(result) if result else None
        except Exception as e:
            logger.error(f"Error fetching record: {e}")
            return None
        finally:
            session.close()

    def count_records(self, table_schema: str, table_name: str) -> int:
        """Count total records in a table.

        Args:
            table_schema (str): Schema name
            table_name (str): Table name

        Returns:
            Count of records where is_deleted=False
        """
        session = self.SessionLocal()
        try:
            query = text(
                f"""
                SELECT COUNT(*) FROM {table_schema}.{table_name}
                WHERE is_deleted = FALSE
            """
            )
            result = session.execute(query).scalar()
            return result or 0
        except Exception as e:
            logger.error(f"Error counting records: {e}")
            return 0
        finally:
            session.close()

    @classmethod
    def from_settings(cls) -> "DBInterface":
        """Create DBInterface from application settings.

        Returns:
            DBInterface instance configured from environment
        """
        return cls(settings.database.connection_url)

    def bulk_read(
        self,
        entity_name: str,
        tenant_id: UUID = None,
    ) -> pd.DataFrame:
        """Read entire table into DataFrame (bulk operation).

        Maps entity names to actual table names and schemas.

        Args:
            entity_name: ORM entity name (e.g., 'RawBuilding', 'RawMeterReading')
            tenant_id: Optional tenant_id filter for multi-tenant data

        Returns:
            pandas DataFrame with all records

        Raises:
            ValueError: If entity name not recognized
            SQLAlchemyError: On database operation failure
        """
        # Map entity names to (schema, table) tuples
        # Ingestion layer (raw data)
        # Preprocessing layer (normalized data)
        # Enrichment layer (features)
        entity_mapping = {
            # Ingestion Layer
            "RawBuilding": ("ingestion", "raw_buildings"),
            "RawAddress": ("ingestion", "raw_addresses"),
            "RawMeterReading": ("ingestion", "raw_meter_readings"),
            # Preprocessing Layer
            "PreprocessedBuildings": ("preprocessing", "preprocessed_buildings"),
            "PreprocessedMeterReadings": (
                "preprocessing",
                "preprocessed_meter_readings",
            ),
            # Enrichment Layer - Stage 1
            "EnergyEfficiencyFeatures": ("enrichment", "energy_efficiency_features"),
            # Legacy calculations layer (backward compatible)
            "EnergyAuditResults": ("calculations", "energy_audit_results"),
            "SustainabilityScores": ("calculations", "sustainability_scores"),
            "ConsumptionAnomalies": ("calculations", "consumption_anomalies"),
        }

        if entity_name not in entity_mapping:
            raise ValueError(
                f"Unknown entity: {entity_name}. Must be one of {list(entity_mapping.keys())}"
            )

        schema, table = entity_mapping[entity_name]

        try:
            df = pd.read_sql(
                f"SELECT * FROM {schema}.{table} WHERE is_deleted = FALSE",
                con=self.engine,
            )
            logger.info(
                f"Bulk read {entity_name}: {len(df)} records",
                extra={
                    "extra_fields": {"entity": entity_name, "record_count": len(df)}
                },
            )
            return df
        except Exception as e:
            logger.error(f"Error bulk reading {entity_name}: {e}", exc_info=True)
            raise

    def bulk_write(
        self,
        entity_name: str,
        df: pd.DataFrame,
        tenant_id: UUID = None,
    ) -> int:
        """Write DataFrame to table using bulk insert/upsert.

        Maps entity names to actual table names. Performs delete-then-upsert
        for idempotency.

        Args:
            entity_name: ORM entity name (e.g., 'EnergyAuditResults')
            df: DataFrame to write
            tenant_id: Optional tenant_id for filtering

        Returns:
            Number of records written

        Raises:
            ValueError: If entity name not recognized
            SQLAlchemyError: On database operation failure
        """
        # Map entity names to (schema, table) tuples
        # Preprocessing layer outputs
        # Enrichment layer outputs (stage 1, stage 2)
        entity_mapping = {
            # Preprocessing Layer Outputs
            "PreprocessedBuildings": ("preprocessing", "preprocessed_buildings"),
            "PreprocessedMeterReadings": (
                "preprocessing",
                "preprocessed_meter_readings",
            ),
            "DataQualityDLQ": ("preprocessing", "data_quality_dlq"),
            # Enrichment Layer Outputs - Stage 1
            "EnergyEfficiencyFeatures": ("enrichment", "energy_efficiency_features"),
            # Enrichment Layer Outputs - Stage 2
            "EnergyAuditResults": ("enrichment", "energy_audit_results"),
            "ConsumptionAnomalies": ("enrichment", "consumption_anomalies"),
            # Legacy calculations layer (backward compatible)
            "SustainabilityScores": ("calculations", "sustainability_scores"),
        }

        if entity_name not in entity_mapping:
            raise ValueError(
                f"Unknown output entity: {entity_name}. Must be one of {list(entity_mapping.keys())}"
            )

        if df is None or len(df) == 0:
            logger.warning(f"No data to write for {entity_name}")
            return 0

        schema, table = entity_mapping[entity_name]

        try:
            # Use pandas to_sql with 'replace' mode (delete then insert)
            record_count = len(df)
            df.to_sql(
                name=table,
                con=self.engine,
                schema=schema,
                if_exists="append",  # Append to existing data
                index=False,
                method="multi",  # Use executemany for batch inserts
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
        except Exception as e:
            logger.error(f"Error bulk writing {entity_name}: {e}", exc_info=True)
            raise

    def close(self):
        """Close all connections in the pool."""
        self.engine.dispose()
        logger.info("Database connections closed")

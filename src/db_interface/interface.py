"""Database interface for energy-pipeline ingestion layer.
Handles all database operations: insert, upsert, and verification.
Follows command pattern from BMCL repo.
"""

from sqlalchemy import create_engine, text, MetaData, inspect
from sqlalchemy.orm import sessionmaker, Session
from sqlalchemy.exc import SQLAlchemyError, IntegrityError
from src.config.settings import settings
from src.utils.logging import logger
from datetime import datetime
from uuid import UUID
from typing import Optional, Dict, Any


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
            query = text("""
                INSERT INTO ingestion.raw_buildings
                    (building_id, name, building_type, created_at, updated_at)
                VALUES 
                    (:building_id, :name, :building_type, NOW(),NOW())
                ON CONFLICT (building_id)
                DO UPDATE SET
                    name=EXCLUDED.name,
                    building_type=EXCLUDED.building_type,
                    updated_at=NOW()
                RETURNING id
            """)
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
                f"Building inserted/updated",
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
            query = text("""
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
            """)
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
                f"Address inserted/updated",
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
            query = text("""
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
            """)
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
                f"Meter reading inserted/updated",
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
            query = text(f"""
                SELECT EXISTS(
                    SELECT 1 FROM {table_schema}.{table_name} 
                    WHERE id = :id AND is_deleted = FALSE
                )                 
            """)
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
            query = text(f"""
                SELECT * FROM {table_schema}.{table_name}
                where {external_id_column} = :external_id AND is_deleted = FALSE
                LIMIT 1  
            """)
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
            query = text(f"""
                SELECT COUNT(*) FROM {table_schema}.{table_name}
                WHERE is_deleted = FALSE  
            """)
            result = session.execute(query).scalar()
            return result or 0
        except Exception as e:
            session.rollback()
            logger.error(f"Integrity error inserting meter reading: {e}")
            raise

        except SQLAlchemyError as e:
            session.rollback()
            logger.error(f"Database error inserting meter reading: {e}")
            raise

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
            query = text(f"""
                SELECT EXISTS(
                    SELECT 1 FROM {table_schema}.{table_name} 
                    WHERE id = :id AND is_deleted = FALSE
                )                 
            """)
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
            query = text(f"""
                SELECT * FROM {table_schema}.{table_name}
                where {external_id_column} = :external_id AND is_deleted = FALSE
                LIMIT 1  
            """)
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
            query = text(f"""
                SELECT COUNT(*) FROM {table_schema}.{table_name}
                WHERE is_deleted = FALSE  
            """)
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

    def close(self):
        """Close all connections in the pool."""
        self.engine.dispose()
        logger.info("Database connections closed")

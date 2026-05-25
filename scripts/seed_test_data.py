"""Seed test data into the energy pipeline ingestion layer."""

from datetime import datetime, timedelta
import random
import sys
from pathlib import Path
from src.db_interface.interface import DBInterface
from src.utils.logging import logger

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def generate_test_data(num_buildings: int = 5, readings_per_meter: int = 10):
    """Generate synthetic test data.

    Args:
        num_buildings: Number of buildings to generate
        readings_per_meter: Number of meter readings per building
    """
    db = DBInterface.from_settings()

    # Verify database connection
    if not db.health_check():
        logger.error("Cannot connect to database")
        return

    building_ids = []
    meter_ids = []

    logger.info("Starting test data generation")

    try:
        # Generate buildings
        for i in range(num_buildings):
            building_id = f"BLDG-{i+1:05d}"
            name = f"Test Building {i+1}"
            building_type = random.choice(
                ["office", "residential", "industrial", "retail"]
            )

            try:
                db.insert_building(building_id, name, building_type)
                building_ids.append(building_id)
                logger.info(f"Created building: {building_id}")
            except Exception as e:
                logger.error(f"Failed to create building: {e}")

        # Generate addresses for each building
        for building_id in building_ids:
            address_id = f"ADDR-{building_id}"
            street = f"{random.randint(100, 999)} Main Street"
            city = random.choice(
                ["Berlin", "Frankfurt", "Munich", "Dresden", "Hamburg"]
            )
            postal_code = f"{random.randint(10000, 99999)}"
            country = "Germany"

            try:
                db.insert_address(
                    address_id, building_id, street, city, postal_code, country
                )
                logger.info(f"Created address: {address_id}")
            except Exception as e:
                logger.error(f"Failed to create address: {e}")

        # Generate meter readings
        now = datetime.utcnow()
        for building_id in building_ids:
            meter_id = f"MTR-{building_id}"
            meter_ids.append(meter_id)

            for j in range(readings_per_meter):
                reading_date = now - timedelta(days=readings_per_meter - j)
                consumption_kwh = round(random.uniform(500, 3000), 2)

                try:
                    db.insert_meter_reading(
                        meter_id, building_id, reading_date, consumption_kwh
                    )
                except Exception as e:
                    logger.error(f"Failed to create meter reading: {e}")

            logger.info(f"Created {readings_per_meter} meter readings for {meter_id}")

        # Print statistics
        logger.info("Data generation complete!")
        logger.info(f"Buildings: {db.count_records('ingestion', 'raw_buildings')}")
        logger.info(f"Addresses: {db.count_records('ingestion', 'raw_addresses')}")
        logger.info(
            f"Meter readings: {db.count_records('ingestion', 'raw_meter_readings')}"
        )

    except Exception as e:
        logger.error(f"Error during data generation: {e}", exc_info=True)
    finally:
        db.close()


if __name__ == "__main__":
    import sys

    num_buildings = int(sys.argv[1]) if len(sys.argv) > 1 else 5
    readings_per_meter = int(sys.argv[2]) if len(sys.argv) > 2 else 30

    generate_test_data(num_buildings, readings_per_meter)

from src.db_interface.interface import DBInterface
from src.models.sqlalchemy_models import RawBuilding
import logging

logger = logging.getLogger(__name__)


def handle_building_created(payload: dict, db_interface: DBInterface):
    """Handler for building create events."""
    try:
        building_data = {
            "building_id": payload["building_id"],
            "name": payload["name"],
            "building_type": payload.get("building_type"),
        }
        db_interface.upsert_raw_data(
            RawBuilding, building_data, unique_key="building_id"
        )
        logger.info(f"Building {payload['building_id']} ingested")
    except Exception as e:
        logger.error(f"Failed to ingest building: {e}")
        raise e

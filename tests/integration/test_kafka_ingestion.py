import pytest
import json
from src.kafka_consumer.consumer import KafkaConsumerService
from src.kafka_consumer.handlers.building_handler import handle_building_created
from src.db_interface.interface import DBInterface
from src.models.sqlalchemy_models import RawBuilding


@pytest.fixture
def db_interface(test_db):
    return DBInterface(test_db)


@pytest.fixture
def sample_building_message():
    return {
        "event_type": "building.created",
        "id": "123e4567-e89b-12d3-a456-426614174000",
        "building_id": "BLDG-001",
        "name": "Test Building",
        "building_type": "office",
        "created_at": "2024-06-01T12:00:00Z",
    }


@pytest.fixture
def test_building_ingestion(sample_building_message, db_interface):
    """Test: Kafka message → DB ingestion"""
    handle_building_created(sample_building_message, db_interface)

    session = db_interface.SessionLocal()
    try:
        building = (
            session.query(RawBuilding)
            .filter(RawBuilding.building_id == sample_building_message["building_id"])
            .first()
        )
        assert building is not None
        assert building.name == sample_building_message["name"]
    except Exception as e:
        session.rollback()
        raise e
    finally:
        session.close()


@pytest.fixture
def test_building_upsert(db_interface, sample_building_message):
    """Test: Kafka message updates existing building"""
    handle_building_created(sample_building_message, db_interface)

    session = db_interface.SessionLocal()
    try:
        updated_building_name = sample_building_message["name"] + " Updated"
        handle_building_created(
            {**sample_building_message, "name": updated_building_name}, db_interface
        )
        building = (
            session.query(RawBuilding)
            .filter(RawBuilding.building_id == sample_building_message["building_id"])
            .all()
        )
        assert len(building) == 1
        assert building[0].name == updated_building_name

    except Exception as e:
        session.rollback()
        raise e
    finally:
        session.close()

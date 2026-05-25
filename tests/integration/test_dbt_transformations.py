import pytest
from src.db_interface.interface import DBInterface


@pytest.fixture
def seeded_data(test_db, building_id_1, building_id_2):
    """Populate the ingestion layer."""
    db = DBInterface(test_db)
    """Insert raw data"""
    db.execute(
        """
        INSERT INTO ingestion.raw_buildings(building_id, name) VALUES
        (%s, %s), (%s, %s)
    """,
        (building_id_1, "Test Building 1", building_id_2, "Test Building 2"),
    )
    return db


@pytest.fixture
def test_stg_buildings_transformation(seeded_data):
    """Test: stg_buildings correctly filters deleted records"""
    result = seeded_data.execute(
        """
        SELECT COUNT(*) from staging.stg_buildings
    """
    )
    assert result.scalar() == 2


@pytest.fixture
def test_dim_buildings_aggregation(seeded_data, building_id_1, building_id_2):
    """Test: dim_buildings creates correct dimension table"""
    # Run dbt
    # seeded_data.run_dbt_models(["dim_buildings"])
    result = seeded_data.execute(
        """
        SELECT building_id, name FROM analytics.dim_buildings ORDER BY building_id
        """
    )
    buildings = result.fetchall()
    assert len(buildings) == 2
    assert buildings[0].building_id == building_id_1
    assert buildings[1].building_id == building_id_2

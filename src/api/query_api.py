"""FastAPI data query endpoints for energy-pipeline."""

from fastapi import FastAPI, Query, HTTPException, Depends
from sqlalchemy import text
from typing import Optional
from src.db_interface.interface import DBInterface
from src.utils.logging import logger

# Initialize app
app = FastAPI(
    title="Energy Data Pipeline API",
    description="Query endpoint for ingestion layer data",
    version="1.0.0",
)


# Dependency for database access
def get_db_interface() -> DBInterface:
    """Get database interface instance."""
    return DBInterface.from_settings()


@app.get("/health")
async def health():
    """Health check endpoint."""
    return {"status": "healthy", "service": "energy-pipeline-api"}


@app.get("/buildings")
async def get_buildings(
    db: DBInterface = Depends(get_db_interface),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Get list of buildings from ingestion layer.

    Args:
        limit: Number of records to return (max 1000)
        offset: Number of records to skip

    Returns:
        List of buildings with metadata
    """
    try:
        session = db.SessionLocal()
        results = (
            session.execute(
                text(
                    """
                SELECT id, building_id, name, building_type, created_at
                FROM ingestion.raw_buildings
                WHERE is_deleted = FALSE
                ORDER BY created_at DESC
                LIMIT :limit OFFSET :offset
            """
                ),
                {"limit": limit, "offset": offset},
            )
            .mappings()
            .all()
        )
        session.close()

        logger.info(
            f"Retrieved {len(results)} buildings",
            extra={"extra_fields": {"limit": limit, "offset": offset}},
        )

        return {
            "data": [dict(row) for row in results],
            "count": len(results),
            "limit": limit,
            "offset": offset,
        }
    except Exception as e:
        logger.error(f"Error fetching buildings: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/buildings/{building_id}")
async def get_building(
    building_id: str,
    db: DBInterface = Depends(get_db_interface),
):
    """Get specific building by building_id.

    Args:
        building_id: External building identifier

    Returns:
        Building data with related addresses and meter readings
    """
    try:
        # Get building
        building = db.get_record_by_external_id(
            "ingestion", "raw_buildings", "building_id", building_id
        )

        if not building:
            raise HTTPException(
                status_code=404, detail=f"Building {building_id} not found"
            )

        # Get addresses
        session = db.SessionLocal()
        addresses = (
            session.execute(
                text(
                    """
                SELECT id, address_id, street, city, postal_code, country
                FROM ingestion.raw_addresses
                WHERE building_id = :building_id AND is_deleted = FALSE
            """
                ),
                {"building_id": building_id},
            )
            .mappings()
            .all()
        )

        # Get meter readings
        meters = (
            session.execute(
                text(
                    """
                SELECT meter_id, reading_date, consumption_kwh, unit
                FROM ingestion.raw_meter_readings
                WHERE building_id = :building_id AND is_deleted = FALSE
                ORDER BY reading_date DESC
                LIMIT 30
            """
                ),
                {"building_id": building_id},
            )
            .mappings()
            .all()
        )

        session.close()

        logger.info(
            "Retrieved building data",
            extra={"extra_fields": {"building_id": building_id}},
        )

        return {
            "building": dict(building),
            "addresses": [dict(row) for row in addresses],
            "recent_meters": [dict(row) for row in meters],
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error fetching building: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/meters/stats")
async def get_meter_stats(
    building_id: Optional[str] = Query(None),
    db: DBInterface = Depends(get_db_interface),
):
    """Get consumption statistics for meter readings.

    Args:
        building_id: Optional filter by building_id

    Returns:
        Statistics on consumption
    """
    try:
        session = db.SessionLocal()

        where_clause = ""
        params = {}
        if building_id:
            where_clause = "WHERE building_id = :building_id"
            params["building_id"] = building_id

        stats = (
            session.execute(
                text(
                    f"""
                SELECT
                    COUNT(*) as total_readings,
                    AVG(consumption_kwh) as avg_consumption,
                    MIN(consumption_kwh) as min_consumption,
                    MAX(consumption_kwh) as max_consumption,
                    SUM(consumption_kwh) as total_consumption
                FROM ingestion.raw_meter_readings
                {where_clause} AND is_deleted = FALSE
            """
                ),
                params,
            )
            .mappings()
            .first()
        )

        session.close()

        logger.info(
            "Retrieved meter statistics",
            extra={"extra_fields": {"building_id": building_id or "all"}},
        )

        return dict(stats) if stats else {"error": "No data found"}
    except Exception as e:
        logger.error("Error fetching meter stats: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/ingestion/stats")
async def get_ingestion_stats(
    db: DBInterface = Depends(get_db_interface),
):
    """Get ingestion layer statistics.

    Returns:
        Count of records in each table
    """
    try:
        return {
            "buildings": db.count_records("ingestion", "raw_buildings"),
            "addresses": db.count_records("ingestion", "raw_addresses"),
            "meter_readings": db.count_records("ingestion", "raw_meter_readings"),
        }
    except Exception as e:
        logger.error(f"Error fetching ingestion stats: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# Run with: uvicorn src.api.query_api:app --host 0.0.0.0 --port 8000
# Docs available at: http://localhost:8000/docs

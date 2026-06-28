"""FastAPI data query endpoints for vehicle dispatch analytics."""

from typing import Optional

from fastapi import Depends, FastAPI, HTTPException, Query
from sqlalchemy import text

from src.db_interface.interface import DBInterface
from src.utils.logging import logger

app = FastAPI(
    title="Vehicle Dispatch Analytics API",
    description="Query endpoint for dispatch analytics data",
    version="1.0.0",
)


# Dependency for database access
def get_db_interface() -> DBInterface:
    """Get database interface instance."""
    return DBInterface.from_settings()


@app.get("/health")
async def health():
    """Health check endpoint."""
    return {"status": "healthy", "service": "nyc-taxi-dispatch-analytics-api"}


@app.get("/trips")
async def get_trips(
    db: DBInterface = Depends(get_db_interface),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """Get list of taxi trips from the ingestion layer.

    Args:
        limit: Number of records to return (max 1000)
        offset: Number of records to skip

    Returns:
        List of trips with metadata
    """
    session = db.SessionLocal()
    try:
        results = (
            session.execute(
                text(
                    """
                SELECT id, trip_id, vehicle_id, driver_id, pickup_zone, dropoff_zone, created_at
                FROM ingestion.raw_taxi_trips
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

        logger.info(
            f"Retrieved {len(results)} trips",
            extra={"extra_fields": {"limit": limit, "offset": offset}},
        )

        return {
            "data": [dict(row) for row in results],
            "count": len(results),
            "limit": limit,
            "offset": offset,
        }
    except Exception as e:
        logger.error(f"Error fetching trips: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        session.close()


@app.get("/trips/{trip_id}")
async def get_trip(
    trip_id: str,
    db: DBInterface = Depends(get_db_interface),
):
    """Get a specific trip by trip_id.

    Args:
        trip_id: External trip identifier

    Returns:
        Trip data with derived analytics and related dispatch metadata
    """
    session = db.SessionLocal()
    try:
        trip = (
            session.execute(
                text(
                    """
                SELECT *
                FROM ingestion.raw_taxi_trips
                WHERE trip_id = :trip_id AND is_deleted = FALSE
            """
                ),
                {"trip_id": trip_id},
            )
            .mappings()
            .first()
        )

        logger.info(
            "Retrieved trip data",
            extra={"extra_fields": {"trip_id": trip_id}},
        )

        if not trip:
            raise HTTPException(status_code=404, detail=f"Trip {trip_id} not found")

        return {"trip": dict(trip)}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error fetching trip: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        session.close()


@app.get("/dispatch/stats")
async def get_dispatch_stats(
    zone_id: Optional[str] = Query(None),
    db: DBInterface = Depends(get_db_interface),
):
    """Get dispatch statistics.

    Args:
        zone_id: Optional filter by zone_id

    Returns:
        Statistics on trips and demand
    """
    session = db.SessionLocal()
    try:
        where_clause = ""
        params = {}
        if zone_id:
            where_clause = "WHERE pickup_zone = :zone_id OR dropoff_zone = :zone_id"
            params["zone_id"] = zone_id

        stats = (
            session.execute(
                text(
                    f"""
                SELECT
                    COUNT(*) as total_trips,
                    AVG(trip_distance_miles) as avg_trip_distance,
                    AVG(fare_amount) as avg_fare,
                    SUM(fare_amount) as total_fare
                FROM ingestion.raw_taxi_trips
                {where_clause}
                {'AND' if where_clause else 'WHERE'} is_deleted = FALSE
            """
                ),
                params,
            )
            .mappings()
            .first()
        )

        logger.info(
            "Retrieved dispatch statistics",
            extra={"extra_fields": {"zone_id": zone_id or "all"}},
        )

        return dict(stats) if stats else {"error": "No data found"}
    except Exception as e:
        logger.error(f"Error fetching dispatch stats: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        session.close()


@app.get("/analytics/stats")
async def get_analytics_stats(
    db: DBInterface = Depends(get_db_interface),
):
    """Get dispatch analytics statistics.

    Returns:
        Count of records in each dispatch table
    """
    try:
        trips_df = db.bulk_read("TaxiTrip")
        vehicles_df = db.bulk_read("VehicleProfile")
        drivers_df = db.bulk_read("DriverProfile")
        zones_df = db.bulk_read("DispatchZone")

        logger.info(
            "Retrieved analytics statistics",
            extra={
                "extra_fields": {
                    "trips_count": len(trips_df),
                    "vehicles_count": len(vehicles_df),
                    "drivers_count": len(drivers_df),
                    "zones_count": len(zones_df),
                }
            },
        )

        return {
            "trips": len(trips_df),
            "vehicles": len(vehicles_df),
            "drivers": len(drivers_df),
            "zones": len(zones_df),
        }
    except Exception as e:
        logger.error(f"Error fetching analytics stats: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# Run with: uvicorn src.api.query_api:app --host 0.0.0.0 --port 8000
# Docs available at: http://localhost:8000/docs

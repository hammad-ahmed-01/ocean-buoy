import logging
import sqlite3
from contextlib import asynccontextmanager, closing
from datetime import datetime
from typing import Annotated

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

from database import (
    DATABASE_PATH,
    connect_database,
    migrate_database,
    needs_migration,
)


SELECT_TELEMETRY = """
    SELECT id, received_at, buoy_id, seq, uptime_ms,
           water_temp_c, latitude, longitude, accel_z_m_s2,
           schema_version, boot_id, observed_at
    FROM telemetry
"""

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app):
    if DATABASE_PATH.exists():
        try:
            query_database(SELECT_TELEMETRY + "LIMIT 1")
        except HTTPException:
            logger.warning("Database not ready at startup; will retry on request")
    yield


app = FastAPI(title="Ocean Buoy Telemetry API", lifespan=lifespan)


class HealthResponse(BaseModel):
    status: str


class StoredTelemetry(BaseModel):
    id: int
    received_at: datetime
    buoy_id: str
    seq: int
    uptime_ms: int
    water_temp_c: float
    latitude: float
    longitude: float
    accel_z_m_s2: float
    schema_version: int
    boot_id: str | None
    observed_at: datetime | None


def query_database(sql, params=()):
    try:
        with closing(connect_database(DATABASE_PATH, mode="ro")) as database:
            if needs_migration(database):
                with closing(connect_database(DATABASE_PATH, mode="rw")) as writer:
                    migrate_database(writer)

            database.row_factory = sqlite3.Row
            return [dict(row) for row in database.execute(sql, params)]
    except sqlite3.Error:
        logger.exception("Database query failed")
        raise HTTPException(status_code=503, detail="Database unavailable")


@app.get("/health", response_model=HealthResponse)
def health():
    query_database(SELECT_TELEMETRY + "LIMIT 1")
    return {"status": "ok"}


@app.get("/buoys", response_model=list[StoredTelemetry])
def list_buoys():
    return query_database(
        SELECT_TELEMETRY
        + """
        WHERE id IN (SELECT MAX(id) FROM telemetry GROUP BY buoy_id)
        ORDER BY buoy_id
        """
    )


@app.get("/buoys/{buoy_id}/telemetry", response_model=list[StoredTelemetry])
def buoy_telemetry(
    buoy_id: str,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
):
    readings = query_database(
        SELECT_TELEMETRY + "WHERE buoy_id = ? ORDER BY id DESC LIMIT ?",
        (buoy_id, limit),
    )

    if not readings:
        raise HTTPException(
            status_code=404, detail="No telemetry found for this buoy"
        )

    return readings

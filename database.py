import sqlite3
from pathlib import Path


DATABASE_PATH = Path(__file__).resolve().parent / "telemetry.db"
DATABASE_TIMEOUT_SECONDS = 5.0

IDENTITY_INDEX = "telemetry_v2_identity"

NEW_COLUMNS = {
    "schema_version": "INTEGER NOT NULL DEFAULT 1",
    "boot_id": "TEXT",
    "observed_at": "TEXT",
}

OBSERVATION_FIELDS = (
    "uptime_ms",
    "observed_at",
    "water_temp_c",
    "latitude",
    "longitude",
    "accel_z_m_s2",
)


def connect_database(path, mode="rwc"):
    return sqlite3.connect(
        f"{Path(path).resolve().as_uri()}?mode={mode}",
        uri=True,
        timeout=DATABASE_TIMEOUT_SECONDS,
    )


def table_columns(database):
    return {row[1] for row in database.execute("PRAGMA table_info(telemetry)")}


def needs_migration(database):
    columns = table_columns(database)
    if not columns:
        return False

    if not NEW_COLUMNS.keys() <= columns:
        return True

    index = database.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = ?",
        (IDENTITY_INDEX,),
    ).fetchone()
    return index is None


def migrate_database(database):
    with database:
        database.execute("BEGIN IMMEDIATE")
        database.execute(
            """
            CREATE TABLE IF NOT EXISTS telemetry (
                id INTEGER PRIMARY KEY,
                received_at TEXT NOT NULL,
                buoy_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                uptime_ms INTEGER NOT NULL,
                water_temp_c REAL NOT NULL,
                latitude REAL NOT NULL,
                longitude REAL NOT NULL,
                accel_z_m_s2 REAL NOT NULL
            )
            """
        )

        columns = table_columns(database)
        for name, definition in NEW_COLUMNS.items():
            if name not in columns:
                database.execute(
                    f"ALTER TABLE telemetry ADD COLUMN {name} {definition}"
                )

        database.execute(
            f"""
            CREATE UNIQUE INDEX IF NOT EXISTS {IDENTITY_INDEX}
            ON telemetry (buoy_id, boot_id, seq)
            WHERE schema_version = 2
            """
        )


def save_reading(database, received_at, reading):
    values = {
        "schema_version": 1,
        "boot_id": None,
        "observed_at": None,
        **reading,
        "received_at": received_at,
    }

    with database:
        cursor = database.execute(
            """
            INSERT INTO telemetry (
                received_at, buoy_id, seq, uptime_ms,
                water_temp_c, latitude, longitude, accel_z_m_s2,
                schema_version, boot_id, observed_at
            )
            VALUES (
                :received_at, :buoy_id, :seq, :uptime_ms,
                :water_temp_c, :latitude, :longitude, :accel_z_m_s2,
                :schema_version, :boot_id, :observed_at
            )
            ON CONFLICT (buoy_id, boot_id, seq) WHERE schema_version = 2
            DO NOTHING
            """,
            values,
        )

        if cursor.rowcount == 1:
            return "saved", []

        stored = database.execute(
            f"""
            SELECT {", ".join(OBSERVATION_FIELDS)} FROM telemetry
            WHERE schema_version = 2
              AND buoy_id = :buoy_id AND boot_id = :boot_id AND seq = :seq
            """,
            values,
        ).fetchone()

    conflicts = [
        field
        for field, stored_value in zip(OBSERVATION_FIELDS, stored)
        if stored_value != values[field]
    ]
    return ("conflict" if conflicts else "duplicate"), conflicts

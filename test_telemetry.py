import asyncio
import json
import logging
import sqlite3
import tempfile
import threading
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import api
import ingest
from database import connect_database, migrate_database, save_reading


BOOT_A = "3f2b8c1e-7a4d-4e9b-9c1a-5d6e7f8a9b0c"
BOOT_B = "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"

LEGACY_SCHEMA = """
    CREATE TABLE telemetry (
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
LEGACY_ROW = (
    7, "2026-12-30T19:55:05.207058+00:00", "buoy-001",
    6, 31153, 11.92, 54.37, 10.16, 9.309,
)

LEGACY = {
    "buoy_id": "buoy-001",
    "seq": 6,
    "uptime_ms": 31153,
    "water_temp_c": 11.92,
    "latitude": 54.37,
    "longitude": 10.16,
    "accel_z_m_s2": 9.309,
}
V2 = {
    **LEGACY,
    "schema_version": 2,
    "boot_id": BOOT_A,
    "seq": 1,
    "observed_at": "2026-12-31T01:00:00+05:00",
}


def api_get(path):
    messages = []

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message):
        messages.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "headers": [],
        "client": ("127.0.0.1", 50000),
        "server": ("127.0.0.1", 8001),
    }
    asyncio.run(api.app(scope, receive, send))
    body = b"".join(message.get("body", b"") for message in messages)
    return messages[0]["status"], json.loads(body)


class TelemetryTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "telemetry.db"

        patcher = mock.patch.object(api, "DATABASE_PATH", self.path)
        patcher.start()
        self.addCleanup(patcher.stop)

        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)

    def open_database(self):
        self.database = connect_database(self.path)
        self.addCleanup(self.database.close)
        return self.database

    def create_legacy_database(self):
        database = self.open_database()
        with database:
            database.execute(LEGACY_SCHEMA)
            database.execute(
                "INSERT INTO telemetry VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                LEGACY_ROW,
            )
        return database

    def create_database(self):
        migrate_database(self.open_database())

    def send(self, message, topic_buoy=None):
        if isinstance(message, bytes):
            payload = message
        else:
            payload = json.dumps(message).encode()
            topic_buoy = topic_buoy or message.get("buoy_id")
        topic = ingest.TOPIC.replace("+", topic_buoy or "buoy-001")
        ingest.on_message(
            None, self.database, SimpleNamespace(topic=topic, payload=payload)
        )

    def rows(self):
        return self.database.execute(
            "SELECT * FROM telemetry ORDER BY id"
        ).fetchall()

    def schema(self):
        return self.database.execute(
            "SELECT type, name, sql FROM sqlite_master ORDER BY name"
        ).fetchall()

    def assert_logged(self, text, message):
        logging.disable(logging.NOTSET)
        with self.assertLogs(level="INFO") as logs:
            self.send(message)
        logging.disable(logging.CRITICAL)
        self.assertIn(text, "\n".join(logs.output))

    def test_migration_preserves_legacy_rows_and_is_repeatable(self):
        self.create_legacy_database()
        migrate_database(self.database)
        first_schema = self.schema()
        migrate_database(self.database)

        self.assertEqual(self.schema(), first_schema)
        self.assertEqual(self.rows(), [LEGACY_ROW + (1, None, None)])

    def test_failed_migration_rolls_back(self):
        self.create_legacy_database()
        before = self.schema()
        broken = {"boot_id": "TEXT", "observed_at": "TEXT PRIMARY KEY"}

        with mock.patch("database.NEW_COLUMNS", broken):
            with self.assertRaises(sqlite3.Error):
                migrate_database(self.database)

        self.assertEqual(self.schema(), before)

    def test_concurrent_migration(self):
        self.create_legacy_database()
        barrier = threading.Barrier(6)
        errors = []

        def worker():
            with closing(connect_database(self.path)) as database:
                barrier.wait()
                migrate_database(database)

        def api_startup():
            barrier.wait()
            status, _ = api_get("/health")
            if status != 200:
                raise AssertionError(status)

        def run(target):
            try:
                target()
            except Exception as error:
                errors.append(error)

        threads = [
            threading.Thread(target=run, args=(target,))
            for target in [worker, api_startup] * 3
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        self.assertEqual(self.rows(), [LEGACY_ROW + (1, None, None)])
        self.assertEqual(
            sorted(row[0] for row in self.schema()), ["index", "table"]
        )

    def test_legacy_messages_are_append_only(self):
        self.create_database()
        self.send(LEGACY)
        self.send(LEGACY)

        rows = self.rows()
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0][9:], (1, None, None))

    def test_v2_saved_and_replay_ignored(self):
        self.create_database()
        self.assert_logged("Saved", V2)
        original = self.rows()
        self.assertEqual(
            original[0][9:], (2, BOOT_A, "2026-12-30T20:00:00.000000+00:00")
        )

        self.assert_logged("Ignored duplicate", V2)
        self.assert_logged(
            "Ignored duplicate",
            {
                **V2,
                "boot_id": BOOT_A.upper(),
                "observed_at": "2026-12-30T20:00:00.000Z",
            },
        )
        self.assertEqual(self.rows(), original)

    def test_conflict_preserves_original(self):
        self.create_database()
        self.send(V2)
        original = self.rows()

        self.assert_logged("Identity conflict", {**V2, "water_temp_c": 30.0})
        self.assert_logged(
            "Identity conflict", {**V2, "observed_at": "2026-12-30T21:00:00Z"}
        )
        self.assertEqual(self.rows(), original)

        self.send({**V2, "seq": 2})
        self.assertEqual(len(self.rows()), 2)

    def test_new_boot_and_other_buoys(self):
        self.create_database()
        self.send(V2)
        self.send({**V2, "boot_id": BOOT_B})
        self.send({**V2, "buoy_id": "buoy-002"})
        self.send({**LEGACY, "buoy_id": "buoy-003"})

        self.assertEqual(
            [(row[2], row[10]) for row in self.rows()],
            [
                ("buoy-001", BOOT_A),
                ("buoy-001", BOOT_B),
                ("buoy-002", BOOT_A),
                ("buoy-003", None),
            ],
        )

    def test_unrelated_constraint_error_is_raised(self):
        self.create_database()
        fields = ingest.normalized_fields(
            ingest.parse_telemetry(json.dumps(V2).encode())
        )
        with self.assertRaises(sqlite3.IntegrityError):
            save_reading(self.database, None, fields)

    def test_topic_mismatch_rejected(self):
        self.create_database()
        self.send(V2, topic_buoy="buoy-002")
        self.send(LEGACY, topic_buoy="buoy-002")
        self.assertEqual(self.rows(), [])

    def test_invalid_messages_rejected(self):
        self.create_database()
        invalid = [
            b"not json",
            b"[]",
            b"[" * 4000,
            b" " * 5000,
            *({**V2, "schema_version": v} for v in (1, 3, "2", 2.0, True, None)),
            *({k: v for k, v in V2.items() if k != field} for field in V2),
            {**V2, "observed_at": "2026-12-30T20:00:00"},
            {**V2, "observed_at": None},
            {**V2, "observed_at": "1798660800"},
            {**V2, "observed_at": "0001-01-01T00:00:00+05:00"},
            {**V2, "boot_id": "not-a-uuid"},
            {**V2, "buoy_id": ""},
            {**V2, "buoy_id": "b" * 65},
            {**V2, "seq": 0},
            {**V2, "seq": 2**63},
            {**V2, "uptime_ms": -1},
            {**V2, "latitude": 91},
            {**V2, "longitude": -181},
            {**V2, "received_at": "2026-12-30T20:00:00Z"},
            *(
                {**base, field: value}
                for base in (LEGACY, V2)
                for field in ("water_temp_c", "latitude", "longitude", "accel_z_m_s2")
                for value in (float("nan"), float("inf"), float("-inf"))
            ),
        ]
        for message in invalid:
            with self.subTest(message=message):
                self.send(message)
                self.assertEqual(self.rows(), [])

        self.send({**V2, "water_temp_c": 500.0, "accel_z_m_s2": -1000.0})
        self.assertEqual(len(self.rows()), 1)

    def test_api_returns_legacy_and_v2(self):
        self.create_legacy_database()
        self.assertEqual(api_get("/health"), (200, {"status": "ok"}))
        self.send(V2)

        status, history = api_get("/buoys/buoy-001/telemetry")
        self.assertEqual(status, 200)
        self.assertEqual([row["id"] for row in history], [8, 7])
        new_fields = ("schema_version", "boot_id", "observed_at")
        self.assertEqual(
            [tuple(row[field] for field in new_fields) for row in history],
            [(2, BOOT_A, "2026-12-30T20:00:00Z"), (1, None, None)],
        )
        self.assertEqual(history[1]["water_temp_c"], 11.92)
        self.assertEqual(api_get("/buoys"), (200, [history[0]]))
        self.assertEqual(api_get("/buoys/unknown/telemetry")[0], 404)

    def test_api_missing_database_returns_503(self):
        self.assertEqual(
            api_get("/health"), (503, {"detail": "Database unavailable"})
        )
        self.assertFalse(self.path.exists())


if __name__ == "__main__":
    unittest.main()

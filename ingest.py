import json
import logging
import re
import sqlite3
from datetime import datetime, timezone
from uuid import UUID

import paho.mqtt.client as mqtt
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
)

from database import DATABASE_PATH, connect_database, migrate_database, save_reading


BROKER_HOST = "broker.hivemq.com"
BROKER_PORT = 1883
TOPIC = "ocean-buoy/hammad-a7c93/v1/+/telemetry"

MAX_SQLITE_INTEGER = 2**63 - 1
TIMESTAMP_PATTERN = re.compile(r"\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)


class Telemetry(BaseModel):
    model_config = ConfigDict(
        strict=True,
        extra="forbid",
        allow_inf_nan=False,
    )

    buoy_id: str = Field(
        min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._:-]+$"
    )
    seq: int = Field(ge=1, le=MAX_SQLITE_INTEGER)
    uptime_ms: int = Field(ge=0, le=MAX_SQLITE_INTEGER)
    water_temp_c: float
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
    accel_z_m_s2: float


class TelemetryV2(Telemetry):
    schema_version: int = Field(ge=2, le=2)
    boot_id: UUID
    observed_at: AwareDatetime

    @field_validator("observed_at")
    @classmethod
    def normalize_to_utc(cls, value):
        try:
            return value.astimezone(timezone.utc)
        except OverflowError:
            raise ValueError("observed_at is outside the supported range")


def parse_telemetry(payload):
    try:
        data = json.loads(payload)
    except (ValueError, RecursionError):
        data = None

    if not isinstance(data, dict) or "schema_version" not in data:
        return Telemetry.model_validate_json(payload)

    version = data["schema_version"]
    if type(version) is not int or version != 2:
        raise ValueError(f"Unsupported schema_version: {version!r:.40}")

    reading = TelemetryV2.model_validate_json(payload)
    if not TIMESTAMP_PATTERN.match(data["observed_at"]):
        raise ValueError("observed_at must be an ISO 8601 timestamp")
    return reading


def normalized_fields(reading):
    fields = reading.model_dump()
    if isinstance(reading, TelemetryV2):
        fields["boot_id"] = str(reading.boot_id)
        fields["observed_at"] = reading.observed_at.isoformat(
            timespec="microseconds"
        )
    return fields


def on_connect(client, database, flags, reason_code, properties):
    if reason_code.is_failure:
        logging.error("MQTT connection rejected: %s", reason_code)
        return

    logging.info("Connected to MQTT broker")

    # Subscribe again after every successful reconnection.
    result, _ = client.subscribe(TOPIC, qos=0)

    if result != mqtt.MQTT_ERR_SUCCESS:
        logging.error("Could not request subscription: %s", result)


def on_subscribe(client, database, mid, reason_codes, properties):
    if any(code.is_failure for code in reason_codes):
        logging.error("Broker rejected subscription: %s", reason_codes)
        return

    logging.info("Subscribed to %s", TOPIC)


def on_connect_fail(client, database):
    logging.warning("Broker unreachable; connection will be retried")


def on_disconnect(
    client, database, disconnect_flags, reason_code, properties
):
    logging.warning("Disconnected from MQTT: %s", reason_code)


def on_message(client, database, message):
    received_at = datetime.now(timezone.utc).isoformat()

    if len(message.payload) > 4096:
        logging.warning("Rejected oversized message")
        return

    try:
        reading = parse_telemetry(message.payload)
    except ValidationError as error:
        logging.warning(
            "Rejected invalid telemetry: %s",
            error.errors(include_input=False),
        )
        return
    except ValueError as error:
        logging.warning("Rejected invalid telemetry: %s", error)
        return

    if message.topic != TOPIC.replace("+", reading.buoy_id):
        logging.warning(
            "Rejected telemetry for %s on mismatched topic %r",
            reading.buoy_id,
            message.topic,
        )
        return

    fields = normalized_fields(reading)
    identity = f"{reading.buoy_id} seq={reading.seq}"
    if "boot_id" in fields:
        identity += f" boot_id={fields['boot_id']}"

    try:
        # Commit each reading atomically.
        outcome, conflicts = save_reading(database, received_at, fields)
    except sqlite3.Error:
        logging.exception("Failed to save telemetry")
        return

    if outcome == "duplicate":
        logging.info("Ignored duplicate %s", identity)
    elif outcome == "conflict":
        logging.warning(
            "Identity conflict for %s (differs in %s); kept original",
            identity,
            ", ".join(conflicts),
        )
    else:
        logging.info(
            "Saved %s temperature=%.2f°C acceleration=%.3f m/s²",
            identity,
            reading.water_temp_c,
            reading.accel_z_m_s2,
        )


def main():
    database = connect_database(DATABASE_PATH)
    migrate_database(database)

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        userdata=database,
    )

    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_connect_fail = on_connect_fail
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    client.reconnect_delay_set(min_delay=2, max_delay=30)
    client.connect_async(BROKER_HOST, BROKER_PORT, keepalive=60)

    logging.info("Database: %s", DATABASE_PATH)
    logging.info("Connecting to %s...", BROKER_HOST)

    try:
        # Callbacks and SQLite operations run on this same thread.
        client.loop_forever(retry_first_connection=True)
    except KeyboardInterrupt:
        logging.info("Stopping ingestion")
    finally:
        client.disconnect()
        database.close()


if __name__ == "__main__":
    main()
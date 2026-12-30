# Ocean Buoy

## What works now

- `ingest.py` subscribes to MQTT, validates telemetry, and stores it in `telemetry.db`.
- `api.py` serves `GET /health`, `GET /buoys`, and `GET /buoys/{buoy_id}/telemetry`.

## Direction

This is the start of a reproducible marine sensing research testbed for comparing fixed, event-based, and adaptive reporting over unreliable networks. A fleet simulator, network faults, persistent buffering, replay, event detection, and controlled experiments are planned.

## Components

The firmware is an ESP32 sketch that runs in the Wokwi simulator and publishes synthetic readings. `ingest.py` and `api.py` are separate local Python processes that share the SQLite database.

The project currently uses the shared public broker `broker.hivemq.com` for synthetic connection testing. Anyone can read or publish on its topics.

## Run on Windows PowerShell

Install dependencies from the project folder:

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Start the worker:

```powershell
.\.venv\Scripts\python.exe ingest.py
```

Start the API in a second terminal:

```powershell
.\.venv\Scripts\python.exe -m uvicorn api:app --host 127.0.0.1 --port 8001
```

## Firmware

Copy the contents of `firmware/sketch.ino` into the `sketch.ino` tab of an ESP32 project in Wokwi. The sketch needs the `PubSubClient` library, which you can add through Wokwi's Library Manager or list in `libraries.txt`.

## Telemetry versions

- Messages without `schema_version` are treated as version 1. They are always appended, and `boot_id` and `observed_at` are stored as null.
- Version 2 messages are identified by `(buoy_id, boot_id, seq)`. Identical repeats are ignored. Repeats with different data are logged as conflicts and the original is kept.
- Any other explicit `schema_version` is rejected. The `v1` in the MQTT topic is part of the topic namespace and applies to both versions.

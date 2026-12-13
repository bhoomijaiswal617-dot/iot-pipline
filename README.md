# IoT Streaming Pipeline with Schema Drift Handling

A streaming pipeline that reads IoT sensor events from Kafka, validates and cleans them, and loads them into PostgreSQL. It keeps running when the sensor data format changes.

## Problem

IoT devices get firmware updates that change the telemetry payload. A field gets renamed, a new field appears, a number turns into a string or a unit changes from °C to °F. A pipeline with a fixed format breaks on these changes and stops loading data. This project handles such changes (schema drift) without downtime.

## Architecture

```
Producer (fake sensors) -> Kafka (sensor.raw) -> Consumer -> Validate -> Transform -> PostgreSQL
                                                    |
                                                    +-> Dead letter queue (sensor.dlq) for bad records
                                                    +-> Logs and alerts for schema drift and bad data
```

- **Producer** (`src/producer.py`): sends fake events in three schema versions, plus some deliberately broken ones.
- **Consumer** (`src/consumer.py`): reads in micro-batches (100 records or 5 seconds), writes to Postgres and commits the Kafka offset only after a successful write.
- **Transform** (`src/transform.py`): schema validation, renaming, type casting, unit conversion and enrichment.
- **Schemas** (`schemas/v1.json`, `v2.json`, `v3.json`): one file per version.

## How to run

Requirements: Docker and Python 3.

```
docker compose up -d
pip install -r requirements.txt
python src/producer.py     # terminal 1
python src/consumer.py     # terminal 2
python -m pytest -v        # tests
```

Check the loaded data:

```
docker compose exec postgres psql -U postgres -d iot -c "SELECT schema_version, COUNT(*) FROM sensor_readings GROUP BY 1;"
```

## Schema drift handling

| Change | What the pipeline does |
|---|---|
| New field appears | Saved in the `extra` JSONB column and a `SCHEMA DRIFT` warning is logged |
| Field renamed (`temp` -> `temperature_c`) | Alias mapping gives it one standard name |
| Type changes (`"25.4"` vs `25.4`) | Cast to float |
| Unit changes (°F) | Converted to °C |
| Required field missing or value out of range | Record goes to the dead letter queue |
| Unknown schema version | Validated against the latest schema and a warning is logged |

Old schema files are never edited. A new change gets a new version file, so old and new devices can work together.

## Design decisions

- **Offset committed after the database write:** if the consumer crashes, the messages are read again, so no data is lost (at-least-once delivery).
- **`ON CONFLICT DO NOTHING` on `event_id`:** re-reading a message does not create a duplicate row.
- **Dead letter queue:** one bad record should not stop the whole pipeline, so bad records go to `sensor.dlq` with the error reason, where they can be inspected later.
- **`extra` JSONB column:** new fields are kept instead of dropped, and the table does not need to change for every firmware update.
- **Micro-batches:** writing 100 rows in one insert is more efficient than one insert per message.
- **Bad-record alert:** if more than 10% of a batch is bad, an `ALERT` is logged.

## Testing and demo

Unit tests (`tests/test_transform.py`) cover 6 cases: v1 string temperature, v3 °F conversion, new field handling, missing `device_id`, invalid JSON and out-of-range value. All 6 pass.

I also tested the pipeline manually:

1. **Unknown version (v4):** I sent an event with `schema_version: 4` and a new `firmware` field. The consumer logged two drift warnings, did not stop, and saved the row with `temperature_c = 30` (converted from 86°F) and `firmware` in `extra`.
2. **Restart test:** I stopped the consumer, sent 3 events (database showed 0 rows), then started the consumer again. All 3 rows appeared, so no data was lost.
3. **Duplicate test:** I sent the same `event_id` again. The row count stayed at 3.

Screenshots are in the `docs/` folder.

## Problems I faced

- Pressing `Ctrl + C` on the consumer printed a long `KeyboardInterrupt` traceback. I fixed it by catching `KeyboardInterrupt` in `consumer.py` and logging a short "consumer stopped" message.
- After some time the Codespace went idle and the Docker containers stopped. I restarted them with `docker compose up -d`, and the data was still there. (`docker compose down -v` would have deleted it.)
- Some commands failed because the terminal was not in the project folder. I fixed it with `cd /workspaces/iot-pipline`.

## Limitations and future work

- If the database goes down, the consumer stops. Retry logic with backoff should be added.
- The log line `good=N` counts records that passed validation, not rows actually inserted, so duplicates are still counted as good.
- Alerts are only log messages. Slack webhook alerts or a Grafana dashboard would be better.
- Schemas are stored as local files. A schema registry would be a better option for a bigger system.

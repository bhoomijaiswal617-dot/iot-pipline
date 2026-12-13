import json
from datetime import datetime, timezone
from pathlib import Path
from jsonschema import Draft202012Validator

SCHEMAS = {int(p.stem[1:]): json.loads(p.read_text())
           for p in Path("schemas").glob("v*.json")}
ALIASES = {"temp": "temperature_c", "ts": "event_time", "battery": "battery_pct"}
LOCATIONS = {"dev-1": "warehouse-a", "dev-2": "warehouse-b"}
RANGES = {"temperature_c": (-50, 100), "humidity": (0, 100), "battery_pct": (0, 100)}
COLUMNS = ["event_id", "device_id", "event_time", "temperature_c",
           "humidity", "battery_pct", "location", "schema_version"]

class BadRecord(Exception):
    pass

def process(raw):
    try:
        data = json.loads(raw)
        version = int(data.pop("schema_version", 1))
    except (ValueError, TypeError, AttributeError) as error:
        raise BadRecord(f"unreadable payload: {error}")

    warnings = []
    schema = SCHEMAS.get(version)
    if schema is None:
        warnings.append(f"unknown schema version {version}")
        schema = SCHEMAS[max(SCHEMAS)]

    errors = [e.message for e in Draft202012Validator(schema).iter_errors(data)]
    if errors:
        raise BadRecord("; ".join(errors))

    extra = {k: v for k, v in data.items() if k not in schema["properties"]}
    warnings += [f"new field '{k}' in v{version}" for k in extra]
    record = {ALIASES.get(k, k): v for k, v in data.items() if k not in extra}

    try:
        if "temperature_f" in record:
            fahrenheit = float(record.pop("temperature_f"))
            record["temperature_c"] = round((fahrenheit - 32) * 5 / 9, 2)
        for field, (low, high) in RANGES.items():
            if record.get(field) is not None:
                record[field] = float(record[field])
                if not low <= record[field] <= high:
                    raise BadRecord(f"{field} out of range: {record[field]}")
        event_time = datetime.fromisoformat(record["event_time"].replace("Z", "+00:00"))
    except (ValueError, TypeError) as error:
        raise BadRecord(f"type cast failed: {error}")

    record["event_time"] = event_time if event_time.tzinfo else event_time.replace(tzinfo=timezone.utc)
    record["location"] = LOCATIONS.get(record["device_id"], "unknown")  # enrichment
    record["schema_version"] = version
    return {**{c: record.get(c) for c in COLUMNS}, "extra": extra}, warnings
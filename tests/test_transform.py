import json
import sys

import pytest

sys.path.insert(0, "src")
from transform import BadRecord, process


def make_event(version, **fields):
    event = {"schema_version": version, "event_id": "e1",
             "device_id": "dev-1", "ts": "2026-12-11T10:00:00Z"}
    event.update(fields)
    return json.dumps(event)


def test_v1_string_temperature_is_cast():
    record, _ = process(make_event(1, temp="25.4"))
    assert record["temperature_c"] == 25.4


def test_v3_fahrenheit_is_converted():
    record, _ = process(make_event(3, temperature_f=77))
    assert record["temperature_c"] == 25.0


def test_new_field_is_kept_and_reported():
    record, warnings = process(make_event(2, temperature_c=25, signal=-60))
    assert record["extra"] == {"signal": -60}
    assert warnings


def test_missing_device_id_is_rejected():
    event = json.loads(make_event(1, temp=25))
    del event["device_id"]
    with pytest.raises(BadRecord):
        process(json.dumps(event))


@pytest.mark.parametrize("raw", ["not json", make_event(1, temp=500)])
def test_invalid_input_is_rejected(raw):
    with pytest.raises(BadRecord):
        process(raw)
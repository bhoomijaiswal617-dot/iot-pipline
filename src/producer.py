import json, random, time, uuid
from datetime import datetime, timezone
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:9092"})

def make_event():
    version = random.choice([1, 2, 3])
    event = {"schema_version": version, "event_id": str(uuid.uuid4()),
             "device_id": random.choice(["dev-1", "dev-2"])}
    event["ts"] = datetime.now(timezone.utc).isoformat()
    temp = round(random.uniform(20, 35), 1)
    if version == 1:
        event["temp"] = str(temp)
    elif version == 2:
        event.update(temperature_c=temp, battery=random.randint(10, 100))
    else:
        event.update(temperature_f=round(temp * 9 / 5 + 32, 1), signal=-60)  # signal = naya field
    if random.random() < 0.05:
        event.pop("device_id")  # jaan boojh kar kharab record
    return event

while True:
    producer.produce("sensor.raw", json.dumps(make_event()))
    producer.poll(0)
    time.sleep(0.2)
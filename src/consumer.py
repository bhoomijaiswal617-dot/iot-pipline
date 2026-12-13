import json, logging, time
import psycopg2
from psycopg2.extras import execute_values, Json
from confluent_kafka import Consumer, Producer
from transform import process, BadRecord, COLUMNS

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
BATCH_SIZE, BATCH_SECONDS, MAX_BAD_RATIO = 100, 5, 0.10
SQL = (f"INSERT INTO sensor_readings ({', '.join(COLUMNS)}, extra) "
       "VALUES %s ON CONFLICT (event_id) DO NOTHING")

consumer = Consumer({"bootstrap.servers": "localhost:9092", "group.id": "sensor-pipeline",
                     "enable.auto.commit": False, "auto.offset.reset": "earliest"})
dlq = Producer({"bootstrap.servers": "localhost:9092"})
db = psycopg2.connect("host=localhost dbname=iot user=postgres password=postgres")

def write(records):
    rows = [[r[c] for c in COLUMNS] + [Json(r["extra"])] for r in records]
    with db, db.cursor() as cursor:
        execute_values(cursor, SQL, rows)

def run():
    consumer.subscribe(["sensor.raw"])
    batch, bad, seen_warnings, started = [], 0, set(), time.monotonic()
    while True:
        message = consumer.poll(1.0)
        if message is not None:
            if message.error():
                logging.error(message.error())
                continue
            try:
                record, warnings = process(message.value())
                batch.append(record)
                for warning in set(warnings) - seen_warnings:
                    logging.warning("SCHEMA DRIFT: %s", warning)
                    seen_warnings.add(warning)
            except BadRecord as error:
                bad += 1
                dlq.produce("sensor.dlq", json.dumps(
                    {"error": str(error), "raw": (message.value() or b"").decode(errors="replace")}))

        total = len(batch) + bad
        if total and (total >= BATCH_SIZE or time.monotonic() - started >= BATCH_SECONDS):
            if batch:
                write(batch)
            if dlq.flush(10):
                raise RuntimeError("DLQ delivery failed")
            consumer.commit(asynchronous=False)  # save hone ke BAAD commit
            logging.info("batch good=%d bad=%d", len(batch), bad)
            if bad / total > MAX_BAD_RATIO:
                logging.error("ALERT: bad record ratio %.0f%%", 100 * bad / total)
            batch, bad, started = [], 0, time.monotonic()

if __name__ == "__main__":
    try:
        run()
    except KeyboardInterrupt:
        logging.info("consumer stopped")
    finally:
        consumer.close()
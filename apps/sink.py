"""Consumer Kafka -> InfluxDB (group 'iot-sink').

Semantik at-least-once: offset di-commit HANYA setelah batch berhasil ditulis ke InfluxDB.
Jika consumer mati lalu hidup lagi, ia melanjutkan dari offset terakhir (data tidak hilang).
Duplikat aman: InfluxDB menimpa titik dengan series + timestamp yang sama (idempoten).
"""
import json
import os
import signal
import time
from datetime import datetime

from confluent_kafka import Consumer
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "sensor-raw")
GROUP = os.getenv("KAFKA_GROUP", "iot-sink")
URL = os.getenv("INFLUX_URL", "http://localhost:8086")
TOKEN = os.getenv("INFLUX_TOKEN", "pks-dev-token")
ORG = os.getenv("INFLUX_ORG", "pks")
BUCKET = os.getenv("INFLUX_BUCKET", "pks_raw")


def to_point(rec):
    ts = datetime.fromisoformat(rec["timestamp"].replace("Z", "+00:00"))
    return (
        Point("sensor_reading")
        .tag("device_id", rec["device_id"])
        .tag("location", rec["location"])
        .tag("sensor_type", rec["sensor_type"])
        .tag("unit", rec["unit"])
        .field("value", float(rec["value"]))
        .time(ts, WritePrecision.MS)
    )


def main():
    running = {"v": True}
    signal.signal(signal.SIGTERM, lambda *_: running.update(v=False))
    signal.signal(signal.SIGINT, lambda *_: running.update(v=False))

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA,
            "group.id": GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC])
    influx = InfluxDBClient(url=URL, token=TOKEN, org=ORG)
    write_api = influx.write_api(write_options=SYNCHRONOUS)
    total = 0
    print(f"[sink] consuming {TOPIC} as group '{GROUP}'", flush=True)

    while running["v"]:
        msgs = consumer.consume(num_messages=200, timeout=1.0)
        if not msgs:
            continue
        points = []
        for m in msgs:
            if m.error():
                print(f"[sink] kafka error: {m.error()}", flush=True)
                continue
            try:
                points.append(to_point(json.loads(m.value())))
            except Exception as exc:  # noqa: BLE001
                print(f"[sink] skip bad record: {exc}", flush=True)
        backoff = 1
        while points and running["v"]:
            try:
                write_api.write(bucket=BUCKET, org=ORG, record=points)
                break
            except Exception as exc:  # noqa: BLE001
                print(f"[sink] influx write failed ({exc}); retry in {backoff}s", flush=True)
                time.sleep(backoff)
                backoff = min(backoff * 2, 10)
        else:
            if points:  # dihentikan sebelum sukses: jangan commit
                break
        consumer.commit(asynchronous=False)
        total += len(points)
        if total % 200 < len(points):
            print(f"[sink] written={total}", flush=True)

    consumer.close()
    influx.close()


if __name__ == "__main__":
    main()

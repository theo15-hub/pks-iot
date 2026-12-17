"""Bridge MQTT -> Kafka.

- Subscribe pks/+/+/+ (QoS 1, persistent session).
- Validasi payload; yang tidak valid dikirim ke topic dead-letter (sensor-dlq).
- Key pesan Kafka = device_id  -> urutan data per perangkat terjaga (1 device = 1 partisi).
- Producer idempoten + acks=all.
"""
import json
import math
import os
import signal
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
from confluent_kafka import Producer

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "sensor-raw")
DLQ = os.getenv("KAFKA_DLQ", "sensor-dlq")

producer = Producer(
    {
        "bootstrap.servers": KAFKA,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 20,
        "compression.type": "lz4",
    }
)
stats = {"ok": 0, "bad": 0}


def delivery(err, msg):
    if err is not None:
        print(f"[bridge] delivery failed: {err}", flush=True)


def validate(topic, raw):
    """Return (record, None) jika valid, (None, alasan) jika tidak."""
    parts = topic.split("/")
    if len(parts) != 4 or parts[0] != "pks":
        return None, "topic format"
    try:
        p = json.loads(raw)
    except Exception:  # noqa: BLE001
        return None, "payload bukan JSON"
    if not isinstance(p, dict):
        return None, "payload bukan objek"
    for k in ("device_id", "value", "unit", "timestamp"):
        if k not in p:
            return None, f"field '{k}' hilang"
    if isinstance(p["value"], bool) or not isinstance(p["value"], (int, float)) or not math.isfinite(p["value"]):
        return None, "value bukan angka valid"
    if p["device_id"] != parts[2]:
        return None, "device_id tidak sama dengan topik"
    try:
        datetime.fromisoformat(str(p["timestamp"]).replace("Z", "+00:00"))
    except ValueError:
        return None, "timestamp bukan ISO-8601"
    rec = {
        "device_id": p["device_id"],
        "location": parts[1],
        "sensor_type": parts[3],
        "value": float(p["value"]),
        "unit": p["unit"],
        "timestamp": p["timestamp"],
        "ingest_ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }
    return rec, None


def produce(topic, key, value):
    while True:
        try:
            producer.produce(topic, key=key, value=value, on_delivery=delivery)
            producer.poll(0)
            return
        except BufferError:
            producer.poll(1)


def on_connect(client, userdata, flags, reason_code, properties=None):
    print(f"[bridge] MQTT connected rc={reason_code}", flush=True)
    client.subscribe("pks/+/+/+", qos=1)


def on_message(client, userdata, msg):
    rec, err = validate(msg.topic, msg.payload)
    if rec is None:
        stats["bad"] += 1
        dlq = {"error": err, "topic": msg.topic, "raw": msg.payload.decode("utf-8", "replace")}
        produce(DLQ, None, json.dumps(dlq).encode())
        return
    stats["ok"] += 1
    produce(TOPIC, rec["device_id"].encode(), json.dumps(rec).encode())


def main():
    running = {"v": True}
    signal.signal(signal.SIGTERM, lambda *_: running.update(v=False))
    signal.signal(signal.SIGINT, lambda *_: running.update(v=False))

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="pks-bridge", clean_session=False)
    client.on_connect = on_connect
    client.on_message = on_message
    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=30)
            break
        except OSError as exc:
            print(f"[bridge] broker not ready ({exc}), retry in 2s", flush=True)
            time.sleep(2)
    client.loop_start()
    last = time.time()
    while running["v"]:
        producer.poll(0.5)
        if time.time() - last > 30:
            print(f"[bridge] forwarded={stats['ok']} dead-lettered={stats['bad']}", flush=True)
            last = time.time()
    client.loop_stop()
    client.disconnect()
    producer.flush(10)


if __name__ == "__main__":
    main()

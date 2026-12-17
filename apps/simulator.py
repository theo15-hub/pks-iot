"""Simulator sensor PKS (8 aliran data) + umpan balik dari aktuator virtual.

Topik data : pks/{lokasi}/{device_id}/{jenis_sensor}   (QoS 1)
Topik status aktuator (dibaca simulator): pks/status/{aktuator}

Fitur realistis:
- Suhu/tekanan sterilizer mengikuti model orde-1 yang dipengaruhi katup uap & pompa pendingin.
- Gangguan (anomali) acak: pemanasan berlebih pada salah satu sterilizer -> memicu alert.
- Berat TBS: pola gelombang + noise. Level tangki CPO: naik pelan lalu dikuras (sawtooth).
- Dropout acak: satu perangkat berhenti mengirim ~20 detik -> terlihat OFFLINE di dashboard.
"""
import json
import math
import os
import random
import signal
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

BROKER = os.getenv("MQTT_HOST", "localhost")
PORT = int(os.getenv("MQTT_PORT", "1883"))
INTERVAL = float(os.getenv("INTERVAL", "1"))
ANOMALY_EVERY = float(os.getenv("ANOMALY_EVERY", "90"))  # detik, 0 = nonaktif
DROPOUT_EVERY = float(os.getenv("DROPOUT_EVERY", "150"))  # detik, 0 = nonaktif

# (device_id, lokasi, jenis_sensor, satuan)
DEVICES = [
    ("temp-01", "sterilizer", "temperature", "°C"),
    ("temp-02", "sterilizer", "temperature", "°C"),
    ("press-01", "sterilizer", "pressure", "bar"),
    ("press-02", "sterilizer", "pressure", "bar"),
    ("weight-01", "conveyor", "weight", "kg"),
    ("weight-02", "conveyor", "weight", "kg"),
    ("level-01", "cpo_tank", "level", "%"),
    ("level-02", "cpo_tank", "level", "%"),
]

actuators = {
    "steam_valve": {"state": "ON", "setpoint": 100},
    "cooling_pump": {"state": "OFF"},
    "alarm": {"state": "OFF"},
}

# Dua sterilizer (1 & 2): suhu fisik, gangguan panas
ster = {
    1: {"temp": 128.0, "dist": 0.0, "dist_until": 0.0},
    2: {"temp": 127.0, "dist": 0.0, "dist_until": 0.0},
}
tanks = {
    1: {"lvl": 55.0, "draining": False, "drain_at": random.uniform(86, 93)},
    2: {"lvl": 70.0, "draining": False, "drain_at": random.uniform(86, 93)},
}
down_until = {}  # device_id -> epoch
running = True


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def on_connect(client, userdata, flags, reason_code, properties=None):
    print(f"[sim] connected to {BROKER}:{PORT} rc={reason_code}", flush=True)
    client.subscribe("pks/status/+", qos=1)


def on_message(client, userdata, msg):
    try:
        p = json.loads(msg.payload)
        name = p["actuator"]
        if name in actuators:
            actuators[name]["state"] = p.get("state", actuators[name]["state"])
            if "setpoint" in p and p["setpoint"] is not None:
                actuators[name]["setpoint"] = float(p["setpoint"])
            print(f"[sim] actuator {name} -> {actuators[name]} ({p.get('source')})", flush=True)
    except Exception as exc:  # noqa: BLE001
        print(f"[sim] bad status message: {exc}", flush=True)


def step_sterilizer(i, t):
    s = ster[i]
    valve = actuators["steam_valve"]
    if valve["state"] == "ON":
        target = 95 + 33 * (valve.get("setpoint", 100) / 100.0)
    else:
        target = 95.0
    if actuators["cooling_pump"]["state"] == "ON":
        target -= 10
    if t > s["dist_until"]:
        s["dist"] = 0.0
    target += s["dist"]
    s["temp"] += (target - s["temp"]) * 0.12 * INTERVAL + random.gauss(0, 0.35)
    pressure = 2.75 + (s["temp"] - 128) * 0.03 + random.gauss(0, 0.02)
    return s["temp"], pressure


def step_tank(i):
    k = tanks[i]
    if k["draining"]:
        k["lvl"] -= 0.6 * INTERVAL
        if k["lvl"] <= 45:
            k["draining"] = False
            k["drain_at"] = random.uniform(86, 93)
    else:
        k["lvl"] += 0.07 * INTERVAL + random.gauss(0, 0.02)
        if k["lvl"] >= k["drain_at"]:
            k["draining"] = True
    return k["lvl"]


def main():
    global running
    signal.signal(signal.SIGTERM, lambda *_: globals().update(running=False))
    signal.signal(signal.SIGINT, lambda *_: globals().update(running=False))

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="pks-simulator")
    client.on_connect = on_connect
    client.on_message = on_message
    while True:
        try:
            client.connect(BROKER, PORT, keepalive=30)
            break
        except OSError as exc:
            print(f"[sim] broker not ready ({exc}), retry in 2s", flush=True)
            time.sleep(2)
    client.loop_start()

    t0 = time.time()
    next_anomaly = t0 + ANOMALY_EVERY if ANOMALY_EVERY else float("inf")
    next_dropout = t0 + DROPOUT_EVERY if DROPOUT_EVERY else float("inf")

    while running:
        t = time.time()
        if t >= next_anomaly:
            i = random.choice([1, 2])
            ster[i]["dist"] = 14.0
            ster[i]["dist_until"] = t + 20
            next_anomaly = t + ANOMALY_EVERY * random.uniform(0.7, 1.3)
            print(f"[sim] ANOMALY: pemanasan berlebih sterilizer-{i} (20 dtk)", flush=True)
        if t >= next_dropout:
            dev = random.choice(DEVICES)[0]
            down_until[dev] = t + 20
            next_dropout = t + DROPOUT_EVERY * random.uniform(0.7, 1.3)
            print(f"[sim] DROPOUT: {dev} diam 20 dtk", flush=True)

        s1 = step_sterilizer(1, t)
        s2 = step_sterilizer(2, t)
        lv1, lv2 = step_tank(1), step_tank(2)
        phase = 2 * math.pi * (t - t0) / 120.0
        values = {
            "temp-01": s1[0],
            "temp-02": s2[0] + 0.4,
            "press-01": s1[1],
            "press-02": s2[1],
            "weight-01": min(3000, max(800, 1900 + 800 * math.sin(phase) + random.gauss(0, 60))),
            "weight-02": min(3000, max(800, 1900 + 800 * math.sin(phase + 1.5) + random.gauss(0, 60))),
            "level-01": lv1,
            "level-02": lv2,
        }
        ts = now_iso()
        for dev, loc, sensor, unit in DEVICES:
            if down_until.get(dev, 0) > t:
                continue
            payload = {"device_id": dev, "value": round(values[dev], 2), "unit": unit, "timestamp": ts}
            client.publish(f"pks/{loc}/{dev}/{sensor}", json.dumps(payload), qos=1)
        time.sleep(max(0.0, INTERVAL - (time.time() - t)))

    client.loop_stop()
    client.disconnect()


if __name__ == "__main__":
    main()

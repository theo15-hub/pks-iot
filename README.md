# Sistem Monitoring \& Kontrol Virtual Pabrik Kelapa Sawit (IoT)

Prototipe tanpa perangkat keras untuk Proyek Akhir Teknologi IoT (Magister Informatika).
Simulator sensor -> MQTT -> Kafka -> InfluxDB, dengan dashboard, alert, dan aktuator virtual di Node-RED.

## Prasyarat

* Docker Desktop (Windows: backend WSL 2) dalam keadaan berjalan, atau Docker Engine + Compose v2 di Linux/Mac.
* Port **1883**, **1880**, **8086** tidak dipakai program lain.
* Internet pada build pertama (±10-20 menit, mengunduh image Kafka, InfluxDB, Node-RED).

## Menjalankan dari nol (4 perintah)

```bash
git clone https://github.com/theo15-hub/pks-iot.git pks-iot
cd pks-iot
docker compose up -d --build
docker compose ps        # tunggu semua Up/healthy; kafka-init berstatus Exited (0) itu normal
```

|Layanan|Alamat|
|-|-|
|Dashboard|http://localhost:1880/ui|
|Editor Node-RED|http://localhost:1880|
|InfluxDB|http://localhost:8086 (admin / admin12345, org `pks`, token `pks-dev-token`)|
|MQTT broker|localhost:1883 (topik `pks/#`)|

Menghentikan: `docker compose down` | menghapus semua data: `docker compose down -v`.
Kredensial di atas hanya untuk prototipe lokal.

## Arsitektur

```
simulator --MQTT(QoS1)--> Mosquitto --> bridge --Kafka(sensor-raw, key=device\_id)--> sink --> InfluxDB
                              |  ^                                                    (pks\_raw 7 hari, task -> pks\_1m 90 hari)
                              |  +--- pks/cmd/# <--- aturan F5 / tombol dashboard
                              +--> Node-RED: chart, gauge, online/offline, aturan, aktuator virtual
                                         --> alert + aksi aktuator ke InfluxDB (pks\_events 30 hari)
simulator membaca pks/status/# -> suhu/tekanan berubah saat katup ditutup / pompa dinyalakan (closed loop)
```

Jalur penyimpanan (lewat Kafka) dipisahkan dari jalur kontrol (Node-RED membaca MQTT langsung) agar latensi aksi rendah
dan pipeline data tidak bergantung pada dashboard.

## Topik MQTT

|Topik|Arah|QoS|Retain|
|-|-|-|-|
|`pks/{lokasi}/{device\_id}/{jenis\_sensor}`|sensor -> broker|1|tidak|
|`pks/cmd/{aktuator}` (`steam\_valve`, `cooling\_pump`, `alarm`)|dashboard/aturan -> aktuator|1|tidak|
|`pks/status/{aktuator}`|aktuator -> semua|1|ya|

Sensor (8 aliran): `temp-01/02` (sterilizer, °C), `press-01/02` (sterilizer, bar), `weight-01/02` (conveyor, kg), `level-01/02` (cpo\_tank, %).
Payload sensor: `{"device\_id":"temp-01","value":128.4,"unit":"°C","timestamp":"2026-12-17T06:00:00.123Z"}`
Payload perintah: `{"command":"ON|OFF|SETPOINT","value":50,"source":"auto|manual","reason":"R1\_TEMP\_HIGH","timestamp":"..."}`

## Kafka

Topic `sensor-raw` (3 partisi, key = `device\_id`) dan `sensor-dlq` (pesan tidak valid). Consumer group `iot-sink`
meng-commit offset hanya setelah data berhasil ditulis ke InfluxDB (at-least-once; penulisan idempoten).

## Skema InfluxDB

|Bucket|Retensi|Isi|
|-|-|-|
|`pks\_raw`|7 hari|`sensor\_reading` (tag: device\_id, location, sensor\_type, unit; field: value)|
|`pks\_1m`|90 hari|rata-rata 1 menit dari task `downsample\_1m` (`influxdb/tasks/downsample\_1m.flux`)|
|`pks\_events`|30 hari|`alert\_event`, `actuator\_event`|

## Aturan, alert, dan aktuator

|Aturan|Kondisi|Aksi otomatis|
|-|-|-|
|R1\_TEMP\_HIGH|suhu > 135 °C|tutup katup uap, nyalakan pompa pendingin|
|R2\_PRESS\_HIGH|tekanan > 3,0 bar|tutup katup uap, nyalakan alarm|
|R3\_PRESS\_LOW|tekanan < 2,5 bar|peringatan saja|
|R4\_LEVEL\_HIGH|level CPO > 90 %|nyalakan alarm|

Hysteresis dipakai untuk pemulihan, dan R1/R2 menahan minimal 20 detik sebelum pulih agar katup tidak buka-tutup berulang.
Mode **OTOMATIS**: aturan mengendalikan aktuator. Mode **MANUAL**: aturan hanya mencatat alert; aktuator dikendalikan tombol
dan slider di dashboard.

## Skenario demo / uji

1. **Anomali otomatis** (muncul ±tiap 90 detik): suhu/tekanan melewati batas -> alert di dashboard, katup tertutup, pompa menyala, lalu pulih.
2. **Perangkat offline** (acak ±tiap 150 detik): satu perangkat berstatus OFFLINE ±20 detik.
3. **Kontrol manual**: klik MODE MANUAL, lalu tombol aktuator dan slider bukaan katup.
4. **Ketahanan Kafka**: `bash scripts/test\_kafka\_recovery.sh` (Windows: Git Bash). Sink dimatikan, LAG naik, lalu pulih ke 0.
5. **InfluxDB**: Data Explorer -> contoh query:

```flux
from(bucket: "pks\_1m") |> range(start: -30m) |> filter(fn: (r) => r.sensor\_type == "temperature")
from(bucket: "pks\_events") |> range(start: -1h) |> filter(fn: (r) => r.\_measurement == "alert\_event" and r.\_field == "message")
```

## Struktur repositori

`docker-compose.yml` | `apps/` (simulator, bridge, sink) | `nodered/` (Dockerfile, `flows.json`) | `tools/gen\_flows.py` (generator `flows.json`) |
`influxdb/` (inisialisasi bucket + task Flux) | `mosquitto/` | `scripts/` | `docs/`

## Sumber data

Data dibangkitkan oleh simulator sendiri (`apps/simulator.py`) dengan model fisika sederhana; tidak memakai dataset publik.


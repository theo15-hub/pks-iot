#!/bin/bash
# Bukti F2: consumer (sink) dimatikan -> data menumpuk di Kafka -> sink hidup lagi -> semua data masuk InfluxDB.
# Prasyarat: stack sudah berjalan (docker compose up -d). Di Windows jalankan lewat Git Bash.
# Lama eksekusi: sekitar 1,5 menit.
set -e
export MSYS_NO_PATHCONV=1   # cegah Git Bash mengubah jalur /opt/... menjadi jalur Windows
cd "$(dirname "$0")/.."     # selalu jalan dari folder proyek (tempat docker-compose.yml)

KCG="/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group iot-sink"
BASE='from(bucket:"pks_raw") |> range(start:-4m) |> filter(fn:(r)=>r._field=="value" and r.device_id=="temp-01") |> aggregateWindow(every:10s, fn:count, createEmpty:true)'
Q_TABLE="$BASE |> keep(columns:[\"_time\",\"_value\"])"
Q_EMPTY="$BASE |> filter(fn:(r)=>r._value==0) |> keep(columns:[\"_time\",\"_value\"])"

echo "== 1. Matikan consumer (sink) =="; date; docker compose stop sink
echo "== 2. Tunggu 40 detik (simulator dan bridge tetap jalan, data menumpuk di Kafka) =="; sleep 40
echo "== 3. LAG di Kafka saat sink mati (harus > 0) =="; docker compose exec -T kafka $KCG
echo "== 4. Nyalakan consumer lagi =="; date; docker compose start sink
echo "== 5. Tunggu 25 detik sampai sink mengejar =="; sleep 25
echo "== 6. LAG setelah recovery (harus 0 atau mendekati 0) =="; docker compose exec -T kafka $KCG
echo "== 7. Jumlah titik per 10 detik di InfluxDB, 4 menit terakhir (temp-01) =="
docker compose exec -T influxdb influx query "$Q_TABLE" --org pks --token pks-dev-token
echo "== 8. Jendela 10 detik yang KOSONG (nilai 0). Jika tidak ada baris data di bawah ini, tidak ada data yang hilang =="
docker compose exec -T influxdb influx query "$Q_EMPTY" --org pks --token pks-dev-token
echo "== Selesai =="

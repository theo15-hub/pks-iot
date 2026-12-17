#!/bin/bash
# Bukti F2: consumer dimatikan -> data menumpuk di Kafka -> consumer hidup lagi -> semua data masuk InfluxDB.
set -e
KCG="/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group iot-sink"
QUERY='from(bucket:"pks_raw") |> range(start:-3m) |> filter(fn:(r)=>r._field=="value" and r.device_id=="temp-01") |> aggregateWindow(every:10s, fn:count, createEmpty:true) |> keep(columns:["_time","_value"])'

echo "== 1. Matikan consumer (sink) =="; docker compose stop sink
echo "== 2. Tunggu 40 detik (simulator + bridge tetap jalan) =="; sleep 40
echo "== 3. LAG di Kafka (harus > 0) =="; docker compose exec -T kafka $KCG
echo "== 4. Nyalakan consumer lagi =="; docker compose start sink
sleep 25
echo "== 5. LAG setelah recovery (harus ~0) =="; docker compose exec -T kafka $KCG
echo "== 6. Jumlah titik per 10 detik di InfluxDB (tidak boleh ada jendela kosong) =="
docker compose exec -T influxdb influx query "$QUERY" --org pks --token pks-dev-token

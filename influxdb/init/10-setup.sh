#!/bin/bash
# Dijalankan otomatis oleh image InfluxDB setelah setup awal.
set -e
ORG=pks
TOKEN="$DOCKER_INFLUXDB_INIT_ADMIN_TOKEN"

# pks_raw (7 hari) sudah dibuat oleh DOCKER_INFLUXDB_INIT_BUCKET
influx bucket create --name pks_1m     --retention 90d --org $ORG --token "$TOKEN"
influx bucket create --name pks_events --retention 30d --org $ORG --token "$TOKEN"

# Task downsampling: rata-rata per 1 menit dari pks_raw ke pks_1m
influx task create --org $ORG --token "$TOKEN" --file /tasks/downsample_1m.flux

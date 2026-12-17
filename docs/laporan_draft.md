# Sistem Monitoring dan Kontrol Virtual Pabrik Kelapa Sawit

**Proyek Akhir Teknologi IoT – Magister Informatika** | Nama / NIM: ______ | Repo: ______

> Draf ini sudah berisi argumen desain. **Anda wajib** mengganti bagian bertanda [ISI], menambah 3–4 tangkapan layar (dashboard, alert, hasil uji Kafka, Task InfluxDB), dan menyesuaikan kalimat dengan pemahaman Anda sendiri. Target akhir: maksimal 5 halaman.

## 1. Tujuan dan Lingkup
Prototipe memantau proses pengolahan TBS secara real-time: 8 aliran data (4 jenis sensor × 2 perangkat), penyimpanan deret waktu, dashboard, alert threshold, dan 3 aktuator virtual (katup uap, pompa pendingin, alarm) dengan mode manual dan otomatis. Data berasal dari simulator sendiri dengan model fisika sederhana (bukan dataset publik).

## 2. Arsitektur dan Justifikasi
`Simulator → MQTT (Mosquitto) → Bridge → Kafka (sensor-raw) → Sink → InfluxDB`, dengan Node-RED sebagai dashboard, mesin aturan, dan aktuator virtual yang membaca MQTT secara langsung.

| Komponen | Alasan dipilih |
|---|---|
| **MQTT** | Ringan, cocok untuk perangkat lapangan dengan jaringan tidak stabil; pola pub/sub dan retained message cocok untuk status aktuator. |
| **Kafka** | Penyangga (buffer) tahan lama antara ingest dan penyimpanan: konsumer lambat atau mati tidak menghilangkan data; mendukung replay dan banyak konsumer independen. |
| **InfluxDB 2** | Model deret waktu native, retensi per bucket, Flux task untuk downsampling. |
| **Node-RED** | Prototipe cepat untuk dashboard, aturan, dan integrasi; mudah didemokan. |
| **Bridge/Sink Python** | Offset Kafka di-commit manual setelah tulis ke Influx berhasil (at-least-once), lebih mudah diuji dan dikontrol daripada node Kafka pihak ketiga. |

Pemisahan jalur: **jalur penyimpanan** lewat Kafka (andal, durabel) dan **jalur kontrol** (aturan → aktuator) langsung lewat MQTT agar latensi rendah dan tidak bergantung pada Kafka/Influx.

## 3. Desain Topik MQTT, Payload, dan QoS (F1)
- Sensor: `pks/{lokasi}/{device_id}/{jenis_sensor}`, contoh `pks/sterilizer/temp-01/temperature`. Lokasi di level 2 memudahkan *wildcard* per area (`pks/sterilizer/#`), sedangkan `pks/+/+/+` menangkap semua sensor.
- Perintah: `pks/cmd/{aktuator}`; status: `pks/status/{aktuator}` (retained agar pelanggan baru langsung tahu keadaan terakhir). Kedua pola 3 level sengaja tidak cocok dengan `pks/+/+/+` sehingga tidak bocor ke pipeline sensor.
- Payload JSON: `device_id`, `value`, `unit`, `timestamp` (ISO-8601 UTC, dibuat di sumber agar *event time* ≠ *ingest time*).
- **QoS data sensor = 1.** QoS 0 bisa kehilangan pesan saat gangguan jaringan; QoS 2 menambah handshake 4 arah yang mahal untuk data berfrekuensi tinggi. Duplikat akibat QoS 1 aman karena penulisan Influx idempoten (series + timestamp sama menimpa).
- **QoS perintah aktuator = 1**, dengan perintah berbasis *state absolut* (ON/OFF/SETPOINT, bukan toggle), sehingga pengiriman ganda tidak berbahaya. Ini menghindari biaya QoS 2 tetapi tetap menjamin perintah sampai.

## 4. Pipeline Kafka (F2)
Topic `sensor-raw` (3 partisi, RF=1 di prototipe) dan `sensor-dlq` untuk pesan tidak valid. **Partition key = `device_id`**: (a) urutan data per perangkat terjaga karena satu key selalu ke satu partisi, penting untuk deret waktu dan evaluasi tren; (b) beban tersebar ke 3 partisi sehingga hingga 3 konsumer dalam satu group dapat paralel; (c) kardinalitas 8 key cukup untuk sebaran wajar. Alternatif `location` ditolak karena hanya 3 nilai (sebaran timpang, partisi panas pada sterilizer).
Bukti ketahanan: `scripts/test_kafka_recovery.sh` — sink dimatikan 40 detik, LAG naik, setelah dinyalakan LAG kembali ~0 dan tidak ada jendela kosong di InfluxDB. [ISI: tempel hasil dan screenshot]

## 5. Skema InfluxDB (F3)
- Measurement `sensor_reading`; **tag**: `device_id`, `location`, `sensor_type`, `unit` (kardinalitas rendah, dipakai filter/grup); **field**: `value` (float). Nilai terukur tidak dijadikan tag agar kardinalitas series tidak meledak (8 series).
- Bucket `pks_raw` retensi **7 hari**; task Flux `downsample_1m` (tiap 1 menit, offset 10 dtk, jendela menit penuh yang sudah selesai) menulis rata-rata ke `pks_1m` retensi **90 hari**; `pks_events` (30 hari) untuk `alert_event` dan `actuator_event`.
- Konsekuensi: rata-rata 1 menit menyembunyikan lonjakan singkat (spike); untuk produksi sebaiknya simpan juga `max` dan `min`.

## 6. Dashboard, Aturan, dan Aktuator (F4–F6)
Dashboard: 4 grafik tren (2 seri/grafik), 8 gauge dengan warna ambang, tabel ONLINE/OFFLINE (offline bila tidak ada data > 10 dtk), daftar 15 alert terbaru, status aktuator, kontrol manual.
Aturan (dengan *hysteresis* agar tidak berkedip): R1 suhu > 135 °C → tutup katup uap + nyalakan pompa; R2 tekanan > 3,0 bar → tutup katup + alarm; R3 tekanan < 2,5 bar → peringatan; R4 level CPO > 90 % → alarm. Setiap transisi (triggered/resolved) dicatat ke InfluxDB dan dashboard. Aksi pemulihan dijalankan hanya bila tidak ada aturan lain yang masih menahan aktuator yang sama.
Aktuator virtual menerima perintah di `pks/cmd/#`, mengubah state, dan menerbitkan `pks/status/#`; simulator membaca status itu sehingga suhu benar-benar turun saat katup ditutup (*closed loop*). Mode otomatis dapat dimatikan dari dashboard; mode manual memakai switch/slider.

## 7. Evaluasi Kritis dan Keterbatasan
1. **Titik tunggal kegagalan**: satu broker MQTT, satu broker Kafka (RF=1), satu InfluxDB.
2. **Celah at-least-once di bridge**: pesan MQTT di-ACK sebelum Kafka mengonfirmasi; jika bridge crash di antara keduanya, pesan hilang. Duplikat di sisi sink ditangani oleh idempotensi Influx.
3. **Keamanan**: tanpa TLS, autentikasi, dan ACL; token Influx di environment variable.
4. **State aturan di memori Node-RED**: restart menghapus daftar alert aktif dan konteks last-seen.
5. **Aturan hanya satu lapis & berbasis nilai sesaat**: rentan terhadap noise/outlier; belum ada validasi kualitas sensor atau deteksi anomali berbasis tren.
6. **Aktuator tunggal untuk dua sterilizer**: penyederhanaan; di pabrik, tiap sterilizer punya katup sendiri.
7. **Simulator ≠ proses nyata**: dinamika model orde-1 sederhana; hasil tuning ambang tidak bisa langsung dipakai.
8. **Pengujian beban belum dilakukan** (8 aliran × 1 Hz jauh di bawah kapasitas; skala ribuan sensor belum teruji). [ISI jika sempat mengukur]

## 8. Usulan untuk Produksi
- **Ketersediaan**: klaster MQTT (mis. EMQX), Kafka ≥ 3 broker dengan RF=3, `min.insync.replicas=2`, `acks=all`; InfluxDB dengan backup/replikasi atau layanan terkelola.
- **Keamanan**: TLS, sertifikat/ID per perangkat, ACL per topik (sensor hanya boleh *publish* ke topiknya; hanya layanan kontrol yang boleh publish `pks/cmd/#`), rotasi secret.
- **Edge**: gateway di pabrik (Modbus/OPC-UA → MQTT) dengan buffer lokal agar data tidak hilang saat WAN putus; sinkronisasi waktu NTP.
- **Kualitas data**: Schema Registry (Avro/Protobuf) + Kafka Connect untuk sink; DLQ dipantau; *quality flag* per pembacaan.
- **Alerting**: Grafana/Alertmanager dengan deduplikasi, eskalasi, dan jendela waktu (mis. suhu > 135 °C selama 10 dtk) untuk menekan *alert fatigue*; evaluasi aturan sebagai stream processor (Kafka Streams/Flink).
- **Keselamatan**: kontrol kritis (penutupan katup uap) harus tetap pada PLC/SIS dengan *interlock*; sistem IoT ini hanya penasihat/supervisi, bukan lapisan pengaman utama.
- **Observabilitas & kapasitas**: metrik LAG consumer, latensi ujung ke ujung, ukuran series Influx; uji beban sebelum rollout.

## 9. Pengujian [ISI]
Tabel hasil: skenario (anomali suhu, tekanan, dropout, consumer mati, mode manual) – hasil yang diharapkan – hasil aktual – bukti (screenshot).

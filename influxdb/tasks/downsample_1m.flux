import "date"

option task = {name: "downsample_1m", every: 1m, offset: 10s}

// Ambil jendela 1 menit penuh yang sudah selesai (sejajar batas menit),
// supaya hasil agregasi tidak tertimpa jendela parsial.
stop_t = date.truncate(t: now(), unit: 1m)
start_t = date.sub(d: 1m, from: stop_t)

from(bucket: "pks_raw")
    |> range(start: start_t, stop: stop_t)
    |> filter(fn: (r) => r._measurement == "sensor_reading" and r._field == "value")
    |> aggregateWindow(every: 1m, fn: mean, createEmpty: false)
    |> to(bucket: "pks_1m", org: "pks")

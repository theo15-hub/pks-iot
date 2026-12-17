FROM influxdb:2.7
COPY --chmod=755 init/10-setup.sh /docker-entrypoint-initdb.d/10-setup.sh
COPY tasks/downsample_1m.flux /tasks/downsample_1m.flux

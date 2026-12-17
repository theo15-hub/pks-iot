FROM nodered/node-red:latest
# Tambah paket dashboard TANPA menimpa package.json bawaan image (kalau ditimpa, node-red ikut terhapus)
RUN npm install node-red-dashboard@3.6.6 --ignore-scripts --omit=dev --no-update-notifier --no-fund
COPY --chown=node-red:node-red flows.json /data/flows.json

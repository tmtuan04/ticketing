# Image chạy load test trong cluster K8s (Phase 4 B7, xem deploy/k8s/loadtest/run.sh): một image cho
# cả ba bước seed (node) → k6 → verify (node), để không phải đưa script vào cluster bằng ConfigMap
# (seed.json ~1,6 MB vượt giới hạn 1 MiB của ConfigMap). Build context: thư mục loadtest/.
FROM grafana/k6:0.54.0 AS k6

FROM node:24-alpine
WORKDIR /loadtest
# seed.mjs/verify.mjs chỉ cần pg (ở compose dùng node_modules gốc của repo); ghim đúng bản trong lock gốc.
RUN npm install --no-save --no-package-lock --omit=dev pg@8.23.1 && npm cache clean --force
# k6 là một binary Go tĩnh, chép thẳng sang image node được.
COPY --from=k6 /usr/bin/k6 /usr/bin/k6
COPY seed.mjs verify.mjs ./
COPY k6 ./k6
USER node

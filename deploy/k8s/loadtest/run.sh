#!/bin/bash
# Load test Phase 3 chạy trong cluster (B7, PLAN.md §4.6). Mỗi bước là một Job dùng image
# ticketing/loadtest (loadtest/Dockerfile), chung PVC loadtest-data (pvc.yaml):
#   run.sh seed                 tạo event 100 ghế + 5.000 user có JWT ký sẵn → /data/seed.json
#   run.sh k6 <script>          k6 chạy loadtest/k6/<script>.js, summary chép về loadtest/results/<script>.json
#   run.sh verify               loadtest/verify.mjs: 17 bất biến chéo DB (thoát 1 nếu có FAIL)
# Biến môi trường của seed (USERS, ROWS, ...), k6 (VUS, RATE, MIX, PEAK, ...) và verify
# (VERIFY_TIMEOUT_SEC, ...) đặt ở máy host được chuyển nguyên vào pod.
set -euo pipefail
K="kubectl --context kind-ticketing -n ticketing"
ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
STEP=${1:?seed | k6 <script> | verify}
SCRIPT=${2:-}

# Env chuyển vào pod: chỉ những biến đang được đặt ở host.
PASS=(USERS ROWS SEATS_PER_ROW PRICE TOKEN_TTL_SEC
      VUS RATE DURATION HOT_SEATS SEATS_PER_HOLD THINK_MS MIX POLL_MS INTENT_WAIT_MS SETTLE_WAIT_MS
      LATE_MARGIN_MS GRACEFUL_STOP PEAK RAMP HOLD_PEAK RATE_LIMIT_HOLD RATE_LIMIT_WINDOW_SEC
      RECOVERY_RATE RECOVERY_FOR VERIFY_TIMEOUT_SEC VERIFY_GRACE_SEC)
env_yaml() {
  for v in "${PASS[@]}"; do
    [ -n "${!v:-}" ] && printf '            - { name: %s, value: "%s" }\n' "$v" "${!v}"
  done
  return 0
}

# Gateway secret có hậu tố hash (secretGenerator), lấy tên đang dùng từ Deployment.
GW_SECRET=$($K get deploy gateway -o jsonpath='{.spec.template.spec.containers[0].envFrom[*].secretRef.name}')
# Biến chung: user/mật khẩu Postgres (K8s tự thay $(VAR) bằng biến khai báo trước nó).
DB_ENV='            - name: POSTGRES_USER
              valueFrom: { secretKeyRef: { name: postgres-auth, key: POSTGRES_USER } }
            - name: POSTGRES_PASSWORD
              valueFrom: { secretKeyRef: { name: postgres-auth, key: POSTGRES_PASSWORD } }
            - { name: SEED_OUT, value: /data/seed.json }'

case "$STEP" in
  seed)
    NAME=loadtest-seed; APP=loadtest; CPU=1; MEM=1Gi
    CMD='["node", "seed.mjs"]'
    EXTRA="$DB_ENV
            - { name: GATEWAY_URL, value: http://gateway:3000 }
            - { name: AUTH_DB_URL, value: postgresql://\$(POSTGRES_USER):\$(POSTGRES_PASSWORD)@postgres:5432/auth_db }"
    ENVFROM="          envFrom:
            - secretRef: { name: $GW_SECRET }" ;;
  verify)
    NAME=loadtest-verify; APP=loadtest; CPU=500m; MEM=512Mi
    CMD='["node", "verify.mjs"]'
    EXTRA="$DB_ENV
            - { name: DB_BASE_URL, value: postgresql://\$(POSTGRES_USER):\$(POSTGRES_PASSWORD)@postgres:5432 }"
    ENVFROM="" ;;
  k6)
    [ -f "$ROOT/loadtest/k6/$SCRIPT.js" ] || { echo "không có loadtest/k6/$SCRIPT.js"; exit 1; }
    # app=k6 không được vào Postgres (chỉ app=loadtest), giống k6 ở compose chỉ gọi HTTP.
    # k6 đi qua Traefik (Service ClusterIP của ingress) như client thật, giống compose đi qua nginx
    # gateway-lb. Tên có dấu chấm cuối (FQDN tuyệt đối): không có nó, ndots:5 của pod khiến mỗi lần
    # tra DNS thử lần lượt các search domain, 5.000 VU cùng tra lúc khởi động thành ~20.000 truy vấn.
    NAME=loadtest-k6; APP=k6; CPU=2; MEM=3Gi
    # In summary ra log giữa hai dấu mốc để chép về máy (pod đã kết thúc thì không kubectl cp được).
    CMD='["sh", "-c", "k6 run -q --summary-export /tmp/summary.json k6/'"$SCRIPT"'.js; rc=$?; echo ===SUMMARY===; cat /tmp/summary.json; echo; echo ===END===; exit $rc"]'
    EXTRA="            - { name: SEED_FILE, value: /data/seed.json }
            - { name: BASE_URL, value: http://traefik.traefik.svc.cluster.local./api }
            - { name: PAY_URL, value: http://traefik.traefik.svc.cluster.local./pay }"
    ENVFROM="" ;;
  *) echo "bước không hợp lệ: $STEP"; exit 1 ;;
esac

$K apply -f "$ROOT/deploy/k8s/loadtest/pvc.yaml" >/dev/null
$K delete job "$NAME" --ignore-not-found >/dev/null
$K apply -f - >/dev/null <<YAML
apiVersion: batch/v1
kind: Job
metadata:
  name: $NAME
  labels: { app: $APP, app.kubernetes.io/component: loadtest }
spec:
  backoffLimit: 0
  template:
    metadata:
      # component=loadtest: NetworkPolicy edge cho gọi gateway/payment; app=loadtest: policy
      # postgres cho seed/verify vào DB.
      labels: { app: $APP, app.kubernetes.io/component: loadtest }
    spec:
      restartPolicy: Never
      securityContext: { runAsNonRoot: true, runAsUser: 1000 }
      containers:
        - name: $NAME
          image: ticketing/loadtest:local
          imagePullPolicy: Never
          command: $CMD
$ENVFROM
          env:
$EXTRA
$(env_yaml)
          resources:
            requests: { cpu: "$CPU", memory: 256Mi }
            # k6 giới hạn 2 CPU như ở compose; seed/verify không cần giới hạn CPU.
            limits: { memory: $MEM$( [ "$STEP" = k6 ] && echo ', cpu: "2"' ) }
          volumeMounts:
            - { name: data, mountPath: /data }
      volumes:
        - name: data
          persistentVolumeClaim: { claimName: loadtest-data }
YAML

echo ">> $(date +%T) job/$NAME ${SCRIPT}"
# Chờ Job kết thúc (thành công hay thất bại), rồi in log.
until [ -n "$($K get job "$NAME" -o jsonpath='{.status.succeeded}{.status.failed}')" ]; do sleep 3; done
LOG=$($K logs job/"$NAME" --tail=-1)
ok=$($K get job "$NAME" -o jsonpath='{.status.succeeded}')

if [ "$STEP" = k6 ]; then
  mkdir -p "$ROOT/loadtest/results"
  printf '%s\n' "$LOG" | sed -n '/^===SUMMARY===$/,/^===END===$/p' | sed '1d;$d' > "$ROOT/loadtest/results/$SCRIPT.json"
  printf '%s\n' "$LOG" | sed '/^===SUMMARY===$/,$d'
  echo ">> summary: loadtest/results/$SCRIPT.json"
else
  printf '%s\n' "$LOG"
fi
[ "$ok" = 1 ] || { echo ">> job/$NAME FAILED"; exit 1; }

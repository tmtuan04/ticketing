#!/bin/bash
# Kiểm thử B8 (PLAN.md §4.5): gây sự cố giữa lúc k6 đang chạy trong cluster, rồi kiểm 17 bất biến.
#   chaos.sh roll [deploy...]   contention open model + rolling restart lần lượt (mặc định inventory gateway);
#                               SCRIPT=full_flow để restart giữa luồng Saga (vd order payment catalog)
#   chaos.sh saga               full_flow + kill cứng (SIGKILL) 1 pod order rồi 1 pod payment giữa Saga
#   chaos.sh redis              contention open model + kill cứng pod Redis (hold phải đi thẳng Postgres)
# Cần overlay loadtest (K8S_ENV=loadtest make k8s-deploy: ≥ 2 bản mỗi service, rate limit nới).
# Mỗi lần chạy tự seed event mới. Tham số k6 qua biến môi trường như make k8s-loadtest
# (mặc định roll/redis: RATE=500 DURATION=90s, tải bền vững để lỗi đếm được là do sự cố, không phải
# do quá tải như closed model 5.000 VU). AT: giây sau khi tải bắt đầu mới gây sự cố (mặc định 15).
set -euo pipefail
K="kubectl --context kind-ticketing -n ticketing"
DIR="$(cd "$(dirname "$0")" && pwd)"
RUN="$DIR/../loadtest/run.sh"
MODE=${1:?roll | saga | redis}; shift || true
AT=${AT:-15}
log() { echo ">> $(date +%T) $*"; }

case "$MODE" in
  roll|redis) SCRIPT=${SCRIPT:-contention}
    [ "$SCRIPT" = contention ] && export RATE=${RATE:-500} DURATION=${DURATION:-90s} ;;
  saga) SCRIPT=full_flow ;;
  *) echo "kịch bản không hợp lệ: $MODE"; exit 1 ;;
esac

bash "$RUN" seed | tail -2
$K delete job loadtest-k6 --ignore-not-found --wait >/dev/null
out=$(mktemp)
bash "$RUN" k6 "$SCRIPT" >"$out" 2>&1 &
k6pid=$!
# Tải bắt đầu khi setup() của k6 in dòng console đầu tiên (sau khi khởi tạo xong mọi VU).
until $K logs job/loadtest-k6 2>/dev/null | grep -q 'source=console'; do sleep 1; done
log "k6 $SCRIPT bắt đầu tải; gây sự cố sau ${AT}s"
sleep "$AT"

case "$MODE" in
  roll)
    for d in "${@:-inventory gateway}"; do
      for x in $d; do
        log "rollout restart deploy/$x"
        $K rollout restart deploy/"$x" >/dev/null
        $K rollout status deploy/"$x" --timeout=180s >/dev/null
        log "deploy/$x đã rollout xong"
        sleep 10
      done
    done ;;
  saga)
    for app in order payment; do
      p=$($K get pods -l app=$app -o name | head -1)
      log "kill cứng $p"
      $K delete "$p" --grace-period=0 --force >/dev/null 2>&1
      sleep 20
    done ;;
  redis)
    p=$($K get pods -l app=redis -o name | head -1)
    log "kill cứng $p"
    $K delete "$p" --grace-period=0 --force >/dev/null 2>&1
    $K rollout status deploy/redis --timeout=120s >/dev/null
    log "Redis mới Ready (rỗng)" ;;
esac

wait $k6pid || true
log "k6 xong"
grep -E "checks\.\.|http_reqs\.\.|http_req_duration\.\.|status:|seats_won|seats_sold|saga_stuck|saga_final|status:(confirmed|cancelled|refunded)|flow_unexpected|hold_unexpected" "$out" || cat "$out"
rm -f "$out"
bash "$RUN" verify | grep -E "seats  |holds  |orders |intents|FAIL|invariants"

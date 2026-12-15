#!/bin/bash
# Kiểm thử B5 (PLAN.md §4.6): tải nhẹ trong cluster (k6, deploy/k8s/test/lbprobe.js) qua gateway, để
#   - đo RPC ListSeatAvailability mỗi pod inventory nhận (cân bằng tải gRPC):  lbtest.sh count
#   - rolling restart lần lượt các deployment giữa lúc tải, đếm request lỗi:      lbtest.sh roll inventory gateway ...
# Biến môi trường: DUR (thời lượng k6, mặc định 60s), VUS (5), GAP (giây nghỉ giữa các lần restart, 20),
# EVENT (id event đã publish; mặc định lấy event đầu tiên qua http://localhost/api/events).
set -euo pipefail
K="kubectl --context kind-ticketing -n ticketing"
DIR="$(cd "$(dirname "$0")" && pwd)"
MODE=${1:-count}; shift || true
DUR=${DUR:-60s}; VUS=${VUS:-5}; GAP=${GAP:-20}
EVENT=${EVENT:-$(curl -sf "http://localhost/api/events?pageSize=1" \
  | node -e 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>process.stdout.write(JSON.parse(s).events[0]?.id??""))')}
[ -n "$EVENT" ] || { echo "không có event đã publish: chạy make k8s-e2e trước"; exit 1; }

$K delete pod lbtest --ignore-not-found >/dev/null
$K create configmap lbtest --from-file=lbprobe.js="$DIR/lbprobe.js" --dry-run=client -o yaml | $K apply -f - >/dev/null
# Label loadtest: NetworkPolicy edge (base/networkpolicy.yaml) chỉ cho pod mang label này gọi gateway.
$K run lbtest --restart=Never --image=grafana/k6 --labels=app.kubernetes.io/component=loadtest --overrides='{"spec":{"containers":[{"name":"lbtest","image":"grafana/k6",
  "args":["run","-q","/s/lbprobe.js"],
  "env":[{"name":"EVENT","value":"'"$EVENT"'"},{"name":"DURATION","value":"'"$DUR"'"},{"name":"VUS","value":"'"$VUS"'"}],
  "volumeMounts":[{"name":"s","mountPath":"/s"}]}],"volumes":[{"name":"s","configMap":{"name":"lbtest"}}]}}' >/dev/null
$K wait --for=condition=Ready pod/lbtest --timeout=120s >/dev/null
start=$(date +%s); echo ">> k6 $DUR, $VUS VU, event $EVENT"

if [ "$MODE" = roll ]; then
  sleep 10
  for d in "$@"; do
    echo ">> $(date +%T) rollout restart $d"
    $K rollout restart deploy/"$d" >/dev/null; $K rollout status deploy/"$d" --timeout=180s >/dev/null; sleep "$GAP"
  done
fi

$K wait --for=jsonpath='{.status.phase}'=Succeeded pod/lbtest --timeout=600s >/dev/null
$K logs lbtest | grep -E "checks_succeeded|http_reqs|http_req_duration" || true
echo "request lỗi: $($K logs lbtest | grep -c 'status=' || true)"
if [ "$MODE" = count ]; then
  since=$(( $(date +%s) - start + 5 ))
  echo ">> RPC ListSeatAvailability mỗi pod inventory trong ${since}s:"
  for p in $($K get pods -l app=inventory -o name); do
    echo "   $p $($K logs "$p" --since="${since}s" | grep -c ListSeatAvailability || true)"
  done
fi
$K delete pod lbtest >/dev/null; $K delete configmap lbtest >/dev/null

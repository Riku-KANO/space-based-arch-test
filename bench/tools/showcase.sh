#!/usr/bin/env bash
# Not a measurement: a short scripted run that captures real terminal output for slides
# (kubectl pod views while scaling / after kill -9, Redpanda consumer-group lag while PostgreSQL is down,
#  and the genuine k6 end-of-test summary). Output: <output dir>/raw/*.txt.   usage: showcase.sh [output dir], on the k3s host
set -u
cd "$(dirname "$0")/../.." || exit 1
HOST=${SBA_HOST:-172.30.0.2}
K6=${K6_BIN:-k6}
O=${1:-results/runs/slides}/raw; mkdir -p "$O"
SCRIPT=$O/load_with_default_summary.js   # without handleSummary, k6 prints its own end-of-test summary
sed '/^export function handleSummary/,$d' bench/k6/load.js > "$SCRIPT"
cap() { # cap <file> <command...>: append "$ cmd" + output with a timestamp header
  local f=$1; shift
  { echo "# $(date +%H:%M:%S) JST"; echo "\$ $*"; eval "$*" 2>&1; echo; } >> "$O/$f"
}
rm -f $O/*.txt
kubectl -n sba-bench scale deploy/api-a --replicas=0 >/dev/null
kubectl -n sba-bench scale deploy/pu --replicas=2 >/dev/null
kubectl -n sba-bench rollout status deploy/pu --timeout=180s >/dev/null
sleep 5
# 1) scaling PUs 2 -> 4
cap pods_scaling.txt "kubectl -n sba-bench get pods -l app=pu -o wide"
kubectl -n sba-bench scale deploy/pu --replicas=4 >/dev/null
sleep 3; cap pods_scaling.txt "kubectl -n sba-bench get pods -l app=pu -o wide"
kubectl -n sba-bench rollout status deploy/pu --timeout=180s >/dev/null; sleep 3
cap pods_scaling.txt "kubectl -n sba-bench get pods -l app=pu -o wide"
cap pods_scaling.txt "kubectl -n sba-bench logs \$(kubectl -n sba-bench get pod -l app=pu -o name | head -n 1) | grep -A7 'Members {size:4' | tail -n 8"
GRIDCNT='curl -s http://$(kubectl -n sba-bench get pod -l app=pu --field-selector=status.phase=Running -o jsonpath={.items[0].status.podIP}):8080/admin/grid | python3 -c "import sys,json; d=json.load(sys.stdin); print(\\"members=%d  shows_in_grid=%d\\" % (d[\\"members\\"], len(d[\\"stock\\"])))"'
cap pods_scaling.txt "$GRIDCNT"
kubectl -n sba-bench scale deploy/pu --replicas=2 >/dev/null; sleep 15
cap pods_scaling.txt "kubectl -n sba-bench get pods -l app=pu"
cap pods_scaling.txt "$GRIDCNT"
curl -s -XPOST "http://$(kubectl -n sba-bench get pod -l app=pu -o jsonpath='{.items[0].status.podIP}'):8080/admin/reload" >/dev/null
cap pods_scaling.txt "$GRIDCNT   # after /admin/reload (data reader)"
# 2) load + PostgreSQL stop: watch the pump backlog (consumer-group lag)
"$K6" run -q -e BASE_URL=http://$HOST:30081 -e MODE=rate -e RATE=1000 -e DURATION=60s "$SCRIPT" > $O/k6_summary_raw.txt 2>&1 &
K=$!
sleep 12; cap redpanda_lag.txt "kubectl -n sba-bench exec deploy/redpanda -- rpk group describe writer | head -n 14"
kubectl -n sba-bench scale deploy/pg --replicas=0 >/dev/null; echo "# $(date +%H:%M:%S) JST  (PostgreSQL scaled to 0)" >> $O/redpanda_lag.txt; echo >> $O/redpanda_lag.txt
sleep 10; cap redpanda_lag.txt "kubectl -n sba-bench get pods -l 'app in (pg,writer,pu)'"
cap redpanda_lag.txt "kubectl -n sba-bench exec deploy/redpanda -- rpk group describe writer | head -n 14"
sleep 10; cap redpanda_lag.txt "kubectl -n sba-bench exec deploy/redpanda -- rpk group describe writer | head -n 14"
kubectl -n sba-bench scale deploy/pg --replicas=1 >/dev/null; echo "# $(date +%H:%M:%S) JST  (PostgreSQL scaled to 1)" >> $O/redpanda_lag.txt; echo >> $O/redpanda_lag.txt
kubectl -n sba-bench wait --for=condition=Ready pod -l app=pg --timeout=120s >/dev/null
sleep 3; cap redpanda_lag.txt "kubectl -n sba-bench exec deploy/redpanda -- rpk group describe writer | head -n 14"
sleep 8; cap redpanda_lag.txt "kubectl -n sba-bench exec deploy/redpanda -- rpk group describe writer | head -n 14"
wait $K
# 3) kill -9 one PU under load
"$K6" run -q -e BASE_URL=http://$HOST:30081 -e MODE=rate -e RATE=1000 -e DURATION=40s "$SCRIPT" > $O/k6_summary_kill_raw.txt 2>&1 &
K=$!
sleep 10
V=$(kubectl -n sba-bench get pod -l app=pu -o jsonpath='{.items[0].metadata.name}')
cap pods_kill.txt "kubectl -n sba-bench get pods -l app=pu -o wide"
sudo kill -9 "$(pgrep -f "sba.pod=$V" | head -n 1)"; echo "# $(date +%H:%M:%S) JST  (kill -9 the JVM of $V)" >> $O/pods_kill.txt; echo >> $O/pods_kill.txt
sleep 1; cap pods_kill.txt "kubectl -n sba-bench get pods -l app=pu -o wide"
sleep 6; cap pods_kill.txt "kubectl -n sba-bench get pods -l app=pu -o wide"
sleep 15; cap pods_kill.txt "kubectl -n sba-bench get pods -l app=pu -o wide"
cap pods_kill.txt "kubectl -n sba-bench logs $V --previous --tail=3 2>/dev/null | cut -c1-150; kubectl -n sba-bench logs $V --tail=4 | cut -c1-150"
wait $K
for p in $(kubectl -n sba-bench get pod -l app=pu -o name); do kubectl -n sba-bench logs $p --previous 2>/dev/null | grep -B3 -A14 NullPointerException | head -n 40; kubectl -n sba-bench logs $p 2>/dev/null | grep -B3 -A14 NullPointerException | head -n 40; done > $O/npe_stack_diag.txt
kubectl -n sba-bench delete pod $V --wait=false >/dev/null
cap writer_stats.txt "curl -s http://$HOST:30082/stats"
cap haproxy_backend.txt "curl -s 'http://$HOST:30404/stats;csv' | awk -F, '\$1 ~ /be_b/ && \$18 != \"MAINT (resolution)\" {print \$1,\$2,\$18,\"2xx=\"\$40,\"5xx=\"\$44}'"
echo "captured into $O"

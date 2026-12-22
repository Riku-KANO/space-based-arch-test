#!/usr/bin/env bash
# CPU (cores) and throttling per pod in the middle of a k6 run, on a cluster with k6 pods (GKE, kind).
# usage: diag-cpu.sh <A|B> <vus> <seconds, at least 20>
set -euo pipefail
[ $# = 3 ] || { sed -n 3p "$0"; exit 2; }
sys=$1 vus=$2 dur=$3
sba() { kubectl ${KUBE_CONTEXT:+--context "$KUBE_CONTEXT"} -n sba-bench "$@"; }
port=8081; [ "$sys" = B ] && port=8080
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
k6=$(sba get pod -l app=k6 -o jsonpath='{.items[0].metadata.name}')
pods=$(sba get pods -l 'app in (pu,api-a,router,k6,pg,redpanda,writer)' -o jsonpath='{range .items[*]}{.metadata.name} {.spec.containers[0].name}{"\n"}{end}')
snap() { while read -r p c; do (echo "$p $(sba exec "$p" -c "$c" -- cat /sys/fs/cgroup/cpu.stat 2>/dev/null </dev/null | tr '\n' ' ')") & done <<< "$pods"; wait; }

sba exec "$k6" -- k6 run -q -e BASE_URL="http://router.sba-bench.svc.cluster.local:$port" -e MODE=vus -e VUS="$vus" -e DURATION="${dur}s" \
  -e SUMMARY=/tmp/diag.json /scripts/load.js >/dev/null 2>&1 &
load=$!
sleep 8
t1=$(date +%s); (snap) > "$tmp/1"
sleep $((dur - 16))
t2=$(date +%s); (snap) > "$tmp/2"
wait $load || true
python3 - "$tmp/1" "$tmp/2" $((t2 - t1)) <<'PY'
import sys
def read(path):
    rows = (line.split() for line in open(path))
    return {r[0]: dict(zip(r[1::2], map(int, r[2::2]))) for r in rows if len(r) > 2}
a, b, dt = read(sys.argv[1]), read(sys.argv[2]), int(sys.argv[3])
for p in sorted(a.keys() & b.keys()):
    d = lambda k: b[p].get(k, 0) - a[p].get(k, 0)
    print(f"{p:40s} cpu={d('usage_usec') / 1e6 / dt:5.2f} throttled_periods={d('nr_throttled')}/{d('nr_periods')} throttled_s_per_s={d('throttled_usec') / 1e6 / dt:4.2f}")
PY
sba exec "$k6" -- cat /tmp/diag.json | python3 -c "
import json, sys
m = json.load(sys.stdin)['metrics']; v = m['http_req_duration']['values']
print('rps', round(m['http_reqs']['values']['rate']), 'p50', round(v['med'], 1), 'p99', round(v['p(99)'], 1))"

#!/usr/bin/env bash
# Profile a single PU under load with JFR, on the k3s host.
# usage: diag-profile.sh <label> [PUMP_MODE]      sync (default) | async | off = no data pump at all, to see what it costs
# Leaves deploy/pu changed; run deploy/k8s/deploy.sh k3s afterwards.
set -euo pipefail
label=${1:?usage: diag-profile.sh <label> [sync|async|off]}
pump=${2:-sync}
root=$(cd "$(dirname "$0")/../.." && pwd)
url=http://${SBA_HOST:-172.30.0.2}:30081
out=$root/results/runs/diag/$label
jfr=$root/runtime/jfr
sba() { kubectl -n sba-bench "$@"; }

mkdir -p "$out" "$jfr"; chmod 777 "$jfr"; rm -f "$jfr"/*
sba scale deploy/api-a deploy/pu --replicas=0 >/dev/null
sba patch deploy/pu --type=strategic -p "{\"spec\":{\"template\":{\"spec\":{
  \"volumes\":[{\"name\":\"jfr\",\"hostPath\":{\"path\":\"$jfr\"}}],
  \"containers\":[{\"name\":\"pu\",\"volumeMounts\":[{\"name\":\"jfr\",\"mountPath\":\"/jfr\"}]}]}}}}" >/dev/null
sba set env deploy/pu HZ_MIN_CLUSTER=0 PUMP_MODE="$pump" \
  JAVA_TOOL_OPTIONS='-XX:StartFlightRecording=delay=60s,duration=30s,settings=profile,filename=/jfr/rec.jfr' >/dev/null
sba scale deploy/pu --replicas=1 >/dev/null
sba rollout status deploy/pu --timeout=180s >/dev/null
until [ "$(sba get pods -l app=pu --no-headers | wc -l)" -eq 1 ]; do sleep 2; done
sleep 3
read -r ip uid < <(sba get pod -l app=pu -o jsonpath='{.items[0].status.podIP} {.items[0].metadata.uid}{"\n"}')
curl -fsS -XPOST "http://$ip:8080/admin/reload"; echo

load() { "${K6_BIN:-k6}" run -q -e BASE_URL="$url" -e MODE=vus -e VUS=256 -e DURATION=40s -e SUMMARY="$1" "$root/bench/k6/load.js" >/dev/null 2>&1 || true; }
cpu() { awk '/^usage_usec/{u=$2} /^throttled_usec/{t=$2} END{print u, t}' /sys/fs/cgroup/kubepods/burstable/pod"$uid"/cpu.stat; }
load /dev/null
before=$(cpu)
load "$out/k6.json"
after=$(cpu)
# shellcheck disable=SC2086  # each holds two numbers
python3 - "$out/k6.json" $before $after <<'PY'
import json, sys
m = json.load(open(sys.argv[1]))["metrics"]
u0, t0, u1, t1 = (int(x) / 1e6 for x in sys.argv[2:])
count = lambda name: m.get(name, {}).get("values", {}).get("count", 0)
n = count("http_reqs")
print(f"reqs={n} ok={count('res_ok')} failed={count('res_failed')} rps={m['http_reqs']['values']['rate']:.0f} "
      f"p50={m['http_req_duration']['values']['med']:.1f} cpu_s={u1 - u0:.1f} cpu_us_per_req={(u1 - u0) / n * 1e6:.0f} throttled_s={t1 - t0:.1f}")
PY
sleep 15
cp "$jfr/rec.jfr" "$out/rec.jfr"
echo "wrote $out/rec.jfr; read it with bench/tools/jfr-top.py"

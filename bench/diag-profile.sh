#!/usr/bin/env bash
# Diagnostic: profile a single PU under load with JFR (and optionally with the data pump disabled).
# usage: diag-profile.sh <label> [PUMP_MODE]
set -e
cd /workspace/sba-ticket
source /workspace/k8s-research/scripts/env.sh
L=$1; PM=${2:-on}
OUT=results/diag/$L; mkdir -p $OUT runtime/jfr; chmod 777 runtime/jfr; rm -f runtime/jfr/*
kubectl -n sba-bench scale deploy/api-a --replicas=0 >/dev/null
kubectl replace -f k8s/40-pu.yaml >/dev/null
kubectl -n sba-bench patch deploy pu --type=json -p='[{"op":"add","path":"/spec/template/spec/volumes/-","value":{"name":"jfr","hostPath":{"path":"/workspace/sba-ticket/runtime/jfr"}}},{"op":"add","path":"/spec/template/spec/containers/0/volumeMounts/-","value":{"name":"jfr","mountPath":"/jfr"}}]' >/dev/null
kubectl -n sba-bench set env deploy/pu PUMP_MODE=$PM JAVA_TOOL_OPTIONS='-XX:StartFlightRecording=delay=60s,duration=30s,settings=profile,filename=/jfr/rec.jfr' >/dev/null
kubectl -n sba-bench scale deploy/pu --replicas=1 >/dev/null
sleep 5; kubectl -n sba-bench rollout status deploy/pu --timeout=180s >/dev/null
while [ "$(kubectl -n sba-bench get pods -l app=pu --no-headers | wc -l)" != "1" ]; do sleep 2; done
sleep 3
PUIP=$(kubectl -n sba-bench get pod -l app=pu -o jsonpath='{.items[0].status.podIP}')
curl -s -XPOST http://$PUIP:8080/admin/reload; echo
T0=$(date +%s)
UID_=$(kubectl -n sba-bench get pod -l app=pu -o jsonpath='{.items[0].metadata.uid}')
CG=/sys/fs/cgroup/kubepods/burstable/pod$UID_
/workspace/tools/k6/k6 run -q -e BASE_URL=http://172.30.0.2:30081 -e MODE=vus -e VUS=256 -e DURATION=40s -e SUMMARY=/dev/null bench/k6/load.js >/dev/null 2>&1 || true
U0=$(awk '/usage_usec/{print $2}' $CG/cpu.stat); TH0=$(awk '/throttled_usec/{print $2}' $CG/cpu.stat)
/workspace/tools/k6/k6 run -q -e BASE_URL=http://172.30.0.2:30081 -e MODE=vus -e VUS=256 -e DURATION=40s -e SUMMARY=$OUT/k6.json bench/k6/load.js >/dev/null 2>&1 || true
U1=$(awk '/usage_usec/{print $2}' $CG/cpu.stat); TH1=$(awk '/throttled_usec/{print $2}' $CG/cpu.stat)
python3 - $OUT/k6.json $U0 $U1 $TH0 $TH1 <<'PY'
import json,sys
m=json.load(open(sys.argv[1]))['metrics']; u=(int(sys.argv[3])-int(sys.argv[2]))/1e6; th=(int(sys.argv[5])-int(sys.argv[4]))/1e6
n=m['http_reqs']['values']['count']; ok=m.get('res_ok',{}).get('values',{}).get('count',0); fl=m.get('res_failed',{}).get('values',{}).get('count',0)
print(f"reqs={n} ok={ok} failed={fl} rps={m['http_reqs']['values']['rate']:.0f} p50={m['http_req_duration']['values']['med']:.1f} cpu_s={u:.1f} cpu_us_per_req={u/n*1e6:.0f} throttled_s={th:.1f}")
PY
sleep 15; ls -la runtime/jfr
cp runtime/jfr/rec.jfr $OUT/rec.jfr 2>/dev/null || true

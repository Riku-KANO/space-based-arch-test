#!/bin/bash
# usage: diag_cpu.sh <system A|B> <vus> <dur_s>   -> CPU (cores) and throttling per pod over the middle of a k6 run
export PATH=/home/box/google-cloud-sdk/bin:$PATH
NS=sba-bench; SYS=$1; VUS=$2; DUR=$3
[ "$SYS" = B ] && URL=http://router.sba-bench.svc.cluster.local:8080 || URL=http://router.sba-bench.svc.cluster.local:8081
K6=$(kubectl -n $NS get pod -l app=k6 -o jsonpath='{.items[0].metadata.name}')
PODS=$(kubectl -n $NS get pods -o jsonpath='{range .items[*]}{.metadata.name}{" "}{end}' | tr ' ' '\n' | grep -E '^(pu|api-a|router|k6|pg|redpanda|writer)-')
kubectl -n $NS exec $K6 -- k6 run -q -e BASE_URL=$URL -e MODE=vus -e VUS=$VUS -e DURATION=${DUR}s -e SUMMARY=/tmp/diag.json /scripts/load.js >/dev/null 2>&1 &
sleep 8
snap() { for p in $PODS; do c=$(kubectl -n $NS get pod $p -o jsonpath='{.spec.containers[0].name}'); echo "$p $(kubectl -n $NS exec $p -c $c -- cat /sys/fs/cgroup/cpu.stat 2>/dev/null | tr '\n' ' ')" & done; wait; }
T1=$(date +%s.%N); snap > /tmp/diag1.txt
sleep $((DUR-16))
T2=$(date +%s.%N); snap > /tmp/diag2.txt
wait
python3 - "$T1" "$T2" <<'PY'
import sys
t1,t2=float(sys.argv[1]),float(sys.argv[2])
def rd(f):
    o={}
    for l in open(f):
        a=l.split(); 
        if len(a)<3: continue
        kv=dict(zip(a[1::2],a[2::2])); o[a[0]]=kv
    return o
a,b=rd('/tmp/diag1.txt'),rd('/tmp/diag2.txt')
for p in sorted(b):
    if p not in a: continue
    du=(int(b[p]['usage_usec'])-int(a[p]['usage_usec']))/1e6/(t2-t1)
    th=(int(b[p].get('nr_throttled',0))-int(a[p].get('nr_throttled',0)))
    per=(int(b[p].get('nr_periods',0))-int(a[p].get('nr_periods',0)))
    tu=(int(b[p].get('throttled_usec',0))-int(a[p].get('throttled_usec',0)))/1e6/(t2-t1)
    print(f"{p:40s} cpu={du:5.2f} throttled_periods={th}/{per} throttled_s_per_s={tu:4.2f}")
PY
kubectl -n $NS exec $K6 -- cat /tmp/diag.json | python3 -c "import json,sys;m=json.load(sys.stdin)['metrics'];print('rps',round(m['http_reqs']['values']['rate']),'p50',round(m['http_req_duration']['values']['med'],1),'p99',round(m['http_req_duration']['values']['p(99)'],1))"

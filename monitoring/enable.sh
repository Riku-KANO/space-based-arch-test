#!/usr/bin/env bash
# Enable the monitoring stack (namespace monitoring) and attach JMX exporters to the sba-bench pods.
# Run only when no benchmark is running (it restarts the router and PU/API/writer pods).
set -e
cd /workspace/sba-ticket
source /workspace/k8s-research/scripts/env.sh
M=monitoring
kubectl apply -f $M/00-monitoring.yaml
# Grafana admin password: random, stored only in a 600-permission file, never printed
if ! kubectl -n monitoring get secret grafana-admin >/dev/null 2>&1; then
  umask 077; head -c 24 /dev/urandom | base64 | tr -d '/+=' > $M/.grafana-admin-password
  kubectl -n monitoring create secret generic grafana-admin --from-file=password=$M/.grafana-admin-password >/dev/null
fi
chmod 600 $M/.grafana-admin-password 2>/dev/null || true
/workspace/tools/pyenv/bin/python $M/make_dashboard.py
kubectl -n monitoring create configmap grafana-dash --from-file=sba-tickets.json=$M/dashboard.json --dry-run=client -o yaml | kubectl apply -f -
kubectl -n monitoring rollout restart deploy/grafana >/dev/null
# HAProxy built-in Prometheus endpoint (frontend :8405)
kubectl apply -f k8s/45-router.yaml
kubectl -n sba-bench rollout restart deploy/router >/dev/null
# JMX agent on API / PU / writer pods (volume + JAVA_OPTS)
for d in pu api-a writer; do
  kubectl -n sba-bench get deploy $d -o json | python3 -c "
import json,sys
d=json.load(sys.stdin); c=d['spec']['template']['spec']
if not any(v['name']=='jmx' for v in c.get('volumes',[])):
    c['volumes'].append({'name':'jmx','hostPath':{'path':'/workspace/sba-ticket/monitoring/jmx'}})
    c['containers'][0]['volumeMounts'].append({'name':'jmx','mountPath':'/jmx','readOnly':True})
    for e in c['containers'][0]['env']:
        if e['name']=='JAVA_OPTS': e['value']+=' -javaagent:/jmx/jmx_prometheus_javaagent.jar=9404:/jmx/config.yaml -Dhazelcast.jmx=true'
    json.dump(d,open('/tmp/sba-dep-$d.json','w')); print('patched $d')
else: print('already $d')
" && [ -f /tmp/sba-dep-$d.json ] && kubectl replace -f /tmp/sba-dep-$d.json && rm -f /tmp/sba-dep-$d.json || true
done
# Redpanda: expose consumer-group metrics on /public_metrics
kubectl -n sba-bench exec deploy/redpanda -- rpk cluster config set enable_consumer_group_metrics '["group","partition","consumer_lag"]' || true
kubectl -n monitoring rollout status deploy/prometheus --timeout=240s
kubectl -n monitoring rollout status deploy/grafana --timeout=240s
kubectl -n monitoring rollout status deploy/postgres-exporter --timeout=240s
echo enabled

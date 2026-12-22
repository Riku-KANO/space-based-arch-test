#!/usr/bin/env bash
# Prometheus + Grafana + exporters for the pods in sba-bench.   usage: deploy/monitoring/enable.sh k3s | gke
# Not while a benchmark is running: it costs CPU, and on k3s it restarts the PU, API and writer pods.
set -euo pipefail
target=${1:-}
[ "$target" = k3s ] || [ "$target" = gke ] || { sed -n 2,3p "$0"; exit 2; }
here=$(cd "$(dirname "$0")" && pwd)
kubectl="kubectl ${KUBE_CONTEXT:+--context $KUBE_CONTEXT}"
echo "context: ${KUBE_CONTEXT:-$(kubectl config current-context)}"

$kubectl create namespace monitoring --dry-run=client -o yaml | $kubectl apply -f -
# Grafana admin password: random, stored only in a 600-permission file that git ignores, never printed
if ! $kubectl -n monitoring get secret grafana-admin >/dev/null 2>&1; then
  (umask 077; head -c 24 /dev/urandom | base64 | tr -d '/+=\n' > "$here/.grafana-admin-password")
  $kubectl -n monitoring create secret generic grafana-admin --from-file=password="$here/.grafana-admin-password" >/dev/null
fi
$kubectl apply -k "$here/$target"

# JVM and Hazelcast metrics (k3s only: the agent is mounted from this directory). `kubectl rollout undo` takes it off again.
if [ "$target" = k3s ]; then
  if [ -f "$here/jmx/jmx_prometheus_javaagent.jar" ]; then
    for d in pu/pu api-a/api writer/writer; do
      $kubectl -n sba-bench patch "deploy/${d%/*}" --type=strategic -p "{\"spec\":{\"template\":{\"spec\":{
        \"volumes\":[{\"name\":\"jmx\",\"hostPath\":{\"path\":\"$here/jmx\"}}],
        \"containers\":[{\"name\":\"${d#*/}\",\"volumeMounts\":[{\"name\":\"jmx\",\"mountPath\":\"/jmx\",\"readOnly\":true}],
          \"env\":[{\"name\":\"JAVA_TOOL_OPTIONS\",\"value\":\"-javaagent:/jmx/jmx_prometheus_javaagent.jar=9404:/jmx/config.yaml -Dhazelcast.jmx=true\"}]}]}}}}"
    done
  else
    echo "no JVM metrics: put jmx_prometheus_javaagent.jar (github.com/prometheus/jmx_exporter) into $here/jmx/ and run this again"
  fi
fi

# Redpanda: consumer-group metrics on /public_metrics
$kubectl -n sba-bench exec deploy/redpanda -- rpk cluster config set enable_consumer_group_metrics '["group","partition","consumer_lag"]' || true
for d in prometheus grafana postgres-exporter; do $kubectl -n monitoring rollout status deploy/$d --timeout=600s; done

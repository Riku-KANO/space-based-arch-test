#!/bin/bash
set -e
export PATH=/home/box/google-cloud-sdk/bin:$PATH
cd /workspace/sba-ticket/gke
kubectl apply -f k8s/00-base.yaml
kubectl -n sba-bench create configmap k6-scripts --from-file=load.js=/workspace/sba-ticket/bench/k6/load.js --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f k8s/40-compute.yaml -f k8s/45-router.yaml
kubectl -n sba-bench rollout status deploy/artifact --timeout=600s
tar czf /tmp/sba-ticket-gke.tgz -C /workspace/sba-ticket/app/build/install/sba-ticket .
A=$(kubectl -n sba-bench get pod -l app=artifact -o jsonpath='{.items[0].metadata.name}')
kubectl -n sba-bench cp /tmp/sba-ticket-gke.tgz $A:/usr/share/nginx/html/sba-ticket.tgz
kubectl -n sba-bench exec $A -- ls -la /usr/share/nginx/html/
for db in sba_a sba_b; do kubectl -n sba-bench exec -i deploy/pg -- psql -U bench -d $db -q < /workspace/sba-ticket/sql/schema.sql; done
# monitoring
kubectl apply -f k8s/60-monitoring.yaml
if ! kubectl -n monitoring get secret grafana-admin >/dev/null 2>&1; then
  umask 077; head -c 24 /dev/urandom | base64 | tr -d '/+=' > .grafana-admin-password
  kubectl -n monitoring create secret generic grafana-admin --from-file=password=.grafana-admin-password >/dev/null
fi
kubectl -n monitoring create configmap grafana-dash --from-file=sba-tickets.json=/workspace/sba-ticket/monitoring/dashboard.json --dry-run=client -o yaml | kubectl apply -f -
for d in pg redpanda writer router k6; do kubectl -n sba-bench rollout status deploy/$d --timeout=900s; done
kubectl -n sba-bench exec deploy/redpanda -- rpk cluster config set enable_consumer_group_metrics '["group","partition","consumer_lag"]' || true
for d in prometheus grafana postgres-exporter; do kubectl -n monitoring rollout status deploy/$d --timeout=600s; done
kubectl get pods -A -o wide | grep -v kube-system
echo DEPLOYED

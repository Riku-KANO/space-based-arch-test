#!/usr/bin/env bash
# Hard cap on the cost: deletes the cluster sba-gke at a given time, no matter what.
# usage: nohup deploy/gke/safety_timer.sh <epoch seconds> > timer.log &
set -u
DEADLINE=${1:?usage: safety_timer.sh <epoch seconds>}
Z=${GKE_ZONE:-asia-northeast1-b}
echo "$(date '+%F %T %Z') timer started, $(((DEADLINE - $(date +%s)) / 60)) minutes left"
while [ "$(date +%s)" -lt "$DEADLINE" ]; do sleep 30; done
echo "$(date '+%F %T %Z') deadline reached, deleting cluster sba-gke"
for _ in 1 2 3; do
  gcloud container clusters delete sba-gke --zone "$Z" --quiet && break
  sleep 60
done
gcloud container clusters list
echo "$(date '+%F %T %Z') timer done"

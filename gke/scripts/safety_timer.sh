#!/bin/bash
# Hard cap: delete the GKE cluster at DEADLINE (epoch seconds) no matter what.
export PATH=/home/box/google-cloud-sdk/bin:$PATH
DEADLINE=$1
echo "$(date '+%F %T %Z') timer started, deadline $(date -d @$DEADLINE '+%F %T %Z')"
while [ $(date +%s) -lt $DEADLINE ]; do sleep 30; done
echo "$(date '+%F %T %Z') deadline reached, deleting cluster sba-gke"
for i in 1 2 3; do
  gcloud container clusters delete sba-gke --zone asia-northeast1-b --quiet && break
  sleep 60
done
gcloud container clusters list 2>&1
echo "$(date '+%F %T %Z') timer done"

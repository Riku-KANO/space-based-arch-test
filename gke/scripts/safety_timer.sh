#!/bin/bash
# Hard cap: delete the GKE cluster at DEADLINE (epoch seconds) no matter what.
# The namespace goes first so its PVCs (pd-balanced disks) are deleted too: deleting only the cluster leaves those disks billed.
export PATH=${GCLOUD_BIN:-/home/box/google-cloud-sdk/bin}:$PATH
P=${PROJECT:-space-based-arch-test}; Z=${ZONE:-asia-northeast1-b}; C=${CLUSTER:-sba-gke}
DEADLINE=$1
echo "$(date '+%F %T %Z') timer started, deadline $(date -d @$DEADLINE '+%F %T %Z')"
while [ $(date +%s) -lt $DEADLINE ]; do sleep 30; done
echo "$(date '+%F %T %Z') deadline reached, deleting cluster $C"
timeout 300 kubectl delete namespace sba-bench --wait=true || true
for i in 1 2 3; do
  gcloud container clusters delete $C --project $P --zone $Z --quiet && break
  sleep 60
done
gcloud container clusters list --project $P 2>&1
echo "disks left (pvc-* should be none):"
gcloud compute disks list --project $P --filter="name~^pvc-" 2>&1
echo "$(date '+%F %T %Z') timer done"

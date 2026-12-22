#!/usr/bin/env bash
# The cluster of the GKE report: 1 data node, 16 compute nodes, 4 load nodes and 1 spare, all Spot VMs.
# THIS COSTS MONEY for as long as the cluster exists. Start safety_timer.sh right after it, and see docs/reports/gke/cost-plan.md.
set -euxo pipefail
Z=${GKE_ZONE:-asia-northeast1-b}
pool() { # name machine-type nodes disk-type
  gcloud container node-pools create "$1" --cluster sba-gke --zone "$Z" --machine-type "$2" --num-nodes "$3" --spot \
    --disk-type "$4" --disk-size 30 --max-pods-per-node 16 --node-labels "role=$1" --quiet
}
gcloud container clusters create sba-gke --zone "$Z" \
  --machine-type c2d-standard-8 --num-nodes 1 --spot --disk-type pd-balanced --disk-size 30 \
  --enable-ip-alias --create-subnetwork name=sba-gke-subnet,range=10.10.0.0/20 \
  --enable-private-nodes --no-enable-master-authorized-networks \
  --default-max-pods-per-node 32 --logging=NONE --monitoring=NONE --no-enable-managed-prometheus \
  --release-channel regular --node-labels role=data --quiet
pool pu c2d-highcpu-2 16 pd-standard
pool load c2d-highcpu-4 4 pd-balanced
pool mon c2d-standard-4 1 pd-balanced
gcloud container clusters get-credentials sba-gke --zone "$Z"

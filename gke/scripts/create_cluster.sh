#!/bin/bash
# GKE cluster for the SBA benchmark: 56 vCPU, private nodes. data and pu are Spot; load is on-demand unless LOAD_SPOT=1
# (2 of 4 Spot load nodes were preempted and could not be recreated in asia-northeast1-b on 2026-12-17) (see gke/COST_PLAN.md, gke/RETEST_RUNBOOK.md).
# Monitoring runs on the data node (no mon pool: the 64 vCPU CPUS_ALL_REGIONS quota and the cost plan assume 56 vCPU).
set -x
export PATH=${GCLOUD_BIN:-/home/box/google-cloud-sdk/bin}:$PATH
P=${PROJECT:-space-based-arch-test}; Z=${ZONE:-asia-northeast1-b}; C=${CLUSTER:-sba-gke}
LOAD_SPOT_FLAG=$([ "${LOAD_SPOT:-0}" = 1 ] && echo --spot)
date '+%F %T %Z create start'
gcloud container clusters create $C --project $P --zone $Z \
  --machine-type c2d-standard-8 --num-nodes 1 --spot --disk-type pd-balanced --disk-size 30 \
  --enable-ip-alias --create-subnetwork name=$C-subnet,range=10.10.0.0/20 \
  --enable-private-nodes --no-enable-master-authorized-networks \
  --default-max-pods-per-node 32 --logging=NONE --monitoring=NONE --no-enable-managed-prometheus \
  --release-channel regular --node-labels role=data --quiet || exit 1
date '+%F %T %Z cluster created'
gcloud container node-pools create pu --project $P --cluster $C --zone $Z --machine-type c2d-highcpu-2 --num-nodes 16 --spot \
  --disk-type pd-standard --disk-size 30 --max-pods-per-node 16 --node-labels role=pu --quiet || exit 1
date '+%F %T %Z pu pool'
gcloud container node-pools create load --project $P --cluster $C --zone $Z --machine-type c2d-highcpu-4 --num-nodes 4 $LOAD_SPOT_FLAG \
  --disk-type pd-balanced --disk-size 30 --max-pods-per-node 16 --node-labels role=load --quiet || exit 1
date '+%F %T %Z load pool'
gcloud container clusters get-credentials $C --project $P --zone $Z
date '+%F %T %Z done'

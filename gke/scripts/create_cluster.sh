#!/bin/bash
set -x
export PATH=/home/box/google-cloud-sdk/bin:$PATH
Z=asia-northeast1-b
date '+%F %T %Z create start'
gcloud container clusters create sba-gke --zone $Z \
  --machine-type c2d-standard-8 --num-nodes 1 --spot --disk-type pd-balanced --disk-size 30 \
  --enable-ip-alias --create-subnetwork name=sba-gke-subnet,range=10.10.0.0/20 \
  --enable-private-nodes --no-enable-master-authorized-networks \
  --default-max-pods-per-node 32 --logging=NONE --monitoring=NONE --no-enable-managed-prometheus \
  --release-channel regular --node-labels role=data --quiet || exit 1
date '+%F %T %Z cluster created'
gcloud container node-pools create pu --cluster sba-gke --zone $Z --machine-type c2d-highcpu-2 --num-nodes 16 --spot \
  --disk-type pd-standard --disk-size 30 --max-pods-per-node 16 --node-labels role=pu --quiet
date '+%F %T %Z pu pool'
gcloud container node-pools create load --cluster sba-gke --zone $Z --machine-type c2d-highcpu-4 --num-nodes 4 --spot \
  --disk-type pd-balanced --disk-size 30 --max-pods-per-node 16 --node-labels role=load --quiet
date '+%F %T %Z load pool'
gcloud container node-pools create mon --cluster sba-gke --zone $Z --machine-type c2d-standard-4 --num-nodes 1 --spot \
  --disk-type pd-balanced --disk-size 30 --max-pods-per-node 16 --node-labels role=mon --quiet
date '+%F %T %Z mon pool'
gcloud container clusters get-credentials sba-gke --zone $Z
date '+%F %T %Z done'

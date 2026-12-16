#!/bin/bash
export PATH=/home/box/google-cloud-sdk/bin:$PATH
out=/workspace/sba-ticket/gke/results/pricing
mkdir -p $out
svc=${1:-6F81-5844-456A}
tok=$(gcloud auth print-access-token)
page=""; i=0
while :; do
  curl -s -H "Authorization: Bearer $tok" "https://cloudbilling.googleapis.com/v1/services/$svc/skus?currencyCode=USD&pageSize=5000&pageToken=$page" > $out/skus_${svc}_$i.json
  page=$(python3 -c "import json;print(json.load(open('$out/skus_${svc}_$i.json')).get('nextPageToken',''))")
  i=$((i+1)); [ -z "$page" ] && break; [ $i -gt 20 ] && break
done
ls -la $out; head -c 300 $out/skus_${svc}_0.json

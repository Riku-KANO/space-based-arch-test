#!/usr/bin/env bash
# Download the public price list of a Google Cloud service (default: Compute Engine).   usage: skus.sh <output dir> [service id]
set -euo pipefail
out=${1:?usage: skus.sh <output dir> [service id]}
svc=${2:-6F81-5844-456A}
mkdir -p "$out"
tok=$(gcloud auth print-access-token)
page=""
for i in $(seq 0 20); do
  f=$out/skus_${svc}_$i.json
  curl -sf -H "Authorization: Bearer $tok" "https://cloudbilling.googleapis.com/v1/services/$svc/skus?currencyCode=USD&pageSize=5000&pageToken=$page" > "$f"
  page=$(python3 -c "import json,sys; print(json.load(open(sys.argv[1])).get('nextPageToken',''))" "$f")
  [ -n "$page" ] || break
done
ls -la "$out"

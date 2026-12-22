#!/usr/bin/env bash
# Does mirror.gcr.io have these images? (200 = yes)   usage: mirror_check.sh library/postgres:17.12 grafana/k6:2.4.0 ...
set -u
types=application/vnd.oci.image.index.v1+json,application/vnd.docker.distribution.manifest.list.v2+json,application/vnd.docker.distribution.manifest.v2+json
for img in "$@"; do
  repo=${img%%:*} tag=${img##*:}
  tok=$(curl -s "https://mirror.gcr.io/v2/token?scope=repository:$repo:pull" | python3 -c 'import sys,json; print(json.load(sys.stdin).get("token",""))' 2>/dev/null)
  code=$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $tok" -H "Accept: $types" "https://mirror.gcr.io/v2/$repo/manifests/$tag")
  echo "$img $code"
done

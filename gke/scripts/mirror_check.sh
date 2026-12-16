#!/bin/bash
for img in "$@"; do
 repo=${img%%:*}; tag=${img##*:}
 tok=$(curl -s "https://mirror.gcr.io/v2/token?scope=repository:$repo:pull" | python3 -c 'import sys,json;print(json.load(sys.stdin).get("token",""))' 2>/dev/null)
 code=$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $tok" -H 'Accept: application/vnd.oci.image.index.v1+json,application/vnd.docker.distribution.manifest.list.v2+json,application/vnd.docker.distribution.manifest.v2+json' https://mirror.gcr.io/v2/$repo/manifests/$tag)
 echo "$img $code"
done

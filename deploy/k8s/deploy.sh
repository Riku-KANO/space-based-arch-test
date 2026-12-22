#!/usr/bin/env bash
# Deploy both systems to a cluster.   usage: deploy/k8s/deploy.sh kind | k3s | gke
#
#   kind  creates the cluster "sba" if it does not exist, builds the image and loads it
#   k3s   run it on the k3s host; the pods mount the built app from this repository
#   gke   the cluster of deploy/gke/create_cluster.sh; copies the built app to an artifact server in the cluster
#
# KUBE_CONTEXT selects another kubectl context than the expected one.
set -euo pipefail
target=${1:-}
root=$(cd "$(dirname "$0")/../.." && pwd)
app=$root/app/build/install/sba-ticket

context=${KUBE_CONTEXT:-}
case $target in
  kind) context=${context:-kind-sba} ;;
  k3s | gke)
    context=${context:-$(kubectl config current-context)}
    case $target:$context in
      k3s:default | gke:*_sba-gke) ;;
      *) [ -n "${KUBE_CONTEXT:-}" ] || { echo "The current kubectl context is '$context'. If that is the right cluster, set KUBE_CONTEXT=$context." >&2; exit 1; } ;;
    esac ;;
  *) sed -n '2,8p' "$0"; exit 2 ;;
esac
k() { kubectl --context "$context" "$@"; }
sba() { k -n sba-bench "$@"; }
echo "deploying to context $context"

build_app() { [ -x "$app/bin/sba-ticket" ] || (cd "$root/app" && ./gradlew --no-daemon installDist); }
case $target in
  kind)
    [ "$context" != kind-sba ] || kind get clusters 2>/dev/null | grep -qx sba || kind create cluster --name sba
    docker build -t sba-ticket:dev "$root/app"
    kind load docker-image sba-ticket:dev --name "${context#kind-}" ;;
  *) build_app ;;
esac

k apply -f "$root/deploy/k8s/base/namespace.yaml"
if [ "$target" != k3s ]; then   # the k6 pods need the load script; on k3s k6 runs on the host
  sba create configmap k6-scripts --from-file="$root/bench/k6/load.js" --dry-run=client -o yaml | k apply -f -
fi
kubectl kustomize "$root/deploy/k8s/overlays/$target" | sed "s#/SBA_REPO/#$root/#" | k apply -f -

if [ "$target" = gke ]; then
  sba rollout status deploy/artifact --timeout=600s
  tgz=$(mktemp)
  trap 'rm -f "$tgz"' EXIT
  tar czf "$tgz" -C "$app" .
  pod=$(sba get pod -l app=artifact -o jsonpath='{.items[0].metadata.name}')
  sba cp "$tgz" "$pod:/tmp/app.tgz"
  sba exec "$pod" -- sh -c 'chmod 644 /tmp/app.tgz && mv /tmp/app.tgz /usr/share/nginx/html/sba-ticket.tgz'   # mv: no pod can fetch half a file
fi

for d in $(sba get deploy -o name); do sba rollout status "$d" --timeout=900s; done
sba get pods -o wide

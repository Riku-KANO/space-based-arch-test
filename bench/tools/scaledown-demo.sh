#!/usr/bin/env bash
# Demo (not a measurement): scaling PUs 4 -> 2 at once with backup-count=1 can drop grid partitions (owner and backup both gone).
# usage: scaledown-demo.sh [output dir], on the k3s host
cd "$(dirname "$0")/../.." || exit 1
export HOST=${SBA_HOST:-172.30.0.2}
O=${1:-results/runs/slides}/raw; mkdir -p "$O"; : > "$O/scaledown_demo.txt"
cat > /tmp/sba-gridcount.sh <<'EOS'
IP=$(kubectl -n sba-bench get pod -l app=pu --field-selector=status.phase=Running -o jsonpath='{.items[0].status.podIP}')
curl -s http://$IP:8080/admin/grid | python3 -c 'import sys,json; d=json.load(sys.stdin); print("grid: members=%d shows_in_grid=%d (DB has 100)" % (d["members"], len(d["stock"])))'
for s in 1 2 3 50 77; do printf "POST show %s -> " $s; curl -s -m 5 -o /dev/null -w "%{http_code}\n" -XPOST -H 'content-type: application/json' -d "{\"showId\":$s,\"userId\":1,\"qty\":1}" http://$HOST:30081/reservations; done
EOS
cap() { echo "# $(date +%H:%M:%S) JST" >> $O/scaledown_demo.txt; echo "\$ $1" >> $O/scaledown_demo.txt; eval "$1" >> $O/scaledown_demo.txt 2>&1; echo >> $O/scaledown_demo.txt; }
kubectl -n sba-bench scale deploy/api-a --replicas=0 >/dev/null
kubectl -n sba-bench scale deploy/pu --replicas=4 >/dev/null; kubectl -n sba-bench rollout status deploy/pu --timeout=120s >/dev/null; sleep 8
cap "kubectl -n sba-bench get pods -l app=pu"
cap "bash /tmp/sba-gridcount.sh"
kubectl -n sba-bench scale deploy/pu --replicas=2 >/dev/null; sleep 20
cap "kubectl -n sba-bench get pods -l app=pu"
cap "bash /tmp/sba-gridcount.sh   # right after scaling 4 -> 2 at once"
for p in $(kubectl -n sba-bench get pod -l app=pu -o name); do kubectl -n sba-bench logs $p 2>/dev/null | grep -B2 -A12 NullPointerException | head -n 30; done > $O/npe_stack_diag.txt
IP=$(kubectl -n sba-bench get pod -l app=pu --field-selector=status.phase=Running -o jsonpath='{.items[0].status.podIP}')
curl -s -m 60 -XPOST http://$IP:8080/admin/reload >/dev/null
cap "bash /tmp/sba-gridcount.sh   # after POST /admin/reload (data reader re-run)"

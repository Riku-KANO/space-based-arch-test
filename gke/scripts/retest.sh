#!/bin/bash
# SBA retest on GKE (plan: Claude Doc "SBA再試験の計画(GKE)", steps: gke/RETEST_RUNBOOK.md).
#   retest.sh check | build | create | deploy | run | rerun-spot | summary | cost | delete
# Every phase can be run again: finished runs (result.json present) are skipped.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); ROOT=$(cd "$HERE/../.." && pwd)
export SBA_ROOT=$ROOT GCLOUD_BIN=${GCLOUD_BIN:-/home/box/google-cloud-sdk/bin}
export PATH=$GCLOUD_BIN:$PATH
export PROJECT=${PROJECT:-space-based-arch-test} ZONE=${ZONE:-asia-northeast1-b} CLUSTER=${CLUSTER:-sba-gke}
export RES_DIR=${RES_DIR:-$ROOT/gke/results_retest}
PY=${PY:-python3}; R="$PY $HERE/run_gke.py"; S="$PY $HERE/retest_summary.py"
# $0.582/h all Spot; on-demand load pool adds 4 x ($0.193 - $0.0292) (Tokyo on-demand price estimated, not read from the price list)
USD_PER_H=${USD_PER_H:-1.237}; JPY=161.87; TIMER_H=${TIMER_H:-6.5}
mkdir -p "$RES_DIR" "$ROOT/gke/timer"

# 6 arrival-rate steps from 0.6x to 1.5x of the previous median rps (gke/results/summary.md), rounded to 100 req/s
st() { $PY -c "import sys;b=float(sys.argv[1]);print(','.join(str(max(100,round(b*f/100)*100)) for f in (0.6,0.78,0.96,1.14,1.32,1.5)))" "$1"; }
declare -A BASE_A=([2]=5324 [4]=4606 [8]=3214) BASE_B=([2]=2901 [4]=3744 [8]=8858 [16]=14065)
HOT_A4=1000 HOT_B4=3445 HOT_B16=11674   # A has no r4 hot result; 1,066 (r2) and 853 (r8) bracket it
export STEP_DUR=40s

check() {
  local ok=0
  for c in gcloud kubectl gke-gcloud-auth-plugin $PY java; do command -v $c >/dev/null || { echo "missing: $c"; ok=1; }; done
  echo "account: $(gcloud auth list --filter=status:ACTIVE --format='value(account)' 2>/dev/null)"
  gcloud config get-value project 2>/dev/null | sed 's/^/default project: /'
  echo "CPUS_ALL_REGIONS: $(gcloud compute project-info describe --project $PROJECT --format=json 2>/dev/null | $PY -c 'import json,sys;q=[x for x in json.load(sys.stdin)["quotas"] if x["metric"]=="CPUS_ALL_REGIONS"];print(q and f"limit {q[0][\"limit\"]:.0f}, used {q[0][\"usage\"]:.0f} (56 needed)")')"
  echo "C2D_CPUS asia-northeast1: $(gcloud compute regions describe asia-northeast1 --project $PROJECT --format=json 2>/dev/null | $PY -c 'import json,sys;q=[x for x in json.load(sys.stdin)["quotas"] if x["metric"] in ("C2D_CPUS","PREEMPTIBLE_CPUS")];print(", ".join(f"{x[\"metric\"]} limit {x[\"limit\"]:.0f} used {x[\"usage\"]:.0f}" for x in q))')"
  echo "existing clusters:"; gcloud container clusters list --project $PROJECT 2>&1
  return $ok
}

build() { (cd "$ROOT/app" && ${GRADLE:-gradle} --no-daemon test installDist); }

create() {
  local deadline=$($PY -c "import sys,time;print(int(time.time()+float(sys.argv[1])*3600))" "$TIMER_H")
  nohup "$HERE/safety_timer.sh" $deadline > "$ROOT/gke/timer/safety_timer.log" 2>&1 &
  echo $! > "$ROOT/gke/timer/safety_timer.pid"
  echo "safety timer pid $! deletes the cluster at $(date -d @$deadline '+%F %T %Z')"
  "$HERE/create_cluster.sh" 2>&1 | tee "$RES_DIR/create.log"
}

deploy() { "$HERE/deploy.sh" 2>&1 | tee "$RES_DIR/deploy.log"; }

run() {
  {
  date '+%F %T %Z run start'
  REPS=1 $R smoke
  # 4: A connection pool total 8 / 16 / 32 on 4 pods, then keep the best for every A run
  for p in 8 16 32; do A_POOL_TOTAL=$p NSTEP_A=4 REPS=1 RID_SUFFIX=-pool$p STEPS=$(st ${BASE_A[4]}) $R stepsA; done
  export A_POOL_TOTAL=$($S pick-pool "$RES_DIR"); echo "A_POOL_TOTAL=$A_POOL_TOTAL (best of the pool test)"; echo $A_POOL_TOTAL > "$RES_DIR/a_pool_total.txt"
  # 5: throughput, open model, 3 reps
  for n in 2 4 8; do NSTEP_A=$n REPS=3 STEPS=$(st ${BASE_A[$n]}) $R stepsA; done
  for n in 2 4 8 16; do NSTEP_B=$n REPS=3 STEPS=$(st ${BASE_B[$n]}) $R stepsB; done
  # 5: 90 % of requests on one show, 2 reps
  NSTEP_A=4 HOT_RATIO=0.9 REPS=2 STEPS=$(st $HOT_A4) $R stepsA
  NSTEP_B=4 HOT_RATIO=0.9 REPS=2 STEPS=$(st $HOT_B4) $R stepsB
  NSTEP_B=16 HOT_RATIO=0.9 REPS=2 STEPS=$(st $HOT_B16) $R stepsB
  # 6: sell-out without a fault
  REPS=2 $R sellout
  # 7: faults 30 s into a sell-out run
  CRASH_PROFILE=sellout REPS=3 $R crash
  REPS=2 $R pgkill
  CRASH_PROFILE=sellout CRASH_SYS=B OLD_DETECT=1 REPS=1 $R crash
  PART_MINORITY=1 REPS=2 $R part
  PART_MINORITY=2 REPS=2 $R part
  date '+%F %T %Z run done'
  cost
  } 2>&1 | tee -a "$RES_DIR/run.log"
}

rerun_spot() {   # move runs that saw a node change outside the planned fault aside, then run the missing ones again
  $PY - "$RES_DIR" <<'PYEOF'
import glob, json, os, sys, time
for f in glob.glob(f"{sys.argv[1]}/*/*/result.json"):
    if ".failed" in f: continue
    r = json.load(open(f))
    if r.get("spot_suspect"):
        d = os.path.dirname(f); os.replace(d, f"{d}.failed-spot.{int(time.time())}"); print("rerun", r["rid"], r["spot_suspect"])
PYEOF
  run
}

summary() { $S table "$RES_DIR" | tee "$RES_DIR/summary.md"; }

cost() {
  local t0=$(gcloud container clusters describe $CLUSTER --project $PROJECT --zone $ZONE --format='value(createTime)' 2>/dev/null)
  [ -z "$t0" ] && { echo "cluster $CLUSTER not found"; return; }
  $PY -c "import sys,datetime as d;t=d.datetime.fromisoformat(sys.argv[1].replace('Z','+00:00'));h=(d.datetime.now(d.timezone.utc)-t).total_seconds()/3600;u=h*$USD_PER_H;print(f'cluster age {h:.2f} h -> estimate \${u:.2f} = JPY {u*$JPY:.0f} (x1.5: JPY {u*$JPY*1.5:.0f}); December cap JPY 5,000, check the billing page for the actual spend')" "$t0"
}

delete() {
  cost
  mkdir -p "$RES_DIR/cluster_dump"
  kubectl get pods -A -o wide > "$RES_DIR/cluster_dump/pods.txt" 2>&1
  kubectl get events -A --sort-by=.lastTimestamp > "$RES_DIR/cluster_dump/events.txt" 2>&1
  kubectl get nodes -o wide > "$RES_DIR/cluster_dump/nodes.txt" 2>&1
  timeout 300 kubectl delete namespace sba-bench --wait=true   # deletes the PVCs, so their disks go with them
  gcloud container clusters delete $CLUSTER --project $PROJECT --zone $ZONE --quiet
  echo "clusters left:"; gcloud container clusters list --project $PROJECT
  echo "pvc disks left (should be empty):"; gcloud compute disks list --project $PROJECT --filter="name~^pvc-"
  [ -f "$ROOT/gke/timer/safety_timer.pid" ] && kill $(cat "$ROOT/gke/timer/safety_timer.pid") 2>/dev/null && echo "safety timer stopped"
}

case "${1:-}" in
  check) check;; build) build;; create) create;; deploy) deploy;; run) run;; rerun-spot) rerun_spot;;
  summary) summary;; cost) cost;; delete) delete;;
  *) echo "usage: $0 check|build|create|deploy|run|rerun-spot|summary|cost|delete"; exit 2;;
esac

#!/usr/bin/env bash
# Every run of the GKE report. Finished runs are skipped, so it can be started again. Results: $RES_DIR or results/runs/gke
set -u
root=$(cd "$(dirname "$0")/../.." && pwd)
export RES_DIR=${RES_DIR:-$root/results/runs/gke}
bench() { python3 "$root/bench/run.py" --target gke "$@"; }
REPS=2 bench scaleB hotB
REPS=2 bench scaleA
REPS=1 bench hotA shows1000
CRASH_SYS=B REPS=2 bench crash
CRASH_SYS=A REPS=1 bench crash
REPS=2 bench part
K6_PROM=1 RES_DIR=$RES_DIR/showcase_mon bench showcase
echo ALL_DONE

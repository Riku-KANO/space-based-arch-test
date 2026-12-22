#!/usr/bin/env bash
# Render captured terminal text (raw/*.txt, produced by showcase.sh) to terminal-style PNGs.
set -e
# usage: render-text-shots.sh [output dir of showcase.sh]
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "${1:-$root/results/runs/slides}"
R=raw; T=$root/bench/tools/termshot.py; PY=${PYTHON:-python3}
mkdir -p term
grep -v 'level=warning' $R/k6_summary_raw.txt | sed '/^\s*$/N;/^\s*\n\s*$/D' > $R/k6_dbstop_clean.txt
grep -v 'level=warning' $R/k6_summary_kill_raw.txt | sed '/^\s*$/N;/^\s*\n\s*$/D' > $R/k6_kill_clean.txt
$PY $T $R/k6_dbstop_clean.txt term/k6_summary_dbstop.png "k6 end-of-test summary — B (SBA) with PostgreSQL stopped mid-run, 1,000 RPS" 50
$PY $T $R/k6_kill_clean.txt term/k6_summary_kill.png "k6 end-of-test summary — B (SBA), one PU kill -9 mid-run, 1,000 RPS" 50
$PY $T $R/pods_scaling_clean.txt term/kubectl_pods_scaling.png "kubectl get pods -n sba-bench — PUs scaled 2 → 4 → 2 (Hazelcast members)" 60
$PY $T $R/pods_kill.txt term/kubectl_pods_kill.png "kubectl get pods -n sba-bench — PU JVM kill -9 → restart" 60
$PY $T $R/redpanda_lag.txt term/redpanda_lag.png "Redpanda consumer group 'writer' while PostgreSQL is down" 70
$PY $T $R/writer_stats.txt term/writer_stats.png "data writer /stats (consumed = inserted, duplicates 0)" 12
ls term

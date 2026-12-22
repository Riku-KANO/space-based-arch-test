#!/usr/bin/env bash
# Runs for the Grafana screenshots of the local report (k3s, monitoring on). Not official numbers: monitoring costs CPU.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
export K6_PROM=1 K6_PROMETHEUS_RW_SERVER_URL="http://${SBA_HOST:-172.30.0.2}:30090/api/v1/write" K6_PROMETHEUS_RW_TREND_STATS="p(50),p(99)" \
  K6_PROMETHEUS_RW_PUSH_INTERVAL=1s K6_PROMETHEUS_RW_STALE_MARKERS=true
export RES_DIR="${RES_DIR:-$root/results/runs/k3s/showcase_mon}" S2_RATE=4000 S4_RATE=1000 S5_RATE=1000
RID_FILTER=rep1 python3 "$root/bench/run.py" s2 s4 s5

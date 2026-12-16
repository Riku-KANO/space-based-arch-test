#!/usr/bin/env bash
# Showcase runs with the monitoring stack on (3 scenarios x A/B, rep1). NOT official numbers (monitoring overhead).
set -e
cd /workspace/sba-ticket
export K6_PROM=1 K6_PROMETHEUS_RW_SERVER_URL=http://172.30.0.2:30090/api/v1/write K6_PROMETHEUS_RW_TREND_STATS="p(50),p(99)" \
  K6_PROMETHEUS_RW_PUSH_INTERVAL=1s K6_PROMETHEUS_RW_STALE_MARKERS=true
export RES_DIR=/workspace/sba-ticket/results/showcase_mon S2_RATE=4000 S4_RATE=1000 S5_RATE=1000
RID_FILTER='rep1' /workspace/tools/pyenv/bin/python bench/run.py s2 s4 s5

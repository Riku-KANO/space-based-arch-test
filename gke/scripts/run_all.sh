#!/bin/bash
cd /workspace/sba-ticket/gke/jobs
PY=/workspace/tools/pyenv/bin/python
R=../scripts/run_gke.py
REPS=2 $PY $R scaleB hotB
REPS=2 $PY $R scaleA
REPS=1 $PY $R hotA shows1000
CRASH_SYS=B REPS=2 $PY $R crash
CRASH_SYS=A REPS=1 RID_FILTER=rep1 $PY $R crash
REPS=2 $PY $R part
export K6_PROM=1 RES_DIR=/workspace/sba-ticket/gke/results/showcase_mon
$PY $R showcase
echo ALL_DONE

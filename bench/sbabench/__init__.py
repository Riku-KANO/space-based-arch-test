"""Benchmark orchestrator for system A (PostgreSQL row locks) and B (space-based: Hazelcast PUs + data pump).

config     paths, names and environment variables
cluster    how to reach a cluster: directly from its host (k3s), or through `kubectl exec` (GKE, kind)
lifecycle  scale, reset and settle the systems between runs
k6         start k6 and collect its results, on the host or inside the k6 pods
metrics    k6 summaries -> numbers
checks     client view vs database vs grid
sampling   CPU and memory during a run
faults     what goes wrong during a run
plans      which runs belong to a group
runner     one run from start to result.json
"""

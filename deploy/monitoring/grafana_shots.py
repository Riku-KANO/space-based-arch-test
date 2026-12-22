#!/usr/bin/env python3
"""Screenshots of the Grafana dashboard for finished runs (port-forward + headless Chrome, see shot.mjs).

usage: grafana_shots.py local|gke <results dir> <output dir>      needs: kubectl, node, google-chrome"""
import glob
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
PORT = int(os.environ.get("PF_PORT", "13000"))


def load(pattern):
    runs = []
    for path in glob.glob(pattern):
        with open(path) as f:
            runs.append(json.load(f))
    return sorted(runs, key=lambda r: r["t0"])


def span(runs, pad):
    end = max(r["t0"] + r["load_seconds"] + max(10, r.get("drain_after_load_s", 0)) for r in runs)
    return runs[0]["t0"] - pad, end + pad


def local_shots(results):
    runs = {(r["group"], r["system"]): r for r in load(f"{results}/showcase_mon/*/*/result.json")}
    for group, name in (("s2", "spike"), ("s4", "kill"), ("s5", "dbstop")):
        pair = [runs[group, s] for s in "AB" if (group, s) in runs]
        for r in pair:
            yield f"grafana_{name}_{r['system']}", span([r], 5)
        if len(pair) == 2:
            yield f"grafana_{name}_A_then_B", span(pair, 5)


def gke_shots(results):
    show = load(f"{results}/showcase_mon/showcase/*/result.json")
    for system, name in (("B", "scaling_B_2_4_8_16"), ("A", "scaling_A_2_8")):
        runs = [r for r in show if r["system"] == system]
        if runs:
            yield f"gke_grafana_{name}", span(runs, 10)
    for r in show:
        yield f"gke_grafana_{r['rid']}", span([r], 5)
    for r in load(f"{results}/crash/*/result.json") + load(f"{results}/part/*/result.json"):
        yield f"gke_grafana_{r['rid']}", span([r], 10)


def main():
    if len(sys.argv) != 4 or sys.argv[1] not in ("local", "gke"):
        sys.exit(__doc__)
    study, results, out = sys.argv[1:]
    os.makedirs(out, exist_ok=True)
    context = ["--context", os.environ["KUBE_CONTEXT"]] if "KUBE_CONTEXT" in os.environ else []
    forward = subprocess.Popen(["kubectl", *context, "-n", "monitoring", "port-forward", "svc/grafana", f"{PORT}:3000"], stdout=subprocess.DEVNULL)
    try:
        time.sleep(5)
        for name, (start, end) in (local_shots if study == "local" else gke_shots)(results):
            url = f"http://127.0.0.1:{PORT}/d/sba-tickets/sba?orgId=1&from={int(start * 1000)}&to={int(end * 1000)}&kiosk&theme=light"
            subprocess.run(["node", f"{HERE}/shot.mjs", url, f"{out}/{name}.png", "15000"], check=True, timeout=120)
    finally:
        forward.kill()


if __name__ == "__main__":
    main()

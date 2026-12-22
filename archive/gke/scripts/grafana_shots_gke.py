#!/usr/bin/env python3
"""Screenshot the Grafana dashboard 「SBA チケット販売」 on GKE (port-forward + headless Chrome, same shot.mjs as the local study)."""
import glob, json, os, subprocess, time
G = "/workspace/sba-ticket/gke"; OUT = os.environ.get("GRAFANA_OUT", f"{G}/grafana"); os.makedirs(OUT, exist_ok=True)
RES = os.environ.get("RES_DIR", f"{G}/results"); PREFIX = os.environ.get("SHOT_PREFIX", "gke_grafana_")
ENV = dict(os.environ, PATH="/home/box/google-cloud-sdk/bin:" + os.environ["PATH"])
PORT = int(os.environ.get("PF_PORT", "13000"))
pf = subprocess.Popen(["kubectl", "-n", "monitoring", "port-forward", "svc/grafana", f"{PORT}:3000"], env=ENV, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
time.sleep(5)
BASE = f"http://127.0.0.1:{PORT}/d/sba-tickets/sba"
def shot(name, a, b):
    url = f"{BASE}?orgId=1&from={int(a*1000)}&to={int(b*1000)}&kiosk&theme=light"
    subprocess.run(["node", "/workspace/sba-ticket/monitoring/shot.mjs", url, f"{OUT}/{name}.png", "15000"], capture_output=True, timeout=120)
    print(name, os.path.exists(f"{OUT}/{name}.png"))
def runs(pattern):
    return sorted((json.load(open(f)) for f in glob.glob(pattern)), key=lambda r: r["t0"])
def span(rs, pad=10):
    return rs[0]["t0"] - pad, max(r["t0"] + r["load_seconds"] + max(10, r.get("drain_after_load_s", 0)) for r in rs) + pad
try:
    sc = runs(f"{RES}/showcase_mon/showcase/*/result.json")
    B = [r for r in sc if r["system"] == "B"]; A = [r for r in sc if r["system"] == "A"]
    if B: shot("gke_grafana_scaling_B_2_4_8_16", *span(B))
    if A: shot("gke_grafana_scaling_A_2_8", *span(A))
    for r in sc:
        shot(f"gke_grafana_{r['rid']}", *span([r], 5))
    for r in runs(f"{RES}/crash/*/result.json") + runs(f"{RES}/part/*/result.json"):
        shot(f"{PREFIX}{r['rid']}", *span([r], 10))
finally:
    pf.kill()

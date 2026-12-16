#!/usr/bin/env python3
"""Screenshot the Grafana dashboard (1920x1080, kiosk, anonymous viewer) for each showcase run / scenario."""
import glob, json, os, subprocess, time
ROOT = "/workspace/sba-ticket"; OUT = f"{ROOT}/results/charts/slides/grafana"; os.makedirs(OUT, exist_ok=True)
G = "http://172.30.0.2:30300/d/sba-tickets/sba"
def shot(name, t_from, t_to):
    url = f"{G}?orgId=1&from={int(t_from*1000)}&to={int(t_to*1000)}&kiosk&theme=light"
    subprocess.run(["node", f"{ROOT}/monitoring/shot.mjs", url, f"{OUT}/{name}.png", "14000"], capture_output=True, timeout=120)
    print(name, os.path.exists(f"{OUT}/{name}.png"))
runs = {}
for f in glob.glob(f"{ROOT}/results/showcase_mon/*/*/result.json"):
    r = json.load(open(f)); runs[(r["group"], r["system"])] = r
for g, nm in (("s2", "spike"), ("s4", "kill"), ("s5", "dbstop")):
    a, b = runs.get((g, "A")), runs.get((g, "B"))
    for r in (a, b):
        if r: shot(f"grafana_{nm}_{r['system']}", r["t0"] - 5, r["t0"] + r["load_seconds"] + max(10, r.get("drain_after_load_s", 0)) + 5)
    if a and b: shot(f"grafana_{nm}_A_then_B", a["t0"] - 5, b["t0"] + b["load_seconds"] + max(10, b.get("drain_after_load_s", 0)) + 5)

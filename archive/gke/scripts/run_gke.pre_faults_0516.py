#!/usr/bin/env python3
"""GKE follow-up benchmark orchestrator (adapted from bench/run.py for a remote cluster).
Usage: run_gke.py <group> [...]   Results: $RES_DIR/<group>/<rid>/result.json (finished runs are skipped).
All in-cluster access goes through kubectl exec (no NodePorts / external IPs)."""
import csv, gzip, json, math, os, statistics, subprocess, sys, threading, time, urllib.parse

ROOT = "/workspace/sba-ticket"; G = f"{ROOT}/gke"
RES = os.environ.get("RES_DIR", f"{G}/results")
NS = "sba-bench"
ENV = dict(os.environ, PATH="/home/box/google-cloud-sdk/bin:" + os.environ.get("PATH", ""))
DEPLOY = {"A": "api-a", "B": "pu"}
DB = {"A": "sba_a", "B": "sba_b"}
URL = {"A": "http://router.sba-bench.svc.cluster.local:8081", "B": "http://router.sba-bench.svc.cluster.local:8080"}
WRITER = "http://writer.sba-bench.svc.cluster.local:8081"
PROM_RW = "http://prometheus.monitoring.svc.cluster.local:9090/api/v1/write"

def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)

TRANSIENT = ("No agent available", "unable to upgrade connection", "error dialing backend", "connection reset", "i/o timeout", "TLS handshake timeout")
def sh(cmd, check=True, timeout=600, binary=False):
    for attempt in range(6):
        p = subprocess.run(cmd, shell=isinstance(cmd, str), env=ENV, capture_output=True, text=not binary, timeout=timeout)
        err = p.stderr if not binary else p.stderr.decode(errors="ignore")
        if p.returncode != 0 and any(t in err for t in TRANSIENT):
            time.sleep(2 + 2 * attempt); continue
        break
    if check and p.returncode != 0:
        raise RuntimeError(f"cmd failed: {cmd}\n{(p.stderr if not binary else p.stderr.decode())[-1500:]}")
    return p.stdout

def kubectl(*args, check=True, timeout=600, ns=NS):
    return sh(["kubectl", "-n", ns, *args], check=check, timeout=timeout)

def pods(app, ns=NS):
    out = json.loads(kubectl("get", "pods", "-l", f"app={app}", "-o", "json", ns=ns))
    return [(p["metadata"]["name"], p["status"].get("podIP"), p["metadata"]["uid"],
             all(c.get("ready") for c in p["status"].get("containerStatuses", [])) and p["metadata"].get("deletionTimestamp") is None
             and bool(p["status"].get("containerStatuses")), p["spec"].get("nodeName"))
            for p in out["items"]]

_art = [None]
def art():
    if not _art[0]:
        _art[0] = [p for p in pods("artifact") if p[3]][0][0]
    return _art[0]

def _parse(s):
    s = s.strip()
    if s[:1] in "{[":
        try: return json.loads(s)
        except Exception: pass
    return s

def http(method, url, timeout=10):
    cmd = ["exec", art(), "--", "wget", "-q", "-O-", "-T", str(timeout)] + (["--post-data="] if method == "POST" else []) + [url]
    return _parse(kubectl(*cmd, timeout=timeout + 30))

def http_multi(urls, timeout=5):
    script = "; ".join(f"wget -q -O- -T {timeout} '{u}' || echo ERR; echo; echo '@@@'" for u in urls)
    out = kubectl("exec", art(), "--", "sh", "-c", script, timeout=60 + timeout * len(urls))
    parts = [x.strip() for x in out.split("@@@")][:len(urls)]
    return [_parse(x) if x and x != "ERR" else None for x in parts]

def psql(db, sql, check=True):
    return kubectl("exec", "deploy/pg", "--", "psql", "-U", "bench", "-At", "-q", "-d", db, "-c", sql, check=check, timeout=300).strip()

# ---------------------------------------------------------------- topology
def scale(system, replicas):
    other = "B" if system == "A" else "A"
    kubectl("scale", f"deploy/{DEPLOY[other]}", "--replicas=0")
    kubectl("scale", f"deploy/{DEPLOY[system]}", f"--replicas={replicas}")
    t0 = time.time()
    while True:
        ps = pods(DEPLOY[system]); live = [p for p in ps if p[3]]
        ok = len(live) == replicas and len(ps) == replicas and len(pods(DEPLOY[other])) == 0
        if ok and system == "B":
            st = http_multi([f"http://{p[1]}:8080/admin/stats" for p in live])
            ok = all(isinstance(s, dict) and s.get("members") == replicas for s in st)
        if ok: break
        if time.time() - t0 > 900: raise RuntimeError(f"scale {system} {replicas} timed out")
        time.sleep(3)
    time.sleep(4)   # router health checks mark servers UP

def ensure_pg_up():
    for _ in range(120):
        try:
            psql("sba_a", "select 1"); return
        except Exception:
            time.sleep(2)

PROFILES = {
    "uniform": "INSERT INTO shows SELECT g, 10000000, 10000000 FROM generate_series(1,100) g",
    "uniform1000": "INSERT INTO shows SELECT g, 10000000, 10000000 FROM generate_series(1,1000) g",
    "spike": "INSERT INTO shows SELECT g, 3000, 3000 FROM generate_series(1,10) g",
    "part": "INSERT INTO shows SELECT g, 1500, 1500 FROM generate_series(1,10) g",
}

def writer_stats():
    return http("GET", f"{WRITER}/stats")

def wait_writer_idle(timeout=900):
    last, stable, t0 = None, 0, time.time()
    while time.time() - t0 < timeout:
        w = writer_stats(); s = w["inserted"] + w["duplicates"]
        stable = stable + 1 if s == last else 0
        last = s
        if stable >= 3: return True
        time.sleep(1)
    return False

def reset(system, profile):
    db = DB[system]
    if system == "B": wait_writer_idle()
    psql(db, "TRUNCATE reservations; TRUNCATE shows; " + PROFILES[profile])
    psql(db, "VACUUM ANALYZE shows")
    if system == "B":
        live = [p for p in pods("pu") if p[3]]
        http("POST", f"http://{live[0][1]}:8080/admin/reload", timeout=60)
        for p in live:
            http("POST", f"http://{p[1]}:8080/admin/resetstats")

# ---------------------------------------------------------------- prometheus (cadvisor CPU)
def prom_query_range(q, a, b, step=5):
    pp = [p for p in pods("prometheus", ns="monitoring") if p[3]]
    if not pp: return None
    url = "http://localhost:9090/api/v1/query_range?" + urllib.parse.urlencode({"query": q, "start": f"{a:.0f}", "end": f"{b:.0f}", "step": str(step)})
    out = kubectl("exec", pp[0][0], "--", "wget", "-q", "-O-", url, ns="monitoring", check=False, timeout=60)
    try: return json.loads(out)["data"]["result"]
    except Exception: return None

def prom_query(q, t):
    pp = [p for p in pods("prometheus", ns="monitoring") if p[3]]
    if not pp: return None
    url = "http://localhost:9090/api/v1/query?" + urllib.parse.urlencode({"query": q, "time": f"{t:.0f}"})
    out = kubectl("exec", pp[0][0], "--", "wget", "-q", "-O-", url, ns="monitoring", check=False, timeout=60)
    try: return json.loads(out)["data"]["result"]
    except Exception: return None

def cpu_stats(a, b, metric="container_cpu_usage_seconds_total"):
    """Average cores per pod over [a, b] from raw cadvisor counter samples (cadvisor samples are sparse, ~10-15s)."""
    t = b + 25; w = int(t - a + 20)
    res = prom_query(f'{metric}{{namespace="sba-bench",container!=""}}[{w}s]', t)
    out = {}
    for s in res or []:
        v = [(float(ts), float(x)) for ts, x in s.get("values", []) if a - 12 <= float(ts) <= b + 12]
        if len(v) < 2 or v[-1][0] - v[0][0] < 8: continue
        rate = (v[-1][1] - v[0][1]) / (v[-1][0] - v[0][0])
        pod = s["metric"].get("pod", "?")
        out.setdefault(pod, {"avg": 0.0, "max": 0.0})
        out[pod]["avg"] = round(out[pod]["avg"] + rate, 3); out[pod]["max"] = out[pod]["avg"]
    return out

def summarize_cpu(cpu):
    groups = {}
    for pod, v in cpu.items():
        g = pod.rsplit("-", 2)[0]
        groups.setdefault(g, []).append(v["avg"])
    return {g: {"pods": len(v), "avg_per_pod": round(statistics.mean(v), 3), "max_pod": round(max(v), 3), "sum": round(sum(v), 3)} for g, v in groups.items()}

# ---------------------------------------------------------------- k6 (distributed over the k6 pods)
def k6_pods():
    return sorted(p[0] for p in pods("k6") if p[3])

def k6_cmd(pod, env, timeline=False, prom=None):
    pre = ["env"]
    if prom:
        pre += [f"K6_PROMETHEUS_RW_SERVER_URL={PROM_RW}", "K6_PROMETHEUS_RW_TREND_STATS=p(50),p(99)", "K6_PROMETHEUS_RW_PUSH_INTERVAL=1s", "K6_PROMETHEUS_RW_STALE_MARKERS=true"]
    cmd = ["kubectl", "-n", NS, "exec", pod, "--"] + pre + ["k6", "run", "-q"] + sum((["-e", f"{k}={v}"] for k, v in env.items()), [])
    if timeline: cmd += ["--out", "csv=/tmp/raw.csv.gz"]
    if prom: cmd += ["--out", "experimental-prometheus-rw", "--tag", f"system={prom[0]}", "--tag", f"run={prom[1]}"]
    return cmd + ["/scripts/load.js"]

def split_env(k6env, n):
    e = dict(k6env)
    if "VUS" in e: e["VUS"] = str(math.ceil(int(e["VUS"]) / n))
    if "RATE" in e: e["RATE"] = str(math.ceil(int(e["RATE"]) / n))
    return e

def k6_start(system, k6env, d, n_inst=None, timeline=False, prom=None, tag="main"):
    kp = k6_pods()[: (n_inst or 99)]
    e = split_env(k6env, len(kp))
    procs = []
    for pod in kp: kubectl("exec", pod, "--", "rm", "-f", "/tmp/sum.json", "/tmp/raw.csv.gz", check=False)
    for i, pod in enumerate(kp):
        env = {"BASE_URL": URL[system], "SUMMARY": "/tmp/sum.json", **e}
        f = open(f"{d}/k6_{tag}_{i}.log", "w") if d else subprocess.DEVNULL
        procs.append((pod, subprocess.Popen(k6_cmd(pod, env, timeline, prom), env=ENV, stdout=f, stderr=subprocess.STDOUT)))
    return procs

def k6_collect(procs, d, timeline=False):
    sums = []
    for i, (pod, p) in enumerate(procs):
        rc = p.wait()
        if rc != 0 and d:
            txt = open(f"{d}/k6_main_{i}.log").read()
            if any(t in txt for t in TRANSIENT): raise RuntimeError("k6 exec failed (transient): " + txt[-300:])
        s = kubectl("exec", pod, "--", "cat", "/tmp/sum.json", check=False)
        open(f"{d}/k6_summary_{i}.json", "w").write(s)
        try: sums.append(json.loads(s))
        except Exception: log("  bad summary from", pod)
        if timeline:
            b = sh(["kubectl", "-n", NS, "exec", pod, "--", "cat", "/tmp/raw.csv.gz"], check=False, binary=True)
            open(f"{d}/k6_raw_{i}.csv.gz", "wb").write(b)
    return sums

def agg_k6(sums):
    def m(k, name, key, default=0): return k.get(name, {}).get("values", {}).get(key, default)
    ks = [s["metrics"] for s in sums]
    out = {"instances": len(ks),
           "reqs": sum(m(k, "http_reqs", "count") for k in ks), "rps": sum(m(k, "http_reqs", "rate") for k in ks),
           "p50": statistics.mean(k["http_req_duration"]["values"]["med"] for k in ks),
           "p95": max(k["http_req_duration"]["values"]["p(95)"] for k in ks),
           "p99": max(k["http_req_duration"]["values"]["p(99)"] for k in ks),
           "avg": statistics.mean(k["http_req_duration"]["values"]["avg"] for k in ks),
           "max": max(k["http_req_duration"]["values"]["max"] for k in ks),
           "ok": sum(m(k, "res_ok", "count") for k in ks), "sold_out": sum(m(k, "res_sold_out", "count") for k in ks),
           "failed": sum(m(k, "res_failed", "count") for k in ks), "client_ok_qty": sum(m(k, "reserved_qty", "count") for k in ks),
           "ok_rps": sum(m(k, "res_ok", "rate") for k in ks),
           "per_instance_rps": [round(m(k, "http_reqs", "rate"), 1) for k in ks]}
    out["err_rate"] = out["failed"] / out["reqs"] if out["reqs"] else 0
    return out

# ---------------------------------------------------------------- faults
def prep_crash_pod(system):
    live = [p for p in pods(DEPLOY[system]) if p[3]]
    victim = sorted(live)[-1]
    node = victim[4]
    name = "crash-" + node[-6:]
    kubectl("delete", "pod", name, "--ignore-not-found", "--wait=true", check=False)
    manifest = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": NS, "labels": {"app": "crash"}},
                "spec": {"nodeName": node, "hostPID": True, "restartPolicy": "Never", "tolerations": [{"operator": "Exists"}],
                         "containers": [{"name": "c", "image": "mirror.gcr.io/library/busybox:1.37", "command": ["sleep", "3600"],
                                         "securityContext": {"privileged": True}}]}}
    p = subprocess.run(["kubectl", "apply", "-f", "-"], input=json.dumps(manifest), env=ENV, capture_output=True, text=True)
    kubectl("wait", "--for=condition=Ready", f"pod/{name}", "--timeout=120s")
    return {"victim": victim[0], "node": node, "crash_pod": name}

def node_crash(info):
    def f(events, t0):
        subprocess.Popen(["kubectl", "-n", NS, "exec", info["crash_pod"], "--", "sh", "-c", "echo b > /proc/sysrq-trigger"],
                         env=ENV, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        events.append({"t": time.time() - t0, "event": f"node hard reboot (sysrq b) {info['node']} hosting {info['victim']}"})
    return f

def partition(hold):
    def f(events, t0):
        live = sorted(p for p in pods("pu") if p[3])
        half = len(live) // 2
        g1, g2 = live[:half], live[half:]
        for mine, other in ((g1, g2), (g2, g1)):
            rules = "; ".join(f"iptables -I INPUT -s {o[1]} -j DROP; iptables -I OUTPUT -d {o[1]} -j DROP" for o in other)
            script = f"nohup sh -c '{rules}; sleep {hold}; iptables -F INPUT; iptables -F OUTPUT' >/tmp/part.log 2>&1 &"
            for p in mine:
                subprocess.Popen(["kubectl", "-n", NS, "exec", p[0], "-c", "net", "--", "sh", "-c", script], env=ENV,
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        events.append({"t": time.time() - t0, "event": f"partition {[p[0] for p in g1]} | {[p[0] for p in g2]} for {hold}s"})
        events.append({"t": time.time() - t0 + hold, "event": "partition healed (scheduled iptables -F)"})
    return f

def members_probe(events, t0, until):
    """Record Hazelcast member counts seen by each PU every 2s (split / merge evidence)."""
    def run():
        while time.time() - t0 < until:
            try:
                live = sorted(p for p in pods("pu") if p[3])
                st = http_multi([f"http://{p[1]}:8080/admin/stats" for p in live], timeout=2)
                events.append({"t": round(time.time() - t0, 1), "event": "members", "members": {p[0][-5:]: (s or {}).get("members") for p, s in zip(live, st)}})
            except Exception as e:
                pass
            time.sleep(2)
    th = threading.Thread(target=run, daemon=True); th.start(); return th

# ---------------------------------------------------------------- timeline
def timeline(files, out_csv, t0):
    buckets = {}
    for fn in files:
        try:
            with gzip.open(fn, "rt") as f:
                r = csv.reader(f); hdr = next(r)
                im, it, iv, ist = hdr.index("metric_name"), hdr.index("timestamp"), hdr.index("metric_value"), hdr.index("status")
                for row in r:
                    if row[im] != "http_req_duration": continue
                    b = buckets.setdefault(int(float(row[it])), {"ok": 0, "sold": 0, "err": 0, "lat": []})
                    s = row[ist]
                    if s == "201": b["ok"] += 1
                    elif s == "409": b["sold"] += 1
                    else: b["err"] += 1
                    b["lat"].append(float(row[iv]))
        except Exception as e:
            log("  timeline read failed", fn, e)
    with open(out_csv, "w", newline="") as f:
        w = csv.writer(f); w.writerow(["sec", "ok", "sold_out", "errors", "p50_ms", "p99_ms"])
        for sec in sorted(buckets):
            b = buckets[sec]; lat = sorted(b["lat"])
            w.writerow([sec - int(t0), b["ok"], b["sold"], b["err"], round(lat[len(lat) // 2], 2), round(lat[min(len(lat) - 1, int(len(lat) * 0.99))], 2)])

# ---------------------------------------------------------------- one run
WFILE = f"{RES}/warmed.json"
def warmed():
    try: return set(json.load(open(WFILE)))
    except Exception: return set()

def run_one(group, rid, system, replicas, profile, k6env, fault=None, prep=None, timeline_csv=False, warm=True, n_inst=None, probe=False):
    d = f"{RES}/{group}/{rid}"
    if os.path.exists(f"{d}/result.json"):
        log("skip", group, rid); return
    os.makedirs(d, exist_ok=True)
    log("run", group, rid)
    ensure_pg_up()
    scale(system, replicas)
    live_names = {p[0] for p in pods(DEPLOY[system]) if p[3]}
    W = warmed()
    if warm and not live_names <= W:
        log("  warm-up", len(live_names - W), "new pods")
        reset(system, "uniform")
        procs = k6_start(system, {"MODE": "vus", "VUS": str(max(192, 64 * replicas)), "DURATION": "40s"}, None, tag="warm")
        for _, p in procs: p.wait()
        W |= live_names; json.dump(sorted(W), open(WFILE, "w"))
    reset(system, profile)
    w0 = writer_stats()
    info = prep(system) if prep else None
    prom = (system, rid) if os.environ.get("K6_PROM") else None
    events = []
    t0 = time.time()
    procs = k6_start(system, k6env, d, n_inst=n_inst, timeline=timeline_csv, prom=prom)
    threads = []
    if probe: threads.append(members_probe(events, t0, until=float(k6env.get("DURATION", "60s").rstrip("s")) + 5))
    for at, fn in (fault or []):
        fn2 = fn(info) if info is not None and fn.__name__ == "node_crash" else fn
        def go(at=at, fn2=fn2):
            time.sleep(max(0, at - (time.time() - t0))); fn2(events, t0)
        th = threading.Thread(target=go, daemon=True); th.start(); threads.append(th)
    sums = k6_collect(procs, d, timeline=timeline_csv)
    t_end = time.time()
    for th in threads: th.join(timeout=120)
    ensure_pg_up()
    drain_s, drained = 0.0, True
    if system == "B":
        drained = wait_writer_idle(timeout=900); drain_s = time.time() - t_end
    res = consistency(system, d, w0, agg_k6(sums))
    time.sleep(max(0, t_end + 35 - time.time()))   # cadvisor samples arrive with a delay
    cpu = cpu_stats(t0 + 8, t_end - 2)
    thr = cpu_stats(t0 + 8, t_end - 2, "container_cpu_cfs_throttled_seconds_total")
    json.dump({"cpu": cpu, "throttled_s_per_s": thr}, open(f"{d}/cpu.json", "w"), indent=1)
    res.update({"group": group, "rid": rid, "system": system, "replicas": replicas, "profile": profile, "k6env": k6env,
                "t0": t0, "load_seconds": t_end - t0, "drain_after_load_s": round(drain_s, 1), "drained": drained, "events": events,
                "cpu": summarize_cpu(cpu), "throttle": summarize_cpu(thr), "fault_info": info, "monitoring_rw": bool(prom)})
    rows = psql(DB[system], f"SELECT floor(extract(epoch from created_at) - {t0:.3f})::int, COUNT(*), COALESCE(SUM(qty),0) FROM reservations GROUP BY 1 ORDER BY 1")
    with open(f"{d}/dbrows.csv", "w") as fh:
        fh.write("sec,rows,qty\n")
        for line in rows.splitlines(): fh.write(line.replace("|", ",") + "\n")
    if system == "B": res["lag"] = lag_stats(d, t0)
    if timeline_csv:
        fs = [f"{d}/k6_raw_{i}.csv.gz" for i in range(len(sums) or 1)]
        timeline(fs, f"{d}/timeline.csv", t0)
        for f in fs:
            if os.path.exists(f): os.remove(f)
    json.dump(res, open(f"{d}/result.json", "w"), indent=1)
    s = res["k6"]
    log(f"  done {rid}: rps={s['rps']:.0f} p50={s['p50']:.1f} p99={s['p99']:.1f} err={s['err_rate']:.4f} oversell={res['oversell_shows']}/{res['oversell_qty']} lost={res.get('lost_qty')} drain={drain_s:.0f}s cpu={json.dumps(res['cpu'])[:300]}")

def consistency(system, d, w0, k6s):
    db = DB[system]
    rows = psql(db, "SELECT s.id, s.capacity, s.remaining, COALESCE(SUM(r.qty),0), COUNT(r.id) FROM shows s LEFT JOIN reservations r ON r.show_id=s.id GROUP BY s.id ORDER BY s.id")
    shows = {}
    for line in rows.splitlines():
        i, cap, rem, sold, n = map(int, line.split("|"))
        shows[i] = {"cap": cap, "rem_db": rem, "sold_db": sold, "n": n}
    db_sold = sum(v["sold_db"] for v in shows.values())
    out = {"k6": k6s, "db_sold_qty": db_sold, "db_rows": sum(v["n"] for v in shows.values())}
    out["oversell_shows"] = sum(1 for v in shows.values() if v["sold_db"] > v["cap"])
    out["oversell_qty"] = sum(max(0, v["sold_db"] - v["cap"]) for v in shows.values())
    out["capacity_total"] = sum(v["cap"] for v in shows.values())
    out["dup_ids"] = int(psql(db, "SELECT COUNT(*) - COUNT(DISTINCT id) FROM reservations"))
    if system == "A":
        out["db_remaining_mismatch"] = sum(1 for v in shows.values() if v["cap"] - v["rem_db"] != v["sold_db"])
        out["negative_remaining"] = sum(1 for v in shows.values() if v["rem_db"] < 0)
    else:
        live = [p for p in pods("pu") if p[3]]
        try:
            g = http("GET", f"http://{live[0][1]}:8080/admin/grid", timeout=30)
            grid = {int(a): b for a, b in g["stock"].items()}
            out["grid_members"] = g.get("members")
            out["grid_sold_qty"] = sum(shows[i]["cap"] - grid.get(i, shows[i]["cap"]) for i in shows)
            out["grid_missing_keys"] = sum(1 for i in shows if i not in grid)
            out["grid_negative"] = sum(1 for v in grid.values() if v < 0)
            out["grid_vs_db_qty"] = out["grid_sold_qty"] - db_sold
        except Exception as e:
            out["grid_error"] = repr(e)[:200]
        w1 = writer_stats()
        out["duplicates"] = w1["duplicates"] - w0["duplicates"]
        out["writer_db_errors"] = w1["dbErrors"] - w0["dbErrors"]
        st = [s for s in http_multi([f"http://{p[1]}:8080/admin/stats" for p in live]) if isinstance(s, dict)]
        out["pump"] = {"sent": sum(s["pumpSent"] for s in st), "acked": sum(s["pumpAcked"] for s in st), "failed": sum(s["pumpFailed"] for s in st)}
    out["lost_qty"] = k6s["client_ok_qty"] - db_sold
    out["ghost_qty"] = max(0, -out["lost_qty"]); out["lost_qty_pos"] = max(0, out["lost_qty"])
    return out

def lag_stats(d, t0):
    rows = psql("sba_b", f"""SELECT floor(extract(epoch from created_at) - {t0:.3f})::int AS s, COUNT(*),
        round(max(extract(epoch from persisted_at - created_at))*1000)::bigint, round(avg(extract(epoch from persisted_at - created_at))*1000)::bigint
        FROM reservations GROUP BY 1 ORDER BY 1""")
    with open(f"{d}/lag.csv", "w") as f:
        f.write("sec,rows,max_lag_ms,avg_lag_ms\n")
        for line in rows.splitlines(): f.write(line.replace("|", ",") + "\n")
    agg = psql("sba_b", """SELECT round(max(extract(epoch from persisted_at - created_at))*1000),
        round(percentile_cont(0.5) within group (order by extract(epoch from persisted_at - created_at))::numeric*1000),
        round(percentile_cont(0.99) within group (order by extract(epoch from persisted_at - created_at))::numeric*1000) FROM reservations""")
    mx, p50, p99 = (float(x) if x else 0 for x in agg.split("|"))
    rows = psql("sba_b", f"SELECT floor(extract(epoch from persisted_at) - {t0:.3f})::int, COUNT(*) FROM reservations GROUP BY 1 ORDER BY 1")
    with open(f"{d}/persist.csv", "w") as f:
        f.write("sec,persisted\n")
        for line in rows.splitlines(): f.write(line.replace("|", ",") + "\n")
    return {"max_ms": mx, "p50_ms": p50, "p99_ms": p99}

# ---------------------------------------------------------------- plans
REPS = int(os.environ.get("REPS", "2"))
DUR = os.environ.get("DUR", "40s")
def ilist(name, default): return [int(x) for x in os.environ.get(name, default).split(",")]

def plan(group):
    runs = []
    if group == "smoke":
        for s in "BA":
            runs.append(dict(rid=f"{s}-r2-vus256-smoke", system=s, replicas=2, profile="uniform", k6env={"MODE": "vus", "VUS": "256", "DURATION": "15s"}))
    if group in ("scaleB", "scaleA"):
        s = group[-1]
        for rep in range(1, REPS + 1):
            for n in ilist("NS_" + s, "2,4,6,8,12,16" if s == "B" else "2,4,8,16"):
                runs.append(dict(rid=f"{s}-r{n}-vus{128*n}-rep{rep}", system=s, replicas=n, profile="uniform",
                                 k6env={"MODE": "vus", "VUS": str(128 * n), "DURATION": DUR}))
    if group in ("hotB", "hotA"):
        s = group[-1]
        for rep in range(1, REPS + 1):
            for n in ilist("NH_" + s, "2,4,8,16" if s == "B" else "2,8"):
                runs.append(dict(rid=f"{s}-r{n}-hot90-vus{128*n}-rep{rep}", system=s, replicas=n, profile="uniform",
                                 k6env={"MODE": "vus", "VUS": str(128 * n), "DURATION": DUR, "HOT_RATIO": "0.9"}))
    if group == "shows1000":
        for rep in range(1, REPS + 1):
            for n in ilist("N1000", "16"):
                runs.append(dict(rid=f"B-r{n}-shows1000-vus{128*n}-rep{rep}", system="B", replicas=n, profile="uniform1000",
                                 k6env={"MODE": "vus", "VUS": str(128 * n), "DURATION": DUR, "SHOWS": "1000"}))
    if group == "crash":
        rate = os.environ.get("CRASH_RATE", "1000")
        for rep in range(1, REPS + 1):
            for s in os.environ.get("CRASH_SYS", "BA"):
                runs.append(dict(rid=f"{s}-r4-nodecrash-rate{rate}-rep{rep}", system=s, replicas=4, profile="uniform", timeline_csv=True, n_inst=1,
                                 k6env={"MODE": "rate", "RATE": rate, "DURATION": "150s"}, prep=prep_crash_pod, fault=[(30, node_crash)],
                                 probe=(s == "B")))
    if group == "part":
        rate = os.environ.get("PART_RATE", "200")
        hold = int(os.environ.get("PART_HOLD", "60"))
        for rep in range(1, REPS + 1):
            runs.append(dict(rid=f"B-r4-partition{hold}s-rate{rate}-rep{rep}", system="B", replicas=4, profile="part", timeline_csv=True, n_inst=1,
                             k6env={"MODE": "rate", "RATE": rate, "DURATION": "150s", "SHOWS": "10"}, fault=[(10, partition(hold))], probe=True))
    if group == "showcase":   # monitoring on (k6 remote write) for Grafana screenshots; NOT official numbers
        for s, ns_ in (("B", (2, 4, 8, 16)), ("A", (2, 8))):
            for n in ns_:
                runs.append(dict(rid=f"{s}-r{n}-vus{128*n}-show", system=s, replicas=n, profile="uniform",
                                 k6env={"MODE": "vus", "VUS": str(128 * n), "DURATION": "45s"}))
    flt = os.environ.get("RID_FILTER")
    if flt:
        import re as _re
        runs = [r for r in runs if _re.search(flt, r["rid"])]
    return runs

PART_PATCH = {"spec": {"template": {"spec": {"containers": [
    {"name": "pu", "env": [{"name": "JAVA_OPTS", "value": "-XX:+UseG1GC -XX:ActiveProcessorCount=2 -Xms512m -Xmx512m -Dsba.pod=$(POD_NAME) -Dhazelcast.heartbeat.interval.seconds=1 -Dhazelcast.max.no.heartbeat.seconds=10 -Dhazelcast.merge.first.run.delay.seconds=10 -Dhazelcast.merge.next.run.delay.seconds=10"}]},
    {"name": "net", "image": "mirror.gcr.io/nicolaka/netshoot:latest", "command": ["sleep", "infinity"],
     "securityContext": {"capabilities": {"add": ["NET_ADMIN"]}}, "resources": {"requests": {"cpu": "10m", "memory": "32Mi"}}}]}}}}

def set_partition_variant(on):
    if on:
        kubectl("patch", "deploy/pu", "--type=strategic", "-p", json.dumps(PART_PATCH))
    else:
        sh(["kubectl", "replace", "-f", f"{G}/k8s/40-compute.yaml"], check=False)
    kubectl("scale", "deploy/pu", "--replicas=0"); time.sleep(15)
    W = warmed(); json.dump([], open(WFILE, "w"))

def main():
    for group in sys.argv[1:]:
        if group == "part": set_partition_variant(True)
        for r in plan(group):
            for attempt in (1, 2):
                try:
                    run_one(group, **r); break
                except Exception as e:
                    log("RUN FAILED", r["rid"], f"attempt {attempt}", repr(e)[:800])
                    import shutil; shutil.rmtree(f"{RES}/{group}/{r['rid']}", ignore_errors=True)
                    time.sleep(10)
            if group in ("crash", "part"):
                kubectl("delete", "pod", "-l", "app=crash", "--wait=false", check=False)
                kubectl("delete", "pod", "-l", f"app={DEPLOY[r['system']]}", "--wait=false", check=False)
                time.sleep(10)
        if group == "part": set_partition_variant(False)

if __name__ == "__main__":
    main()

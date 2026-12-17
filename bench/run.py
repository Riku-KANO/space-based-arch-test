#!/usr/bin/env python3
"""Benchmark orchestrator for A (PostgreSQL row lock) vs B (SBA: Hazelcast PUs + data pump).

Usage: run.py <group> [<group> ...]   groups: calib s1lat s1scale s2 s3 s4 s5
Each run writes results/<group>/<run-id>/result.json; finished runs are skipped (resumable).
"""
import csv, glob, gzip, json, os, statistics, subprocess, sys, threading, time, urllib.error, urllib.request, uuid

ROOT = "/workspace/sba-ticket"
RES = os.environ.get("RES_DIR", f"{ROOT}/results")
K6 = "/workspace/tools/k6/k6"
NS = "sba-bench"
HOST = "172.30.0.2"
URL = {"A": f"http://{HOST}:30080", "B": f"http://{HOST}:30081"}
WRITER = f"http://{HOST}:30082"
DEPLOY = {"A": "api-a", "B": "pu"}
PG = ["psql", "-h", HOST, "-p", "30432", "-U", "bench", "-At", "-q"]
DB = {"A": "sba_a", "B": "sba_b"}
ENV = dict(os.environ, PGPASSWORD="bench", KUBECONFIG="/workspace/k8s-research/kubeconfig-k3s.yaml")

def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)

def sh(cmd, check=True, timeout=600):
    p = subprocess.run(cmd, shell=isinstance(cmd, str), env=ENV, capture_output=True, text=True, timeout=timeout)
    if check and p.returncode != 0:
        raise RuntimeError(f"cmd failed: {cmd}\n{p.stderr[-2000:]}")
    return p.stdout

def kubectl(*args, check=True, timeout=600):
    return sh(["kubectl", "-n", NS, *args], check=check, timeout=timeout)

def psql(db, sql, check=True):
    return sh(PG + ["-d", db, "-c", sql], check=check, timeout=120).strip()

def http(method, url, timeout=10):
    req = urllib.request.Request(url, method=method, data=b"" if method == "POST" else None)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read() or b"null") if "json" in (r.headers.get("Content-Type") or "") else r.read().decode()

def pods(app):
    out = json.loads(kubectl("get", "pods", "-l", f"app={app}", "-o", "json"))
    return [(p["metadata"]["name"], p["status"].get("podIP"), p["metadata"]["uid"],
             all(c.get("ready") for c in p["status"].get("containerStatuses", [])) and p["metadata"].get("deletionTimestamp") is None)
            for p in out["items"]]

# ---------------------------------------------------------------- topology
A_POOL_TOTAL = int(os.environ.get("A_POOL_TOTAL", "32"))   # A: total DB connections stay the same at every size
QUORUM = os.environ.get("QUORUM", "on")                     # B: "on" = split-brain protection with a majority (3+ members)

def size_env(system, replicas):
    if system == "A":
        return {"DB_POOL": str(max(2, A_POOL_TOTAL // replicas))}
    return {"HZ_MIN_CLUSTER": str(replicas // 2 + 1 if QUORUM == "on" and replicas >= 3 else 0)}

def current_env(deploy, names):
    out = json.loads(kubectl("get", f"deploy/{deploy}", "-o", "json"))
    envs = {e["name"]: e.get("value") for e in out["spec"]["template"]["spec"]["containers"][0].get("env", [])}
    return {k: envs.get(k) for k in names}

def scale(system, replicas):
    other = "B" if system == "A" else "A"
    kubectl("scale", f"deploy/{DEPLOY[other]}", "--replicas=0")
    want = size_env(system, replicas)
    if current_env(DEPLOY[system], want) != want:
        # change the env with no pods running, so a Hazelcast cluster never mixes two settings
        log(f"  {DEPLOY[system]} env -> {want}")
        kubectl("scale", f"deploy/{DEPLOY[system]}", "--replicas=0")
        while pods(DEPLOY[system]): time.sleep(2)
        kubectl("set", "env", f"deploy/{DEPLOY[system]}", *[f"{k}={v}" for k, v in want.items()])
    kubectl("scale", f"deploy/{DEPLOY[system]}", f"--replicas={replicas}")
    t0 = time.time()
    while True:
        ps = pods(DEPLOY[system])
        live = [p for p in ps if p[3]]
        gone_other = len(pods(DEPLOY[other])) == 0
        ok = len(live) == replicas and len(ps) == replicas and gone_other
        if ok and system == "B":
            try:
                ok = all(http("GET", f"http://{p[1]}:8080/admin/stats")["members"] == replicas for p in live)
            except Exception:
                ok = False
        if ok:
            break
        if time.time() - t0 > 300:
            raise RuntimeError(f"scale {system} {replicas} timed out")
        time.sleep(2)
    time.sleep(3)  # let the router health checks mark every server UP

def ensure_pg_up():
    kubectl("scale", "deploy/pg", "--replicas=1")
    kubectl("wait", "--for=condition=Ready", "pod", "-l", "app=pg", "--timeout=180s")
    for _ in range(60):
        try:
            psql("sba_a", "select 1"); return
        except Exception:
            time.sleep(1)

# ---------------------------------------------------------------- data
PROFILES = {
    "uniform": "INSERT INTO shows SELECT g, 10000000, 10000000 FROM generate_series(1,100) g",
    "spike": "INSERT INTO shows SELECT g, 3000, 3000 FROM generate_series(1,10) g",
}

def writer_stats():
    return http("GET", f"{WRITER}/stats")

def wait_writer_idle(timeout=600):
    last, stable, t0 = None, 0, time.time()
    while time.time() - t0 < timeout:
        s = writer_stats()["inserted"] + writer_stats()["duplicates"]
        stable = stable + 1 if s == last else 0
        last = s
        if stable >= 3:
            return
        time.sleep(1)

def reset(system, profile):
    db = DB[system]
    if system == "B":
        wait_writer_idle()
    psql(db, "TRUNCATE reservations; TRUNCATE shows; " + PROFILES[profile])
    psql(db, "VACUUM ANALYZE shows")
    if system == "B":
        live = [p for p in pods("pu") if p[3]]
        http("POST", f"http://{live[0][1]}:8080/admin/reload", timeout=60)
        for p in live:
            http("POST", f"http://{p[1]}:8080/admin/resetstats")

# ---------------------------------------------------------------- resource sampler
class Sampler(threading.Thread):
    """Samples per-pod CPU (cgroup cpu.stat) and memory (memory.current), host CPU, and k6 CPU every second."""
    def __init__(self, path):
        super().__init__(daemon=True)
        self.path, self.stop_flag, self.k6pid = path, False, None
        self.uidmap, self.lastmap = {}, 0
    def refresh(self):
        out = json.loads(kubectl("get", "pods", "-o", "json", check=False) or '{"items":[]}')
        self.uidmap = {p["metadata"]["uid"]: p["metadata"]["name"] for p in out["items"]}
    def cg(self, uid):
        for g in glob.glob(f"/sys/fs/cgroup/kubepods*/pod{uid}") + glob.glob(f"/sys/fs/cgroup/kubepods*/*/pod{uid}"):
            return g
    def run(self):
        prev, prev_host, prev_k6 = {}, None, None
        with open(self.path, "w", newline="") as f:
            w = csv.writer(f); w.writerow(["t", "name", "cpu_cores", "mem_mb"])
            while not self.stop_flag:
                now = time.time()
                if now - self.lastmap > 5:
                    self.refresh(); self.lastmap = now
                for uid, name in list(self.uidmap.items()):
                    g = self.cg(uid)
                    if not g: continue
                    try:
                        usage = int(open(f"{g}/cpu.stat").readline().split()[1])
                        mem = int(open(f"{g}/memory.current").read()) / 1048576
                    except Exception:
                        continue
                    if uid in prev:
                        pu, pt = prev[uid]
                        w.writerow([round(now, 2), name, round((usage - pu) / 1e6 / (now - pt), 3), round(mem, 1)])
                    prev[uid] = (usage, now)
                vals = list(map(int, open("/proc/stat").readline().split()[1:]))
                tot, idle = sum(vals[:8]), vals[3] + vals[4]
                if prev_host:
                    dt, di = tot - prev_host[0], idle - prev_host[1]
                    w.writerow([round(now, 2), "_host", round(8 * (dt - di) / dt, 3) if dt else 0, 0])
                prev_host = (tot, idle)
                if self.k6pid:
                    try:
                        st = open(f"/proc/{self.k6pid}/stat").read().rsplit(")", 1)[1].split()
                        ticks = int(st[11]) + int(st[12])
                        rss = int(st[21]) * 4096 / 1048576
                        if prev_k6:
                            w.writerow([round(now, 2), "_k6", round((ticks - prev_k6[0]) / 100 / (now - prev_k6[1]), 3), round(rss, 1)])
                        prev_k6 = (ticks, now)
                    except Exception:
                        pass
                f.flush()
                time.sleep(1)

# ---------------------------------------------------------------- faults
def kill_one(system, events, t0):
    live = [p for p in pods(DEPLOY[system]) if p[3]]
    victim = live[-1][0]
    pid = sh(f"pgrep -f 'sba.pod={victim}' | head -n 1").strip()
    sh(f"sudo kill -9 {pid}")
    events.append({"t": time.time() - t0, "event": f"kill -9 {victim}"})
    return victim

def db_stop(events, t0):
    kubectl("scale", "deploy/pg", "--replicas=0")
    events.append({"t": time.time() - t0, "event": "pg scaled to 0"})

def db_start(events, t0):
    kubectl("scale", "deploy/pg", "--replicas=1")
    events.append({"t": time.time() - t0, "event": "pg scaled to 1"})
    kubectl("wait", "--for=condition=Ready", "pod", "-l", "app=pg", "--timeout=180s", check=False)
    events.append({"t": time.time() - t0, "event": "pg ready"})

# ---------------------------------------------------------------- timeline from k6 csv
def timeline(csv_gz, out_csv, t0):
    buckets = {}
    with gzip.open(csv_gz, "rt") as f:
        r = csv.reader(f)
        hdr = next(r)
        im, it, iv, ist = hdr.index("metric_name"), hdr.index("timestamp"), hdr.index("metric_value"), hdr.index("status")
        for row in r:
            if row[im] != "http_req_duration": continue
            b = buckets.setdefault(int(float(row[it])), {"ok": 0, "sold": 0, "err": 0, "lat": []})
            s = row[ist]
            if s == "201": b["ok"] += 1
            elif s == "409": b["sold"] += 1
            else: b["err"] += 1
            b["lat"].append(float(row[iv]))
    with open(out_csv, "w", newline="") as f:
        w = csv.writer(f); w.writerow(["sec", "ok", "sold_out", "errors", "p50_ms", "p99_ms"])
        for sec in sorted(buckets):
            b = buckets[sec]; lat = sorted(b["lat"])
            w.writerow([sec - int(t0), b["ok"], b["sold"], b["err"], round(lat[len(lat) // 2], 2), round(lat[min(len(lat) - 1, int(len(lat) * 0.99))], 2)])

# ---------------------------------------------------------------- one run
WARMED = set()

def run_one(group, rid, system, replicas, profile, k6env, fault=None, timeline_csv=False, warm=True):
    d = f"{RES}/{group}/{rid}"
    if os.path.exists(f"{d}/result.json"):
        log("skip", group, rid); return
    os.makedirs(d, exist_ok=True)
    log("run", group, rid)
    ensure_pg_up()
    scale(system, replicas)
    live_names = {p[0] for p in pods(DEPLOY[system]) if p[3]}
    if warm and not live_names <= WARMED:  # JIT warm-up for pods that have not served load yet (data wiped by reset)
        sh([K6, "run", "-q", "--summary-mode", "disabled", "-e", f"BASE_URL={URL[system]}", "-e", "MODE=vus", "-e", "VUS=192", "-e", "DURATION=60s",
            "-e", "SUMMARY=/dev/null", f"{ROOT}/bench/k6/load.js"], check=False, timeout=240)
        WARMED.update(live_names)
    reset(system, profile)
    w0 = writer_stats()
    sampler = Sampler(f"{d}/resources.csv"); sampler.start()
    env = {"BASE_URL": URL[system], "SUMMARY": f"{d}/k6_summary.json", **k6env}
    cmd = [K6, "run", "-q"] + sum((["-e", f"{k}={v}"] for k, v in env.items()), [])
    if timeline_csv:
        cmd += ["--out", f"csv={d}/k6_raw.csv.gz"]
    if os.environ.get("K6_PROM"):   # showcase runs with the monitoring stack: push k6 metrics to Prometheus (remote write)
        cmd += ["--out", "experimental-prometheus-rw", "--tag", f"system={system}", "--tag", f"run={rid}"]
    cmd += [f"{ROOT}/bench/k6/load.js"]
    events = []
    t0 = time.time()
    proc = subprocess.Popen(cmd, env=ENV, stdout=open(f"{d}/k6.log", "w"), stderr=subprocess.STDOUT)
    sampler.k6pid = proc.pid
    threads = []
    if fault:
        for at, fn in fault:
            def go(at=at, fn=fn):
                time.sleep(max(0, at - (time.time() - t0)))
                fn(events, t0)
            th = threading.Thread(target=go, daemon=True); th.start(); threads.append(th)
    proc.wait()
    t_end = time.time()
    for th in threads: th.join(timeout=300)
    ensure_pg_up()
    # drain: wait until the pump has delivered everything (B), measuring how long it took after load ended
    drain_s = 0.0
    if system == "B":
        wait_writer_idle(timeout=900); drain_s = time.time() - t_end
    sampler.stop_flag = True; sampler.join(timeout=5)
    res = consistency(system, d, w0)
    res.update({"group": group, "rid": rid, "system": system, "replicas": replicas, "profile": profile, "k6env": k6env,
                "t0": t0, "load_seconds": t_end - t0, "drain_after_load_s": round(drain_s, 1), "events": events})
    rows = psql(DB[system], f"SELECT floor(extract(epoch from created_at) - {t0:.3f})::int, COUNT(*), COALESCE(SUM(qty),0) FROM reservations GROUP BY 1 ORDER BY 1")
    with open(f"{d}/dbrows.csv", "w") as fh:
        fh.write("sec,rows,qty\n")
        for line in rows.splitlines(): fh.write(line.replace("|", ",") + "\n")
    if system == "B":
        res["lag"] = lag_stats(d, t0)
    if timeline_csv and os.path.exists(f"{d}/k6_raw.csv.gz"):
        timeline(f"{d}/k6_raw.csv.gz", f"{d}/timeline.csv", t0)
        os.remove(f"{d}/k6_raw.csv.gz")  # raw per-request data is large; the per-second timeline is kept
    json.dump(res, open(f"{d}/result.json", "w"), indent=1)
    s = res["k6"]
    log(f"  done {rid}: rps={s['rps']:.0f} p50={s['p50']:.1f} p99={s['p99']:.1f} err={s['err_rate']:.4f} oversell={res['oversell_shows']} lost={res.get('lost_qty')} dup={res.get('duplicates')}")

def consistency(system, d, w0):
    k = json.load(open(f"{d}/k6_summary.json"))["metrics"]
    def m(name, key, default=0):
        return k.get(name, {}).get("values", {}).get(key, default)
    dur = k["http_req_duration"]["values"]
    k6s = {"reqs": m("http_reqs", "count"), "rps": m("http_reqs", "rate"), "p50": dur["med"], "p95": dur["p(95)"], "p99": dur["p(99)"],
           "avg": dur["avg"], "max": dur["max"], "ok": m("res_ok", "count"), "sold_out": m("res_sold_out", "count"),
           "failed": m("res_failed", "count"), "client_ok_qty": m("reserved_qty", "count"), "ok_rps": m("res_ok", "rate")}
    k6s.update({"replay": m("res_replay", "count"), "retried": m("res_retried", "count"), "indeterminate": m("res_indeterminate", "count"),
                "no_quorum": m("res_no_quorum", "count"), "dropped_iterations": m("dropped_iterations", "count")})
    k6s["logical"] = k6s["ok"] + k6s["replay"] + k6s["sold_out"] + k6s["failed"]
    # failed = gave up after retries (outcome unknown to the client); dropped = never sent (k6 could not keep the rate)
    k6s["err_rate"] = (k6s["failed"] + k6s["dropped_iterations"]) / (k6s["logical"] + k6s["dropped_iterations"]) if k6s["logical"] else 0
    k6s["steps"] = pooled_steps([json.load(open(f"{d}/k6_summary.json"))])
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
    out["dup_ids"] = int(psql(db, "SELECT COUNT(*) - COUNT(DISTINCT id) FROM reservations"))
    if system == "A":
        out["db_remaining_mismatch"] = sum(1 for v in shows.values() if v["cap"] - v["rem_db"] != v["sold_db"])
        out["negative_remaining"] = sum(1 for v in shows.values() if v["rem_db"] < 0)
        out["grid_sold_qty"] = None
    else:
        live = [p for p in pods("pu") if p[3]]
        g = http("GET", f"http://{live[0][1]}:8080/admin/grid", timeout=30)
        grid = {int(a): b for a, b in g["stock"].items()}
        out["grid_counters"] = g.get("counters")   # applied / seats / dedupHits / evictedEarly, replicated with the data
        out["grid_sold_qty"] = sum(shows[i]["cap"] - grid.get(i, shows[i]["cap"]) for i in shows)
        out["grid_negative"] = sum(1 for v in grid.values() if v < 0)
        out["grid_vs_db_qty"] = out["grid_sold_qty"] - db_sold   # >0: sold in grid but never persisted
        out["oversell_grid_shows"] = sum(1 for i in shows if shows[i]["cap"] - grid.get(i, 0) > shows[i]["cap"])
        w1 = writer_stats()
        out["duplicates"] = w1["duplicates"] - w0["duplicates"]
        out["writer_db_errors"] = w1["dbErrors"] - w0["dbErrors"]
        out["kafka_events"] = w1["consumed"] - w0["consumed"]   # events that reached Kafka and were read (survives PU crashes)
        st = []
        for p in live:
            try: st.append(http("GET", f"http://{p[1]}:8080/admin/stats"))
            except Exception: pass
        out["pump"] = {k: sum(s.get(k, 0) for s in st) for k in ("pumpSent", "pumpAcked", "pumpFailed", "dupReplies", "indeterminate", "noQuorum", "unavailable")}
    out["lost_qty"] = k6s["client_ok_qty"] - db_sold        # >0: client was told OK but DB has no record; <0: DB has sales the client never saw as 201 ("ghost" sales, e.g. client timed out)
    out["ghost_qty"] = max(0, -out["lost_qty"]); out["lost_qty_pos"] = max(0, out["lost_qty"])
    out["sold_out_exact"] = all(v["sold_db"] == v["cap"] for v in shows.values()) if shows and max(v["cap"] for v in shows.values()) < 100000 else None
    return out

def hist_pct(counts, b0, f, q):
    """Percentile from a log-bucket histogram (upper edge of the bucket that holds the q-th request)."""
    tot = sum(counts)
    if not tot: return None
    need, acc = q * tot, 0
    for i, c in enumerate(counts):
        acc += c
        if acc >= need: return round(b0 * f ** i, 2)
    return round(b0 * f ** (len(counts) - 1), 2)

def pooled_steps(sums):
    """Per-step latency of logical requests (retries included) from the k6 histogram counters (see load.js)."""
    h = next((s.get("sba_hist") for s in sums if s.get("sba_hist")), None)
    if not h: return []
    out = []
    for si, rate in enumerate(h["steps"]):
        counts = [sum(s["metrics"].get(f"lat_s{si}_b{b}", {}).get("values", {}).get("count", 0) for s in sums) for b in range(h["nb"])]
        sc = f"s{si}" if h.get("mode") == "steps" else "load"
        dropped = sum(s["metrics"].get(f"dropped_iterations{{scenario:{sc}}}", {}).get("values", {}).get("count", 0) for s in sums)
        out.append({"step": si, "rate": rate, "measured": sum(counts), "dropped": dropped,
                    "p50": hist_pct(counts, h["b0"], h["f"], 0.50), "p99": hist_pct(counts, h["b0"], h["f"], 0.99),
                    "p999": hist_pct(counts, h["b0"], h["f"], 0.999)})
    return out

# ---------------------------------------------------------------- quick correctness check (no k6)
def post(url, body, timeout=10):
    req = urllib.request.Request(url, method="POST", data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r: return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")

def dedup_check(system):
    """Same requestId sent 3 times (also to different pods): one row in the DB, seats taken once."""
    scale(system, 3 if system == "B" else 2)
    reset(system, "spike")
    rid = str(uuid.uuid4())
    body = {"requestId": rid, "showId": 1, "userId": 7, "qty": 2}
    live = [p for p in pods(DEPLOY[system]) if p[3]]
    targets = [URL[system]] + [f"http://{p[1]}:8080" for p in live[:2]]
    answers = [post(t + "/reservations", body) for t in targets]
    if system == "B": wait_writer_idle(timeout=60)
    rows = int(psql(DB[system], f"SELECT COUNT(*) FROM reservations WHERE id='{rid}'"))
    if system == "B":
        left = http("GET", f"http://{live[0][1]}:8080/admin/grid", timeout=30)["stock"]["1"]
    else:
        left = int(psql(DB[system], "SELECT remaining FROM shows WHERE id=1"))
    ok = rows == 1 and left == 2998 and all(a[0] == 201 for a in answers) and sum(1 for a in answers if (a[1] or {}).get("replay")) == 2
    log(f"  dedup {system}: answers={[a[0] for a in answers]} replays={sum(1 for a in answers if (a[1] or {}).get('replay'))} db_rows={rows} remaining={left} -> {'OK' if ok else 'NG'}")
    return ok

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
    # persisted rows per second (for the writer backlog chart): backlog(t) = created(<=t) - persisted(<=t)
    rows = psql("sba_b", f"SELECT floor(extract(epoch from persisted_at) - {t0:.3f})::int, COUNT(*) FROM reservations GROUP BY 1 ORDER BY 1")
    with open(f"{d}/persist.csv", "w") as f:
        f.write("sec,persisted\n")
        for line in rows.splitlines(): f.write(line.replace("|", ",") + "\n")
    return {"max_ms": mx, "p50_ms": p50, "p99_ms": p99}

# ---------------------------------------------------------------- plans
REPS = int(os.environ.get("REPS", "3"))
S1_RATES = [int(x) for x in os.environ.get("S1_RATES", "500,1000,2000,3000,4000").split(",")]

def plan(group):
    runs = []
    if group == "calib":
        for sysm in "AB":
            runs.append(dict(rid=f"{sysm}-r2-vus256", system=sysm, replicas=2, profile="uniform", k6env={"MODE": "vus", "VUS": "256", "DURATION": "20s"}))
    if group == "s1lat":
        for sysm in "AB":
          for rep in range(1, REPS + 1):
            for rate in S1_RATES:
                if True:
                    runs.append(dict(rid=f"{sysm}-r2-rate{rate}-rep{rep}", system=sysm, replicas=2, profile="uniform",
                                     k6env={"MODE": "rate", "RATE": str(rate), "DURATION": "30s"}))
    if group == "s1scale":
        for sysm in "AB":
          for rep in range(1, REPS + 1):
                for n in (1, 2, 4):
                    runs.append(dict(rid=f"{sysm}-r{n}-vus256-rep{rep}", system=sysm, replicas=n, profile="uniform",
                                     k6env={"MODE": "vus", "VUS": "256", "DURATION": "30s"}))
    if group == "s2":
        rate = os.environ.get("S2_RATE", "4000")
        for sysm in "AB":
          for rep in range(1, REPS + 1):
                runs.append(dict(rid=f"{sysm}-r2-spike{rate}-rep{rep}", system=sysm, replicas=2, profile="spike", timeline_csv=True,
                                 k6env={"MODE": "spike", "RATE": rate, "RAMP": "2s", "DURATION": "20s", "SHOWS": "10"}))
    if group == "s3":
        for sysm in "AB":
          for rep in range(1, REPS + 1):
                for n in (2, 4):
                    runs.append(dict(rid=f"{sysm}-r{n}-hot90-vus256-rep{rep}", system=sysm, replicas=n, profile="uniform",
                                     k6env={"MODE": "vus", "VUS": "256", "DURATION": "30s", "HOT_RATIO": "0.9"}))
    if group == "s4":
        rate = os.environ.get("S4_RATE", "1500")
        for rep in range(1, REPS + 1):
            for sysm in "AB":
                runs.append(dict(rid=f"{sysm}-r2-kill-rate{rate}-rep{rep}", system=sysm, replicas=2, profile="uniform", timeline_csv=True,
                                 k6env={"MODE": "rate", "RATE": rate, "DURATION": "60s"},
                                 fault=[(20, lambda ev, t0, s=sysm: kill_one(s, ev, t0))], after="delete_killed"))
    if group == "s5":
        rate = os.environ.get("S5_RATE", "1000")
        for rep in range(1, REPS + 1):
            for sysm in "AB":
                runs.append(dict(rid=f"{sysm}-r2-dbstop-rate{rate}-rep{rep}", system=sysm, replicas=2, profile="uniform", timeline_csv=True,
                                 k6env={"MODE": "rate", "RATE": rate, "DURATION": "90s"},
                                 fault=[(20, db_stop), (50, db_start)]))
    if group == "verify":   # correctness after the fixes: kill -9 one of 3 PUs under load (needs sudo, like s4)
        rate = os.environ.get("VERIFY_RATE", "1000")
        for sysm in "BA":
            n = 3 if sysm == "B" else 2
            runs.append(dict(rid=f"{sysm}-r{n}-kill-rate{rate}", system=sysm, replicas=n, profile="spike", timeline_csv=True,
                             k6env={"MODE": "rate", "RATE": rate, "DURATION": "40s", "SHOWS": "10"},
                             fault=[(15, lambda ev, t0, s=sysm: kill_one(s, ev, t0))], after="delete_killed"))
    if group == "steps":    # open model: fixed arrival rate per step, latency pooled from the k6 histogram
        for sysm in "AB":
            for rep in range(1, REPS + 1):
                runs.append(dict(rid=f"{sysm}-r2-steps-rep{rep}", system=sysm, replicas=2, profile="uniform",
                                 k6env={"MODE": "steps", "STEPS": os.environ.get("STEPS", "500,1000,2000,3000"), "STEP_DUR": "40s", "WARM_S": "10"}))
    flt = os.environ.get("RID_FILTER")
    if flt:
        import re as _re
        runs = [r for r in runs if _re.search(flt, r["rid"])]
    return runs

def main():
    if sys.argv[1:] == ["dedup"]:
        ok = all([dedup_check("A"), dedup_check("B")])
        sys.exit(0 if ok else 1)
    for group in sys.argv[1:]:
        for r in plan(group):
            after = r.pop("after", None)
            try:
                run_one(group, **r)
            except Exception as e:
                log("RUN FAILED", r["rid"], repr(e)[:500])
            if after == "delete_killed":
                # replace every PU/API pod so the next run starts without restart back-off
                kubectl("delete", "pod", "-l", f"app={DEPLOY[r['system']]}", "--wait=false", check=False)
                time.sleep(5)

if __name__ == "__main__":
    main()

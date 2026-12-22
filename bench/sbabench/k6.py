"""Run bench/k6/load.js and collect its results. Both drivers have the same two methods: start() and collect()."""
import gzip
import json
import math
import os
import shlex
import subprocess
import time

from . import config
from .config import LOAD_JS
from .shell import log


def seconds(duration, default=60.0):
    try:
        return float(str(duration).rstrip("s"))
    except ValueError:
        return default


def load_seconds(k6env):
    if k6env.get("MODE") == "steps":
        return len(k6env["STEPS"].split(",")) * (seconds(k6env.get("STEP_DUR", "60s")) + 10)
    return seconds(k6env.get("DURATION", "60s"), 300.0)


def split_load(k6env, instances):
    """Each instance gets its share of the VUs or the rate."""
    share = lambda x: str(math.ceil(int(x) / instances))
    e = dict(k6env)
    for name in ("VUS", "RATE"):
        if name in e:
            e[name] = share(e[name])
    if "STEPS" in e:
        e["STEPS"] = ",".join(share(x) for x in e["STEPS"].split(","))
    return e


def arguments(env, tags=None, raw_csv=None):
    args = ["run", "-q"]
    for k, v in env.items():
        args += ["-e", f"{k}={v}"]
    if raw_csv:
        args += ["--out", f"csv={raw_csv}"]
    if tags:   # runs with the monitoring stack: push the k6 metrics to Prometheus
        args += ["--out", "experimental-prometheus-rw"]
        for k, v in tags.items():
            args += ["--tag", f"{k}={v}"]
    return args


class HostK6:
    """One k6 process on this host. The server URL for `tags` comes from K6_PROMETHEUS_RW_* in the environment."""

    def __init__(self, cluster):
        self.url = cluster.app_url
        self.pid = None

    def warm_up(self, system, replicas):
        env = {"BASE_URL": self.url[system], "MODE": "vus", "VUS": "192", "DURATION": "60s", "SUMMARY": "/dev/null"}
        subprocess.run([config.K6, *arguments(env), LOAD_JS], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=240)

    def start(self, system, k6env, run_dir, instances=None, timeline=False, tags=None):
        self.dir, self.timeline = run_dir, timeline
        env = {"BASE_URL": self.url[system], "SUMMARY": f"{run_dir}/k6_summary.json", **k6env}
        with open(f"{run_dir}/k6.log", "w") as out:
            self.proc = subprocess.Popen([config.K6, *arguments(env, tags, f"{run_dir}/k6_raw.csv.gz" if timeline else None), LOAD_JS],
                                         stdout=out, stderr=subprocess.STDOUT)
        self.pid = self.proc.pid

    def collect(self):
        """(summaries, raw csv files)"""
        self.proc.wait()
        with open(f"{self.dir}/k6_summary.json") as f:
            return [json.load(f)], [f"{self.dir}/k6_raw.csv.gz"] if self.timeline else []


class PodK6:
    """k6 inside the k6 pods. It runs detached, with its files in /tmp, so that a broken `kubectl exec` stream (a crashed
    node takes the API server's tunnel with it) cannot lose a run. The first GKE study lost its fault tests that way."""
    pid = None

    def __init__(self, cluster):
        self.cluster = cluster

    def warm_up(self, system, replicas):
        self.start(system, {"MODE": "vus", "VUS": str(max(192, 64 * replicas)), "DURATION": "40s"}, None)
        self._wait()

    def start(self, system, k6env, run_dir, instances=None, timeline=False, tags=None):
        self.dir, self.timeline, self.runs = run_dir, timeline, []
        pods = sorted(p.name for p in self.cluster.ready_pods("k6"))[:instances]
        env = {"BASE_URL": self.cluster.app_url[system], "SUMMARY": "/tmp/sum.json", **split_load(k6env, len(pods))}
        rw = ["env", "K6_PROMETHEUS_RW_SERVER_URL=http://prometheus.monitoring.svc.cluster.local:9090/api/v1/write",
              "K6_PROMETHEUS_RW_TREND_STATS=p(50),p(99)", "K6_PROMETHEUS_RW_PUSH_INTERVAL=1s", "K6_PROMETHEUS_RW_STALE_MARKERS=true"] if tags else []
        k6 = shlex.join([*rw, "k6", *arguments(env, tags, "/tmp/raw.csv.gz" if timeline else None), "/scripts/load.js"])
        for i, pod in enumerate(pods):
            # The token makes a retried start call harmless: it never launches a second k6.
            token = f"{i}-{int(time.time() * 1000)}"
            job = f"{k6} > /tmp/k6.log 2>&1; echo $? > /tmp/k6.rc"
            script = (f'if [ "$(cat /tmp/k6.token 2>/dev/null)" = "{token}" ]; then echo ALREADY; else '
                      f'rm -f /tmp/sum.json /tmp/raw.csv.gz /tmp/k6.rc /tmp/k6.log; echo {token} > /tmp/k6.token; '
                      f'nohup sh -c {shlex.quote(job)} > /dev/null 2>&1 & echo STARTED; fi')
            log(f"  k6[{i}] on {pod}:", self.cluster.kubectl("exec", pod, "--", "sh", "-c", script, timeout=60).strip()[:40])
            self.runs.append((i, pod, time.time() + load_seconds(k6env)))

    def _wait(self, grace=240):
        """{instance: exit code, or None if it never finished}"""
        codes = {}
        for i, pod, ends_at in self.runs:
            time.sleep(max(0, ends_at - 2 - time.time()))
            codes[i] = None
            while codes[i] is None and time.time() < ends_at + grace:
                try:
                    out = self.cluster.kubectl("exec", pod, "--", "cat", "/tmp/k6.rc", check=False, timeout=30).strip()
                    codes[i] = int(out) if out.lstrip("-").isdigit() else None
                except Exception as e:
                    log("  k6 poll failed (will retry)", pod, repr(e)[:200])
                if codes[i] is None:
                    time.sleep(5)
        return codes

    def _fetch(self, pod, path, valid, tries=6):
        for n in range(tries):
            try:
                data = self.cluster.kubectl("exec", pod, "--", "cat", path, binary=True, timeout=120)
                valid(data)   # a cut-off stream is not an error for kubectl
                return data
            except Exception as e:
                log("  fetch retry", pod, path, n + 1, repr(e)[:160])
                time.sleep(3 + 3 * n)
        raise RuntimeError(f"could not fetch {path} from {pod}")

    def collect(self):
        """(summaries, raw csv files)"""
        summaries, raw = [], []
        codes = self._wait()
        for i, pod, _ in self.runs:
            with open(f"{self.dir}/k6_main_{i}.log", "wb") as f:
                f.write(f"# detached k6 rc={codes[i]}\n".encode() + self._fetch(pod, "/tmp/k6.log", len))
            if codes[i] is None:
                raise RuntimeError(f"k6 on {pod} never finished (no /tmp/k6.rc)")
            data = self._fetch(pod, "/tmp/sum.json", json.loads)
            with open(f"{self.dir}/k6_summary_{i}.json", "wb") as f:
                f.write(data)
            summaries.append(json.loads(data))
            if self.timeline:
                raw.append(f"{self.dir}/k6_raw_{i}.csv.gz")
                with open(raw[-1], "wb") as f:
                    f.write(self._fetch(pod, "/tmp/raw.csv.gz", gzip.decompress))
        return summaries, raw


def monitoring_tags(system, rid):
    return {"system": system, "run": rid} if os.environ.get("K6_PROM") else None

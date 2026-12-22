"""CPU and memory during a run. Both samplers: start(run_dir, k6), then stop(t0, t_end) -> fields for result.json."""
import csv
import glob
import json
import os
import statistics
import threading
import time
import urllib.parse

from .config import NAMESPACE
from .shell import log


class HostSampler:
    """Every second, from the files of this (Linux) host: per-pod CPU and memory from cgroups, the whole host, and k6."""

    def __init__(self, cluster):
        self.cluster = cluster

    def start(self, run_dir, k6):
        self.path, self.k6, self.stopped = f"{run_dir}/resources.csv", k6, threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def stop(self, t0, t_end):
        self.stopped.set()
        self.thread.join(timeout=5)
        return {}

    def _pod_names(self):
        out = json.loads(self.cluster.kubectl("get", "pods", "-o", "json", check=False) or '{"items":[]}')
        return {p["metadata"]["uid"]: p["metadata"]["name"] for p in out["items"]}

    @staticmethod
    def _pod_usage(uid):
        """(CPU seconds, MiB)"""
        d = (glob.glob(f"/sys/fs/cgroup/kubepods*/pod{uid}") + glob.glob(f"/sys/fs/cgroup/kubepods*/*/pod{uid}"))[0]
        with open(f"{d}/cpu.stat") as cpu, open(f"{d}/memory.current") as mem:
            return int(cpu.readline().split()[1]) / 1e6, int(mem.read()) / 1048576

    @staticmethod
    def _host_usage():
        with open("/proc/stat") as f:
            v = list(map(int, f.readline().split()[1:]))
        ticks = os.sysconf("SC_CLK_TCK")
        return (sum(v[:8]) - v[3] - v[4]) / ticks, 0

    @staticmethod
    def _process_usage(pid):
        with open(f"/proc/{pid}/stat") as f:
            st = f.read().rsplit(")", 1)[1].split()
        return (int(st[11]) + int(st[12])) / os.sysconf("SC_CLK_TCK"), int(st[21]) * os.sysconf("SC_PAGE_SIZE") / 1048576

    def _run(self):
        names, names_at, previous = {}, 0, {}
        with open(self.path, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["t", "name", "cpu_cores", "mem_mb"])
            while not self.stopped.is_set():
                if time.time() - names_at > 5:
                    names, names_at = self._pod_names(), time.time()
                sources = [(name, lambda uid=uid: self._pod_usage(uid)) for uid, name in names.items()] + [("_host", self._host_usage)]
                if self.k6.pid:
                    sources.append(("_k6", lambda: self._process_usage(self.k6.pid)))
                for name, usage in sources:
                    try:
                        cpu, mem = usage()
                    except (OSError, IndexError, ValueError):
                        continue   # the pod or process is gone
                    now = time.time()
                    if name in previous:
                        cpu0, t = previous[name]
                        w.writerow([round(now, 2), name, round((cpu - cpu0) / (now - t), 3), round(mem, 1)])
                    previous[name] = (cpu, now)
                f.flush()
                self.stopped.wait(1)


class PrometheusSampler:
    """After the run, from the cAdvisor counters in the monitoring stack. Without that stack there is just no CPU data."""

    def __init__(self, cluster):
        self.cluster = cluster

    def start(self, run_dir, k6):
        self.dir = run_dir

    def stop(self, t0, t_end):
        pods = self.cluster.ready_pods("prometheus", ns="monitoring")
        if not pods:
            log("  no Prometheus in namespace monitoring: no CPU data for this run")
            return {}
        self.pod = pods[0].name
        time.sleep(max(0, t_end + 35 - time.time()))   # cAdvisor samples arrive with a delay
        cpu = self._cores(t0 + 8, t_end - 2, "container_cpu_usage_seconds_total")
        throttled = self._cores(t0 + 8, t_end - 2, "container_cpu_cfs_throttled_seconds_total")
        with open(f"{self.dir}/cpu.json", "w") as f:
            json.dump({"cpu": cpu, "throttled_s_per_s": throttled}, f, indent=1)
        return {"cpu": by_component(cpu), "throttle": by_component(throttled)}

    def _query(self, q, t):
        url = "http://localhost:9090/api/v1/query?" + urllib.parse.urlencode({"query": q, "time": f"{t:.0f}"})
        out = self.cluster.kubectl("exec", self.pod, "--", "wget", "-q", "-O-", url, ns="monitoring", check=False, timeout=60)
        try:
            return json.loads(out)["data"]["result"]
        except (ValueError, KeyError):
            return []

    def _cores(self, a, b, metric):
        """Average per pod over [a, b] from the raw counter samples, which are 10-15 s apart."""
        t = b + 25
        out = {}
        for series in self._query(f'{metric}{{namespace="{NAMESPACE}",container!=""}}[{int(t - a + 20)}s]', t):
            v = [(float(ts), float(x)) for ts, x in series.get("values", []) if a - 12 <= float(ts) <= b + 12]
            if len(v) < 2 or v[-1][0] - v[0][0] < 8:
                continue
            pod = series["metric"].get("pod", "?")
            rate = (v[-1][1] - v[0][1]) / (v[-1][0] - v[0][0])
            out[pod] = {"avg": round(out.get(pod, {"avg": 0.0})["avg"] + rate, 3)}
        return out


def by_component(per_pod):
    groups = {}
    for pod, v in per_pod.items():
        groups.setdefault(pod.rsplit("-", 2)[0], []).append(v["avg"])
    return {g: {"pods": len(v), "avg_per_pod": round(statistics.mean(v), 3), "max_pod": round(max(v), 3), "sum": round(sum(v), 3)} for g, v in groups.items()}

"""Bring the systems into a known state between runs."""
import json
import time

from . import config
from .config import DEPLOYMENT
from .shell import log

PROFILES = {
    "uniform": "INSERT INTO shows SELECT g, 10000000, 10000000 FROM generate_series(1,100) g",
    "uniform1000": "INSERT INTO shows SELECT g, 10000000, 10000000 FROM generate_series(1,1000) g",
    "spike": "INSERT INTO shows SELECT g, 3000, 3000 FROM generate_series(1,10) g",
    "part": "INSERT INTO shows SELECT g, 1500, 1500 FROM generate_series(1,10) g",
}


def size_env(system, replicas):
    """Settings that depend on the number of instances."""
    if system == "A":
        return {"DB_POOL": str(max(2, config.A_POOL_TOTAL // replicas))}
    return {"HZ_MIN_CLUSTER": str(replicas // 2 + 1 if config.QUORUM == "on" and replicas >= 3 else 0)}


def current_env(cluster, deployment, names):
    out = json.loads(cluster.kubectl("get", f"deploy/{deployment}", "-o", "json"))
    envs = {e["name"]: e.get("value") for e in out["spec"]["template"]["spec"]["containers"][0].get("env", [])}
    return {k: envs.get(k) for k in names}


def set_replicas(cluster, deployment, n):
    cluster.kubectl("scale", f"deploy/{deployment}", f"--replicas={n}")


def scale(cluster, system, replicas, timeout=900):
    """Run exactly `replicas` instances of one system and none of the other."""
    mine, other = DEPLOYMENT[system], DEPLOYMENT["B" if system == "A" else "A"]
    set_replicas(cluster, other, 0)
    want = size_env(system, replicas)
    if current_env(cluster, mine, want) != want:
        # change the env with no pods running, so a Hazelcast cluster never mixes two settings
        log(f"  {mine} env -> {want}")
        set_replicas(cluster, mine, 0)
        while cluster.pods(mine):
            time.sleep(2)
        cluster.kubectl("set", "env", f"deploy/{mine}", *[f"{k}={v}" for k, v in want.items()])
    set_replicas(cluster, mine, replicas)

    def settled():
        pods = cluster.pods(mine)
        if len(pods) != replicas or not all(p.ready for p in pods) or cluster.pods(other):
            return False
        if system == "A":
            return True
        stats = cluster.http_multi([f"http://{p.ip}:8080/admin/stats" for p in pods])
        return all(isinstance(s, dict) and s.get("members") == replicas for s in stats)

    t0 = time.time()
    while not settled():
        if time.time() - t0 > timeout:
            raise RuntimeError(f"scale {system} {replicas} timed out")
        time.sleep(2)
    time.sleep(4)   # let the router health checks mark every server UP


def ensure_pg_up(cluster):
    set_replicas(cluster, "pg", 1)
    for _ in range(120):
        try:
            cluster.psql("A", "select 1")
            return
        except RuntimeError:
            time.sleep(2)
    raise RuntimeError("PostgreSQL did not come up")


def writer_stats(cluster):
    return cluster.http("GET", f"{cluster.writer_url}/stats")


def wait_writer_idle(cluster, timeout=900):
    """Until the writer has stored nothing new for 3 seconds. False on timeout."""
    last, stable, t0 = None, 0, time.time()
    while time.time() - t0 < timeout:
        w = writer_stats(cluster)
        stored = w["inserted"] + w["duplicates"]
        stable = stable + 1 if stored == last else 0
        last = stored
        if stable >= 3:
            return True
        time.sleep(1)
    return False


def reset(cluster, system, profile):
    """Empty tables, a fresh set of shows, and the grid loaded from them."""
    if system == "B":
        wait_writer_idle(cluster)
    cluster.psql(system, "TRUNCATE reservations; TRUNCATE shows; " + PROFILES[profile])
    cluster.psql(system, "VACUUM ANALYZE shows")
    if system == "B":
        live = cluster.ready_pods("pu")
        cluster.http("POST", f"http://{live[0].ip}:8080/admin/reload", timeout=70)
        for p in live:
            cluster.http("POST", f"http://{p.ip}:8080/admin/resetstats")

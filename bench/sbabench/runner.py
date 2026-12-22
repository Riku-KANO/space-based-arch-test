"""One run from start to result.json."""
import json
import os
import threading
import time

from . import checks, faults, k6, lifecycle, metrics, sampling
from .config import DEPLOYMENT, ROOT
from .shell import log


class Context:
    """What a fault gets to work with."""

    def __init__(self, cluster, system, prepared):
        self.cluster, self.system, self.prepared, self.t0, self.events = cluster, system, prepared, time.time(), []

    def elapsed(self):
        return time.time() - self.t0

    def event(self, what, after=0.0, **extra):
        self.events.append({"t": round(self.elapsed() + after, 2), "event": what, **extra})


class Runner:
    def __init__(self, cluster, target):
        self.cluster, self.target = cluster, target
        self.k6 = k6.HostK6(cluster) if target == "k3s" else k6.PodK6(cluster)
        self.sampler = sampling.HostSampler(cluster) if target == "k3s" else sampling.PrometheusSampler(cluster)
        self.results = os.environ.get("RES_DIR", f"{ROOT}/results/runs/{target}")

    # ---- JIT warm-up for pods that have not served any load yet
    def _warmed(self):
        try:
            with open(f"{self.results}/warmed.json") as f:
                return set(json.load(f))
        except FileNotFoundError:
            return set()

    def _warm_up(self, run):
        pods = {p.name for p in self.cluster.ready_pods(DEPLOYMENT[run.system])}
        warmed = self._warmed()
        if pods <= warmed:
            return
        log("  warm-up", len(pods - warmed), "new pods")
        lifecycle.reset(self.cluster, run.system, "uniform")
        self.k6.warm_up(run.system, run.replicas)
        with open(f"{self.results}/warmed.json", "w") as f:
            json.dump(sorted(warmed | pods), f)

    def run(self, group, run):
        d = f"{self.results}/{group}/{run.rid}"
        if os.path.exists(f"{d}/result.json"):
            log("skip", group, run.rid)
            return
        os.makedirs(d, exist_ok=True)
        log("run", group, run.rid)
        cluster, system = self.cluster, run.system
        lifecycle.ensure_pg_up(cluster)
        lifecycle.scale(cluster, system, run.replicas)
        self._warm_up(run)
        lifecycle.reset(cluster, system, run.profile)
        writer_before = lifecycle.writer_stats(cluster)
        prepared = run.prepare(cluster, system) if run.prepare else None

        self.sampler.start(d, self.k6)
        ctx = Context(cluster, system, prepared)
        tags = k6.monitoring_tags(system, run.rid)
        self.k6.start(system, run.k6env, d, instances=run.k6_instances, timeline=run.timeline, tags=tags)
        side = [threading.Thread(target=self._fault, args=(ctx, at, fault), daemon=True) for at, fault in run.faults]
        if run.watch_members:
            side.append(threading.Thread(target=faults.watch_members, args=(ctx, k6.load_seconds(run.k6env) + 5), daemon=True))
        for t in side:
            t.start()
        summaries, raw = self.k6.collect()
        t_end = time.time()
        for t in side:
            t.join(timeout=300)

        lifecycle.ensure_pg_up(cluster)
        drained, drain_s = True, 0.0
        if system == "B":   # until the pump has delivered everything
            drained = lifecycle.wait_writer_idle(cluster)
            drain_s = time.time() - t_end
        res = checks.consistency(cluster, system, metrics.aggregate(summaries), writer_before)
        res.update(self.sampler.stop(ctx.t0, t_end))
        res.update({"group": group, "rid": run.rid, "system": system, "replicas": run.replicas, "profile": run.profile, "k6env": run.k6env,
                    "target": self.target, "t0": ctx.t0, "load_seconds": t_end - ctx.t0, "drain_after_load_s": round(drain_s, 1), "drained": drained,
                    "events": ctx.events, "fault_info": prepared, "monitoring_rw": bool(tags)})
        checks.save_sales_per_second(cluster, system, d, ctx.t0)
        if system == "B":
            res["lag"] = checks.save_db_lag(cluster, d, ctx.t0)
        if run.timeline:
            metrics.write_timeline(raw, f"{d}/timeline.csv", ctx.t0)
            for path in raw:
                os.remove(path)   # per-request data is large; the per-second timeline is kept
        with open(f"{d}/result.json", "w") as f:
            json.dump(res, f, indent=1)
        s = res["k6"]
        log(f"  done {run.rid}: rps={s['rps']:.0f} p50={s['p50']:.1f} p99={s['p99']:.1f} err={s['err_rate']:.4f} "
            f"oversell={res['oversell_shows']}/{res['oversell_qty']} lost={res['lost_qty']} grid-db={res.get('grid_vs_db_qty')} drain={drain_s:.0f}s")

    @staticmethod
    def _fault(ctx, at, fault):
        time.sleep(max(0, at - ctx.elapsed()))
        try:
            fault(ctx)
        except Exception as e:
            log("  FAULT FAILED", repr(e)[:300])
            ctx.event(f"fault failed: {e!r}"[:300])

    def after(self, run):
        """Undo what the faults left behind."""
        if run.prepare is faults.prepare_node_crash:
            faults.clean_up_node_crash(self.cluster)
        if run.replace_pods_after:
            self.cluster.kubectl("delete", "pod", "-l", f"app={DEPLOYMENT[run.system]}", "--wait=false", check=False)
            time.sleep(10)

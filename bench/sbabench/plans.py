"""The runs of each group. `python3 bench/run.py --list` prints them."""
import os
import re
from dataclasses import dataclass, field
from typing import Callable, List, Optional, Tuple

from . import faults
from .config import env_int, env_ints


@dataclass
class Run:
    rid: str
    system: str
    replicas: int
    profile: str
    k6env: dict
    faults: List[Tuple[float, Callable]] = field(default_factory=list)   # [(seconds after start, fault)]
    prepare: Optional[Callable] = None        # called before the load; its result is ctx.prepared
    timeline: bool = False                    # keep per-second counts
    k6_instances: Optional[int] = None        # None = all
    watch_members: bool = False
    replace_pods_after: bool = False          # restarted pods would start the next run in back-off


@dataclass
class Group:
    target: str        # "host" = k3s, run on its own host; "exec" = GKE or kind
    about: str
    runs: Callable


GROUPS = {}


def group(name, target, about):
    def register(fn):
        GROUPS[name] = Group(target, about, fn)
        return fn
    return register


def vus(n, duration, **extra):
    return {"MODE": "vus", "VUS": str(n), "DURATION": duration, **extra}


def rate(rps, duration, **extra):
    return {"MODE": "rate", "RATE": str(rps), "DURATION": duration, **extra}


def reps(default):
    return range(1, env_int("REPS", default) + 1)


# ---------------------------------------------------------------- one machine (local report)
@group("calib", "host", "quick look at both systems")
def _():
    return [Run(f"{s}-r2-vus256", s, 2, "uniform", vus(256, "20s")) for s in "AB"]


@group("s1lat", "host", "scenario 1a: latency at fixed rates, 2 instances")
def _():
    return [Run(f"{s}-r2-rate{r}-rep{n}", s, 2, "uniform", rate(r, "30s"))
            for s in "AB" for n in reps(3) for r in env_ints("S1_RATES", "500,1000,2000,3000,4000")]


@group("s1scale", "host", "scenario 1b: throughput with 1, 2 and 4 instances")
def _():
    return [Run(f"{s}-r{i}-vus256-rep{n}", s, i, "uniform", vus(256, "30s")) for s in "AB" for n in reps(3) for i in (1, 2, 4)]


@group("s2", "host", "scenario 2: the sale opens, 0 to 4,000 rps in 2 s")
def _():
    r = os.environ.get("S2_RATE", "4000")
    return [Run(f"{s}-r2-spike{r}-rep{n}", s, 2, "spike", {"MODE": "spike", "RATE": r, "RAMP": "2s", "DURATION": "20s", "SHOWS": "10"}, timeline=True)
            for s in "AB" for n in reps(3)]


@group("s3", "host", "scenario 3: 90% of the orders are for one show")
def _():
    return [Run(f"{s}-r{i}-hot90-vus256-rep{n}", s, i, "uniform", vus(256, "30s", HOT_RATIO="0.9")) for s in "AB" for n in reps(3) for i in (2, 4)]


@group("s4", "host", "scenario 4: kill -9 one instance (needs sudo)")
def _():
    r = os.environ.get("S4_RATE", "1500")
    return [Run(f"{s}-r2-kill-rate{r}-rep{n}", s, 2, "uniform", rate(r, "60s"), [(20, faults.kill_instance)], timeline=True, replace_pods_after=True)
            for n in reps(3) for s in "AB"]


@group("s5", "host", "scenario 5: PostgreSQL is down for 30 s")
def _():
    r = os.environ.get("S5_RATE", "1000")
    return [Run(f"{s}-r2-dbstop-rate{r}-rep{n}", s, 2, "uniform", rate(r, "90s"), [(20, faults.stop_postgres), (50, faults.start_postgres)], timeline=True)
            for n in reps(3) for s in "AB"]


@group("verify", "host", "sells out while one of 3 PUs is killed (needs sudo)")
def _():
    r = os.environ.get("VERIFY_RATE", "1000")
    return [Run(f"{s}-r{i}-kill-rate{r}", s, i, "spike", rate(r, "40s", SHOWS="10"), [(15, faults.kill_instance)], timeline=True, replace_pods_after=True)
            for s, i in (("B", 3), ("A", 2))]


@group("steps", "host", "open model: latency at rising fixed rates")
def _():
    env = {"MODE": "steps", "STEPS": os.environ.get("STEPS", "500,1000,2000,3000"), "STEP_DUR": "40s", "WARM_S": "10"}
    return [Run(f"{s}-r2-steps-rep{n}", s, 2, "uniform", env) for s in "AB" for n in reps(3)]


# ---------------------------------------------------------------- many machines (GKE report)
@group("smoke", "exec", "both systems once, 15 s")
def _():
    n = env_int("SMOKE_VUS", 256)
    return [Run(f"{s}-r2-vus{n}-smoke", s, 2, "uniform", vus(n, "15s")) for s in "BA"]


def _by_size(system, sizes, rep_default, profile="uniform", suffix="", **extra):
    return [Run(f"{system}-r{i}{suffix}-vus{128 * i}-rep{n}", system, i, profile, vus(128 * i, os.environ.get("DUR", "40s"), **extra))
            for n in reps(rep_default) for i in sizes]


@group("scaleB", "exec", "B with 2 to 16 PUs")
def _():
    return _by_size("B", env_ints("NS_B", "2,4,6,8,12,16"), 2)


@group("scaleA", "exec", "A with 2 to 16 instances")
def _():
    return _by_size("A", env_ints("NS_A", "2,4,8,16"), 2)


@group("hotB", "exec", "B, 90% of the orders for one show")
def _():
    return _by_size("B", env_ints("NH_B", "2,4,8,16"), 2, suffix="-hot90", HOT_RATIO="0.9")


@group("hotA", "exec", "A, 90% of the orders for one show")
def _():
    return _by_size("A", env_ints("NH_A", "2,8"), 2, suffix="-hot90", HOT_RATIO="0.9")


@group("shows1000", "exec", "B with 1,000 shows instead of 100")
def _():
    return _by_size("B", env_ints("N1000", "16"), 2, profile="uniform1000", suffix="-shows1000", SHOWS="1000")


@group("crash", "exec", "hard reboot of the node under one instance")
def _():
    r = os.environ.get("CRASH_RATE", "1000")
    return [Run(f"{s}-r4-nodecrash-rate{r}-rep{n}", s, 4, "uniform", rate(r, "150s"), [(30, faults.crash_node)], prepare=faults.prepare_node_crash,
                timeline=True, k6_instances=1, watch_members=s == "B", replace_pods_after=True)
            for n in reps(2) for s in os.environ.get("CRASH_SYS", "BA")]


@group("part", "exec", "network partition between two halves of the PUs")
def _():
    r, hold = os.environ.get("PART_RATE", "200"), env_int("PART_HOLD", 60)
    return [Run(f"B-r4-partition{hold}s-rate{r}-rep{n}", "B", 4, "part", rate(r, "150s", SHOWS="10"), [(10, faults.partition(hold))],
                timeline=True, k6_instances=1, watch_members=True, replace_pods_after=True)
            for n in reps(2)]


def _steps(system):
    env = {"MODE": "steps", "STEPS": os.environ.get("STEPS", "2000,4000,8000,12000,16000"), "STEP_DUR": os.environ.get("STEP_DUR", "60s"), "WARM_S": "10"}
    return [Run(f"{system}-r{i}-steps-rep{n}", system, i, "uniform", env) for n in reps(2) for i in env_ints(f"NSTEP_{system}", "4,8,16")]


@group("stepsB", "exec", "B, open model: latency at rising fixed rates")
def _():
    return _steps("B")


@group("stepsA", "exec", "A, open model: latency at rising fixed rates")
def _():
    return _steps("A")


@group("showcase", "exec", "for screenshots, with K6_PROM=1; not official numbers")
def _():
    return [Run(f"{s}-r{i}-vus{128 * i}-show", s, i, "uniform", vus(128 * i, "45s")) for s, sizes in (("B", (2, 4, 8, 16)), ("A", (2, 8))) for i in sizes]


def runs_of(name):
    """The runs of a group, reduced to the ids that match the regular expression in RID_FILTER."""
    pattern = os.environ.get("RID_FILTER", "")
    return [r for r in GROUPS[name].runs() if re.search(pattern, r.rid)]

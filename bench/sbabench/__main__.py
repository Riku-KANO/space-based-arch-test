"""Command line; started by bench/run.py."""
import argparse
import os
import sys
import time

from . import checks, faults
from .cluster import connect
from .plans import GROUPS, runs_of
from .runner import Runner
from .shell import log

KIND = {"k3s": "host", "gke": "exec", "kind": "exec"}


def list_groups():
    for kind, title in (("host", "--target k3s"), ("exec", "--target gke | kind")):
        print(title)
        for name, g in GROUPS.items():
            if g.target == kind:
                print(f"  {name:<10} {len(g.runs()):>3} runs  {g.about}")
    print("any target\n  dedup            one order sent three times is one sale (no load)")


def main():
    ap = argparse.ArgumentParser(prog="bench/run.py", description="Run groups of benchmark runs. Finished runs are skipped, so a stopped "
                                 "sweep can be started again. Results: $RES_DIR (default results/runs/<target>) /<group>/<run>/result.json")
    ap.add_argument("--target", choices=KIND, default="k3s", help="k3s: this host is the node; gke, kind: through kubectl exec")
    ap.add_argument("--list", action="store_true", help="show the groups and exit")
    ap.add_argument("groups", nargs="*", metavar="group")
    args = ap.parse_args()
    if args.list or not args.groups:
        return list_groups()
    wrong = [g for g in args.groups if g != "dedup" and (g not in GROUPS or GROUPS[g].target != KIND[args.target])]
    if wrong:
        ap.error(f"not available with --target {args.target}: {', '.join(wrong)} (see --list)")

    cluster = connect(args.target)
    runner = Runner(cluster, args.target)
    failed = 0
    for group in args.groups:
        if group == "dedup":
            failed += [checks.dedup(cluster, s) for s in "AB"].count(False)
            continue
        if group == "part":
            faults.set_partition_sidecar(cluster, True)
        try:
            for run in runs_of(group):
                failed += not attempt(runner, group, run)
        finally:
            if group == "part":
                faults.set_partition_sidecar(cluster, False)
    if failed:
        sys.exit(f"{failed} failed")


def attempt(runner, group, run, tries=2):
    for n in range(1, tries + 1):
        try:
            runner.run(group, run)
            return True
        except Exception as e:
            log("RUN FAILED", run.rid, f"attempt {n}", repr(e)[:800])
            d = f"{runner.results}/{group}/{run.rid}"
            if os.path.isdir(d):
                os.replace(d, f"{d}.failed{n}.{int(time.time())}")
        finally:
            runner.after(run)
    return False


if __name__ == "__main__":
    main()

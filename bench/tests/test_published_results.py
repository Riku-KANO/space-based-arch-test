"""The published numbers can be computed again from the raw data in results/, with the code as it is now."""
import glob
import json
import os
import subprocess
import sys

import pytest
from conftest import ROOT
from sbabench import metrics

SAME = ("reqs", "rps", "p50", "p95", "p99", "avg", "max", "ok", "ok_rps", "sold_out", "failed", "client_ok_qty")


def load(path):
    with open(path) as f:
        return json.load(f)


def run_dirs(study):
    return [os.path.dirname(p) for p in sorted(glob.glob(f"{ROOT}/results/{study}/*/*/result.json"))]


@pytest.mark.parametrize("study,count", [("local", 78), ("gke", 33), ("gke-faults", 6)])
def test_k6_output_gives_the_published_numbers(study, count):
    dirs = run_dirs(study)
    assert len(dirs) == count
    for d in dirs:
        published = load(f"{d}/result.json")["k6"]
        again = metrics.aggregate([load(p) for p in sorted(glob.glob(f"{d}/k6_summary*.json"))])
        assert {k: again[k] for k in SAME} == pytest.approx({k: published[k] for k in SAME}), d


@pytest.mark.parametrize("script,study", [("local.py", "local"), ("gke.py", "gke"), ("gke.py", "gke-faults")])
def test_analysis_gives_the_published_tables(script, study, tmp_path):
    pytest.importorskip("matplotlib")
    pytest.importorskip("pandas")
    subprocess.run([sys.executable, f"{ROOT}/bench/analysis/{script}", f"{ROOT}/results/{study}", str(tmp_path)], check=True, capture_output=True)
    def tables(path):
        with open(path) as f:
            return [line for line in f if line.startswith(("|", "##"))]
    assert tables(tmp_path / "summary.md") == tables(f"{ROOT}/results/{study}/summary.md")

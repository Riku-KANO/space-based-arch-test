import glob
import os

import pytest
from conftest import ROOT
from sbabench import lifecycle
from sbabench.plans import GROUPS, runs_of

ENV = ("REPS", "RID_FILTER", "S2_RATE", "S4_RATE", "S5_RATE", "CRASH_SYS", "S1_RATES")


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in ENV:
        monkeypatch.delenv(name, raising=False)


def published(study, group):
    return {os.path.basename(d) for d in glob.glob(f"{ROOT}/results/{study}/{group}/*") if os.path.exists(f"{d}/result.json")}


@pytest.mark.parametrize("group", ["s1lat", "s1scale", "s2", "s3", "s4", "s5"])
def test_the_local_groups_repeat_the_published_runs(group, monkeypatch):
    for name, value in (("S2_RATE", "4000"), ("S4_RATE", "1000"), ("S5_RATE", "1000")):
        monkeypatch.setenv(name, value)
    assert {r.rid for r in runs_of(group)} == published("local", group)


@pytest.mark.parametrize("study,group", [("gke", g) for g in ("scaleB", "hotB", "scaleA", "hotA", "shows1000", "smoke")] + [("gke-faults", g) for g in ("crash", "part")])
def test_the_gke_groups_contain_the_published_runs(study, group):
    assert published(study, group) <= {r.rid for r in runs_of(group)}


def test_run_ids_are_unique():
    for name, g in GROUPS.items():
        ids = [r.rid for r in g.runs()]
        assert len(ids) == len(set(ids)), name


def test_filter(monkeypatch):
    monkeypatch.setenv("RID_FILTER", "^B.*rep1")
    assert [r.rid for r in runs_of("s2")] == ["B-r2-spike4000-rep1"]


def test_every_run_loads_shows_that_exist():
    for g in GROUPS.values():
        for r in g.runs():
            count = int(lifecycle.PROFILES[r.profile].split("generate_series(1,")[1].split(")")[0])
            assert int(r.k6env.get("SHOWS", 100)) <= count, r.rid


def test_split_brain_protection_needs_the_majority():
    assert [lifecycle.size_env("B", n)["HZ_MIN_CLUSTER"] for n in (1, 2, 3, 4, 5, 16)] == ["0", "0", "2", "3", "3", "9"]
    assert [lifecycle.size_env("A", n)["DB_POOL"] for n in (1, 2, 16, 32)] == ["32", "16", "2", "2"]

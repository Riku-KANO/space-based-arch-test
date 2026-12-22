import gzip

import pytest
from sbabench import k6, metrics


def summary(p50, p99, hist, dropped=0, failed=0, ok=100):
    m = {"http_reqs": {"values": {"count": ok, "rate": ok / 10}}, "res_ok": {"values": {"count": ok, "rate": ok / 10}},
         "res_failed": {"values": {"count": failed}}, "dropped_iterations": {"values": {"count": dropped}},
         "http_req_duration": {"values": {"med": p50, "p(95)": p99, "p(99)": p99, "avg": p50, "max": p99}}}
    m.update({f"lat_s0_b{i}": {"values": {"count": n}} for i, n in enumerate(hist)})
    return {"metrics": m, "sba_hist": {"mode": "vus", "b0": 1.0, "f": 2.0, "nb": len(hist), "steps": [100]}}


def test_percentile_is_the_upper_edge_of_its_bucket():
    assert metrics.hist_pct([0, 98, 0, 2], 1.0, 2.0, 0.50) == 2
    assert metrics.hist_pct([0, 98, 0, 2], 1.0, 2.0, 0.99) == 8
    assert metrics.hist_pct([0, 0], 1.0, 2.0, 0.5) is None


def test_percentiles_of_several_instances_come_from_all_their_requests():
    # one instance is slow, but it served only 2 of 1000 requests: the largest p99 (64) is not the p99 of all
    a = metrics.aggregate([summary(2, 2, [0, 998, 0, 0, 0, 0, 0]), summary(64, 64, [0, 0, 0, 0, 0, 0, 2])])
    assert a["p99_max_of_instances"] == 64
    assert a["p99"] == 2


def test_orders_that_were_never_sent_count_as_errors():
    a = metrics.aggregate([summary(2, 2, [0, 90], ok=90, failed=5, dropped=5)])
    assert a["err_rate"] == pytest.approx(0.1)


def test_timeline(tmp_path):
    raw = tmp_path / "raw.csv.gz"
    with gzip.open(raw, "wt") as f:
        f.write("metric_name,timestamp,metric_value,status\nhttp_req_duration,1003,5,201\nhttp_req_duration,1003,7,503\nhttp_reqs,1003,1,201\nhttp_req_duration,1004,9,409\n")
    metrics.write_timeline([str(raw)], tmp_path / "t.csv", t0=1000)
    assert (tmp_path / "t.csv").read_text().split() == ["sec,ok,sold_out,errors,p50_ms,p99_ms", "3,1,0,1,7.0,7.0", "4,0,1,0,9.0,9.0"]


def test_load_is_shared_between_the_instances():
    assert k6.split_load({"MODE": "vus", "VUS": "1025"}, 2) == {"MODE": "vus", "VUS": "513"}
    assert k6.split_load({"MODE": "steps", "STEPS": "2000,4001"}, 2)["STEPS"] == "1000,2001"
    assert k6.load_seconds({"MODE": "steps", "STEPS": "1,2,3", "STEP_DUR": "60s"}) == 210

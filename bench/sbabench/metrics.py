"""k6 output -> numbers. Pure functions; bench/tests checks them against the published results."""
import csv
import gzip
import statistics


def hist_pct(counts, b0, f, q):
    """Percentile from a log-bucket histogram (upper edge of the bucket that holds the q-th request)."""
    total = sum(counts)
    if not total:
        return None
    need, acc = q * total, 0
    for i, c in enumerate(counts):
        acc += c
        if acc >= need:
            return round(b0 * f ** i, 2)
    return round(b0 * f ** (len(counts) - 1), 2)


def _value(metrics, name, key):
    return metrics.get(name, {}).get("values", {}).get(key, 0)


def pooled_steps(summaries):
    """Latency per step over the requests of all k6 instances together. It covers the whole order, retries included (see load.js)."""
    h = next((s["sba_hist"] for s in summaries if s.get("sba_hist")), None)
    if not h:
        return []
    ms = [s["metrics"] for s in summaries]
    out = []
    for i, rate in enumerate(h["steps"]):
        counts = [sum(_value(m, f"lat_s{i}_b{b}", "count") for m in ms) for b in range(h["nb"])]
        scenario = f"s{i}" if h.get("mode") == "steps" else "load"
        out.append({"step": i, "rate_per_instance": rate, "instances": len(ms), "measured": sum(counts),
                    "dropped": sum(_value(m, f"dropped_iterations{{scenario:{scenario}}}", "count") for m in ms),
                    **{name: hist_pct(counts, h["b0"], h["f"], q) for name, q in (("p50", 0.50), ("p99", 0.99), ("p999", 0.999))}})
    return out


def aggregate(summaries):
    """One set of numbers from the summaries of all k6 instances."""
    ms = [s["metrics"] for s in summaries]
    def total(name, key="count"):
        return sum(_value(m, name, key) for m in ms)
    def durations(key):
        return [m["http_req_duration"]["values"][key] for m in ms]
    out = {"instances": len(ms), "reqs": total("http_reqs"), "rps": total("http_reqs", "rate"),
           "p50": statistics.mean(durations("med")), "p95": max(durations("p(95)")), "p99": max(durations("p(99)")),
           "avg": statistics.mean(durations("avg")), "max": max(durations("max")),
           "ok": total("res_ok"), "ok_rps": total("res_ok", "rate"), "sold_out": total("res_sold_out"), "failed": total("res_failed"),
           "client_ok_qty": total("reserved_qty"), "replay": total("res_replay"), "retried": total("res_retried"),
           "indeterminate": total("res_indeterminate"), "no_quorum": total("res_no_quorum"), "dropped_iterations": total("dropped_iterations"),
           "per_instance_rps": [round(_value(m, "http_reqs", "rate"), 1) for m in ms]}
    out["logical"] = out["ok"] + out["replay"] + out["sold_out"] + out["failed"]
    # failed = gave up after retries (outcome unknown to the client); dropped = never sent (k6 could not keep the rate)
    out["err_rate"] = (out["failed"] + out["dropped_iterations"]) / (out["logical"] + out["dropped_iterations"]) if out["logical"] else 0
    out["steps"] = pooled_steps(summaries)
    if len(ms) > 1:
        # The mean of medians and the largest p99 are not percentiles of all requests; the pooled histogram has those.
        out["p99_max_of_instances"] = out["p99"]
        if len(out["steps"]) == 1 and out["steps"][0]["p99"] is not None:
            out["p50"], out["p99"] = out["steps"][0]["p50"], out["steps"][0]["p99"]
    return out


def write_timeline(raw_csv_gz, out_csv, t0):
    """Per-second counts and latency from the raw k6 CSV files."""
    buckets = {}
    for path in raw_csv_gz:
        with gzip.open(path, "rt") as f:
            for row in csv.DictReader(f):
                if row["metric_name"] != "http_req_duration":
                    continue
                b = buckets.setdefault(int(float(row["timestamp"])), {"201": 0, "409": 0, "error": 0, "ms": []})
                b[row["status"] if row["status"] in ("201", "409") else "error"] += 1
                b["ms"].append(float(row["metric_value"]))
    with open(out_csv, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["sec", "ok", "sold_out", "errors", "p50_ms", "p99_ms"])
        for sec, b in sorted(buckets.items()):
            ms = sorted(b["ms"])
            w.writerow([sec - int(t0), b["201"], b["409"], b["error"],
                        round(ms[len(ms) // 2], 2), round(ms[min(len(ms) - 1, int(len(ms) * 0.99))], 2)])

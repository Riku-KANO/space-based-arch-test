"""Does the client's view agree with the database and the grid?"""
import uuid

from . import lifecycle
from .config import DEPLOYMENT
from .shell import log

PUMP_COUNTERS = ("pumpSent", "pumpAcked", "pumpFailed", "dupReplies", "indeterminate", "unacked", "noQuorum", "unavailable")


def consistency(cluster, system, k6, writer_before):
    rows = cluster.psql(system, "SELECT s.id, s.capacity, s.remaining, COALESCE(SUM(r.qty),0), COUNT(r.id) "
                                "FROM shows s LEFT JOIN reservations r ON r.show_id=s.id GROUP BY s.id ORDER BY s.id")
    shows = {}
    for line in rows.splitlines():
        i, cap, rem, sold, n = map(int, line.split("|"))
        shows[i] = {"cap": cap, "remaining": rem, "sold": sold, "rows": n}
    db_sold = sum(s["sold"] for s in shows.values())
    out = {"k6": k6, "db_sold_qty": db_sold, "db_rows": sum(s["rows"] for s in shows.values()),
           "capacity_total": sum(s["cap"] for s in shows.values()),
           "oversell_shows": sum(1 for s in shows.values() if s["sold"] > s["cap"]),
           "oversell_qty": sum(max(0, s["sold"] - s["cap"]) for s in shows.values()),
           "dup_ids": int(cluster.psql(system, "SELECT COUNT(*) - COUNT(DISTINCT id) FROM reservations"))}
    out.update(_row_lock_state(shows) if system == "A" else _grid_state(cluster, shows, db_sold, writer_before))
    # > 0: the client was told OK but the DB has no record. < 0: the DB has sales whose client never saw a 201 ("ghosts").
    out["lost_qty"] = k6["client_ok_qty"] - db_sold
    out["lost_qty_pos"], out["ghost_qty"] = max(0, out["lost_qty"]), max(0, -out["lost_qty"])
    small = shows and max(s["cap"] for s in shows.values()) < 100_000   # only then a run can sell everything
    out["sold_out_exact"] = all(s["sold"] == s["cap"] for s in shows.values()) if small else None
    return out


def _row_lock_state(shows):
    return {"db_remaining_mismatch": sum(1 for s in shows.values() if s["cap"] - s["remaining"] != s["sold"]),
            "negative_remaining": sum(1 for s in shows.values() if s["remaining"] < 0), "grid_sold_qty": None}


def _grid_state(cluster, shows, db_sold, writer_before):
    out = {}
    live = cluster.ready_pods("pu")
    try:
        g = cluster.http("GET", f"http://{live[0].ip}:8080/admin/grid", timeout=30)
        grid = {int(k): v for k, v in g["stock"].items()}
        out["grid_members"] = g.get("members")
        out["grid_counters"] = g.get("counters")
        out["grid_sold_qty"] = sum(shows[i]["cap"] - grid.get(i, shows[i]["cap"]) for i in shows)
        out["grid_vs_db_qty"] = out["grid_sold_qty"] - db_sold   # > 0: taken in the grid but never stored
        out["grid_missing_keys"] = sum(1 for i in shows if i not in grid)
        out["grid_negative"] = out["oversell_grid_shows"] = sum(1 for v in grid.values() if v < 0)
    except Exception as e:   # a run with a broken grid is a result too
        out["grid_error"] = repr(e)[:200]
    after = lifecycle.writer_stats(cluster)
    def delta(name):
        return after.get(name, 0) - writer_before.get(name, 0)
    out["duplicates"], out["writer_db_errors"], out["writer_malformed"] = delta("duplicates"), delta("dbErrors"), delta("malformed")
    out["kafka_events"] = delta("consumed")   # unlike the per-PU counters below, this survives PU crashes
    stats = [s for s in cluster.http_multi([f"http://{p.ip}:8080/admin/stats" for p in live]) if isinstance(s, dict)]
    out["pump"] = {k: sum(s.get(k, 0) for s in stats) for k in PUMP_COUNTERS}
    return out


def _write_rows(path, header, rows):
    with open(path, "w") as f:
        f.write(header + "\n")
        for line in rows.splitlines():
            f.write(line.replace("|", ",") + "\n")


def save_sales_per_second(cluster, system, run_dir, t0):
    _write_rows(f"{run_dir}/dbrows.csv", "sec,rows,qty", cluster.psql(system,
        f"SELECT floor(extract(epoch from created_at) - {t0:.3f})::int, COUNT(*), COALESCE(SUM(qty),0) FROM reservations GROUP BY 1 ORDER BY 1"))


def save_db_lag(cluster, run_dir, t0):
    """How far the database runs behind the sales (system B)."""
    lag = "extract(epoch from persisted_at - created_at)"
    _write_rows(f"{run_dir}/lag.csv", "sec,rows,max_lag_ms,avg_lag_ms", cluster.psql("B",
        f"SELECT floor(extract(epoch from created_at) - {t0:.3f})::int, COUNT(*), round(max({lag})*1000)::bigint, round(avg({lag})*1000)::bigint "
        "FROM reservations GROUP BY 1 ORDER BY 1"))
    # persisted rows per second, for the backlog chart: backlog(t) = created(<=t) - persisted(<=t)
    _write_rows(f"{run_dir}/persist.csv", "sec,persisted", cluster.psql("B",
        f"SELECT floor(extract(epoch from persisted_at) - {t0:.3f})::int, COUNT(*) FROM reservations GROUP BY 1 ORDER BY 1"))
    agg = cluster.psql("B", f"SELECT round(max({lag})*1000), round(percentile_cont(0.5) within group (order by {lag})::numeric*1000), "
                            f"round(percentile_cont(0.99) within group (order by {lag})::numeric*1000) FROM reservations")
    mx, p50, p99 = (float(x) if x else 0 for x in agg.split("|"))
    return {"max_ms": mx, "p50_ms": p50, "p99_ms": p99}


def dedup(cluster, system):
    """The same requestId sent 3 times, also to different pods: one row in the DB, seats taken once."""
    lifecycle.scale(cluster, system, 3 if system == "B" else 2)
    lifecycle.reset(cluster, system, "spike")
    order = {"requestId": str(uuid.uuid4()), "showId": 1, "userId": 7, "qty": 2}
    live = cluster.ready_pods(DEPLOYMENT[system])
    answers = [cluster.post_json(base + "/reservations", order) for base in [cluster.app_url[system]] + [f"http://{p.ip}:8080" for p in live[:2]]]
    if system == "B":
        lifecycle.wait_writer_idle(cluster, timeout=60)
        left = cluster.http("GET", f"http://{live[0].ip}:8080/admin/grid", timeout=30)["stock"]["1"]
    else:
        left = int(cluster.psql(system, "SELECT remaining FROM shows WHERE id=1"))
    rows = int(cluster.psql(system, f"SELECT COUNT(*) FROM reservations WHERE id='{order['requestId']}'"))
    replays = sum(1 for _, body in answers if (body or {}).get("replay"))
    ok = rows == 1 and left == 2998 and replays == 2 and all(status == 201 for status, _ in answers)
    log(f"  dedup {system}: answers={[a[0] for a in answers]} replays={replays} db_rows={rows} remaining={left} -> {'OK' if ok else 'NG'}")
    return ok

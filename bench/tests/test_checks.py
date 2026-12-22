"""The checks have to notice what they are there for. The cluster is a fake with fixed answers."""
from types import SimpleNamespace

from sbabench import checks

K6 = {"client_ok_qty": 30}


class Cluster:
    writer_url = "http://writer"

    def __init__(self, shows, grid=None, writer=None, dup_ids=0):
        self.shows, self.grid, self.writer, self.dup_ids = shows, grid, writer or {}, dup_ids

    def psql(self, system, sql, check=True):
        return str(self.dup_ids) if "DISTINCT" in sql else "\n".join("|".join(map(str, row)) for row in self.shows)

    def ready_pods(self, app, ns=None):
        return [SimpleNamespace(name="pu-1", ip="10.0.0.1")]

    def http(self, method, url, timeout=10):
        if url.startswith(self.writer_url):
            return self.writer
        if self.grid is None:
            raise OSError("no answer")
        return {"stock": self.grid, "members": 1}

    def http_multi(self, urls, timeout=5):
        return [{"pumpSent": 3, "unacked": 1}, None]


#        id, capacity, remaining, sold qty, rows
SHOWS = [(1, 100, 100, 20, 9), (2, 100, 100, 10, 5)]


def test_all_agree():
    r = checks.consistency(Cluster(SHOWS, {"1": 80, "2": 90}), "B", K6, {})
    assert (r["oversell_qty"], r["lost_qty"], r["ghost_qty"], r["grid_vs_db_qty"], r["grid_missing_keys"]) == (0, 0, 0, 0, 0)
    assert r["pump"]["unacked"] == 1


def test_lost_sale():
    r = checks.consistency(Cluster([(1, 100, 100, 20, 9), (2, 100, 100, 6, 4)], {"1": 80, "2": 90}), "B", K6, {})
    assert (r["lost_qty_pos"], r["ghost_qty"], r["grid_vs_db_qty"]) == (4, 0, 4)


def test_ghost_sale_in_a():
    r = checks.consistency(Cluster([(1, 100, 65, 35, 20)]), "A", K6, {})
    assert (r["lost_qty_pos"], r["ghost_qty"], r["db_remaining_mismatch"]) == (0, 5, 0)


def test_oversell_and_double_rows():
    r = checks.consistency(Cluster([(1, 25, 25, 30, 9)], {"1": -5}, dup_ids=2), "B", K6, {})
    assert (r["oversell_shows"], r["oversell_qty"], r["grid_negative"], r["dup_ids"]) == (1, 5, 1, 2)


def test_sold_out_exactly():
    assert checks.consistency(Cluster([(1, 30, 0, 30, 9)]), "A", K6, {})["sold_out_exact"] is True
    assert checks.consistency(Cluster([(1, 30, 1, 29, 9)]), "A", K6, {})["sold_out_exact"] is False


def test_lost_partition_and_dead_grid():
    assert checks.consistency(Cluster(SHOWS, {"1": 80}), "B", K6, {})["grid_missing_keys"] == 1
    assert "no answer" in checks.consistency(Cluster(SHOWS), "B", K6, {})["grid_error"]


def test_writer_counters_are_those_of_this_run():
    r = checks.consistency(Cluster(SHOWS, {"1": 80, "2": 90}, {"consumed": 50, "duplicates": 7}), "B", K6, {"consumed": 36, "duplicates": 5})
    assert (r["kafka_events"], r["duplicates"]) == (14, 2)

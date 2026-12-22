#!/usr/bin/env python3
"""Correctness checks against the Docker Compose stack (compose.yaml). Needs only Docker and Python 3.9+.

    python3 e2e/verify.py                    the quick set: api sellout kill   (about a minute)
    python3 e2e/verify.py partition stop     chosen scenarios
    python3 e2e/verify.py all                everything                        (about two minutes)

Every order the clients send is recorded with its request id and compared, one by one, with the rows in PostgreSQL and
the seats in the grid. This checks correctness, not speed. What each scenario proves: docs/known-issues.md.
"""
import http.client
import json
import os
import random
import subprocess
import sys
import threading
import time
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PORT = {"A": int(os.environ.get("PORT_A", "28080")), "B": int(os.environ.get("PORT_B", "28081"))}
DB = {"A": "sba_a", "B": "sba_b"}
PUS = 3


def log(msg):
    print(f"{time.strftime('%H:%M:%S')}   {msg}", flush=True)


# ---------------------------------------------------------------- the stack
def run(*cmd, check=True):
    p = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    if check and p.returncode:
        raise RuntimeError(f"{' '.join(cmd)}\n{p.stderr[-1500:]}")
    return p.stdout.strip()


def compose(*args, **kw):
    return run("docker", "compose", *args, **kw)


def psql(system, sql):
    out = compose("exec", "-T", "pg", "psql", "-U", "bench", "-d", DB[system], "-Atq", "-v", "ON_ERROR_STOP=1", "-c", sql)
    return [line.split("|") for line in out.splitlines()]


class Client:
    """One keep-alive connection. (A new connection per order would use up the local ports within seconds.)"""

    def __init__(self, port, timeout=5.0):
        self.conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)

    def request(self, method, path, body=None):
        """(status, parsed JSON or text); status 0 when there was no answer."""
        try:
            self.conn.request(method, path, body=json.dumps(body) if body is not None else None)
            r = self.conn.getresponse()
            text = r.read().decode()
            return r.status, json.loads(text) if text[:1] in ("{", "[") else text
        except (OSError, http.client.HTTPException, ValueError):
            self.conn.close()   # the next request reconnects
            return 0, None


def request(port, method, path, body=None, timeout=5.0):
    client = Client(port, timeout)
    try:
        return client.request(method, path, body)
    finally:
        client.conn.close()


def containers(service, running_only=True):
    """[(container name, published port)]"""
    out = compose("ps", service, "--format", "json", *([] if running_only else ["-a"]))
    rows = [json.loads(line) for line in out.splitlines()]
    return sorted((r["Name"], next((p["PublishedPort"] for p in r["Publishers"] or [] if p["PublishedPort"]), None)) for r in rows)


def wait_for(what, condition, timeout=90, every=0.5):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if condition():
            return time.time() - t0
        time.sleep(every)
    raise RuntimeError(f"timed out after {timeout} s waiting for {what}")


def pus_ready(n=PUS):
    ports = [port for _, port in containers("pu")]
    return len(ports) == n and all(request(p, "GET", "/health", timeout=2)[0] == 200
                                   and request(p, "GET", "/admin/stats", timeout=2)[1]["members"] == n for p in ports)


def writer_lag():
    out = compose("exec", "-T", "redpanda", "rpk", "group", "describe", "writer", check=False)
    totals = [line.split()[-1] for line in out.splitlines() if line.startswith("TOTAL-LAG")]
    return int(totals[0]) if totals and totals[0].isdigit() else None


def settle():
    """Until the pump is empty: the database then holds everything it will ever get."""
    wait_for("the writer to catch up", lambda: writer_lag() == 0 and not time.sleep(1) and writer_lag() == 0, timeout=120)


def reset(system, shows, seats):
    if system == "B":
        wait_for(f"{PUS} PUs", pus_ready)
        settle()
    psql(system, f"TRUNCATE reservations; TRUNCATE shows; INSERT INTO shows SELECT g, {seats}, {seats} FROM generate_series(1,{shows}) g")
    if system == "B":
        port = containers("pu")[0][1]
        status, body = request(port, "POST", "/admin/reload", timeout=70)
        if status != 200:
            raise RuntimeError(f"reload failed: {status} {body}")
        for _, p in containers("pu"):
            request(p, "POST", "/admin/resetstats")


# ---------------------------------------------------------------- clients
class Order:
    def __init__(self, shows):
        self.id, self.show, self.qty = str(uuid.uuid4()), random.randint(1, shows), random.randint(1, 4)
        self.answer, self.attempts, self.errors = None, 0, []


class Load:
    """Clients that send orders at a steady total rate and repeat an unanswered order, with the same id, for up to `patience` s."""

    def __init__(self, system, shows, rate=150, threads=24, patience=30.0):
        self.system, self.shows, self.patience = system, shows, patience
        self.orders, self.lock, self.stop_flag = [], threading.Lock(), threading.Event()
        self.refused_in_a_row = 0
        self.interval, self.next_at = 1.0 / rate, time.time()
        self.t0 = time.time()
        self.threads = [threading.Thread(target=self._client, daemon=True) for _ in range(threads)]
        for t in self.threads:
            t.start()

    def _client(self):
        client = Client(PORT[self.system])
        while not self.stop_flag.is_set():
            with self.lock:
                self.next_at = max(self.next_at + self.interval, time.time() - 0.5)
                wait = self.next_at - time.time()
            if wait > 0:
                time.sleep(wait)
            order = Order(self.shows)
            with self.lock:
                self.orders.append(order)
            self._send(client, order)
        client.conn.close()

    def _send(self, client, order):
        body = {"requestId": order.id, "showId": order.show, "userId": 1, "qty": order.qty}
        give_up = time.time() + self.patience
        while True:
            order.attempts += 1
            status, answer = client.request("POST", "/reservations", body)
            if status in (201, 409):
                order.answer = status
                with self.lock:
                    self.refused_in_a_row = self.refused_in_a_row + 1 if status == 409 else 0
                return
            order.errors.append(answer.get("error", "?") if isinstance(answer, dict) else f"http {status}" if status else "no answer")
            if time.time() > give_up:
                return
            time.sleep(0.3)

    def run_until(self, second):
        time.sleep(max(0.0, self.t0 + second - time.time()))

    def finish(self):
        self.stop_flag.set()
        for t in self.threads:
            t.join(self.patience + 10)
        return self


# ---------------------------------------------------------------- comparison
class Report:
    def __init__(self):
        self.failed = 0

    def check(self, name, ok, detail=""):
        self.failed += not ok
        print(f"           {'ok  ' if ok else 'FAIL'} {name}{': ' + str(detail) if detail != '' else ''}", flush=True)


def compare(report, load, grid_exact=True):
    """Client view vs database vs grid, order by order."""
    s = load.system
    if s == "B":
        settle()
    orders = {o.id: o for o in load.orders}
    rows = {r[0]: (int(r[1]), int(r[2])) for r in psql(s, "SELECT id, show_id, qty FROM reservations")}
    shows = {int(i): (int(cap), int(rem)) for i, cap, rem in psql(s, "SELECT id, capacity, remaining FROM shows")}
    sold = {i: sum(q for sh, q in rows.values() if sh == i) for i in shows}
    confirmed = [o for o in orders.values() if o.answer == 201]
    retried = sum(1 for o in orders.values() if o.attempts > 1)
    unanswered = [o for o in orders.values() if o.answer is None]
    log(f"{s}: {len(orders)} orders, {len(confirmed)} confirmed, {retried} needed a retry, {len(unanswered)} never answered")

    lost = [o for o in confirmed if o.id not in rows]
    report.check(f"{s}: every confirmed sale is in the database", not lost, f"{len(lost)} orders / {sum(o.qty for o in lost)} seats missing" if lost else "")
    over = {i: sold[i] - shows[i][0] for i in shows if sold[i] > shows[i][0]}
    report.check(f"{s}: no show is oversold", not over, over or "")
    refused = [i for i in rows if i in orders and orders[i].answer == 409]
    report.check(f"{s}: no refused order was sold", not refused, len(refused) or "")
    ghosts = [i for i in rows if i in orders and orders[i].answer is None]
    if ghosts:
        log(f"{s}: {len(ghosts)} sales in the database whose client gave up without an answer")
    if s == "A":
        wrong = [i for i, (cap, rem) in shows.items() if cap - rem != sold[i]]
        report.check("A: remaining = capacity - sold", not wrong, wrong or "")
        return
    status, body = request(containers("pu")[0][1], "GET", "/admin/grid", timeout=30)
    if status != 200:
        report.check("B: grid can be read", False, status)
        return
    stock = {int(k): v for k, v in body["stock"].items()}
    missing = [i for i in shows if i not in stock]
    report.check("B: every show is in the grid", not missing, missing or "")
    diff = {i: (shows[i][0] - stock[i]) - sold[i] for i in stock if i in shows}
    free_twice = {i: d for i, d in diff.items() if d < 0}
    report.check("B: the grid offers no seat that is already sold", not free_twice, free_twice or "")
    leaked = sum(d for d in diff.values() if d > 0)
    if grid_exact:
        report.check("B: the grid holds back no unsold seats", leaked == 0, f"{leaked} seats" if leaked else "")
    elif leaked:
        log(f"B: {leaked} seats are blocked in the grid without a sale (safe side; POST /admin/reload frees them)")


# ---------------------------------------------------------------- scenarios
def api(report):
    """The HTTP contract, and one sale per request id even when the retry reaches another instance."""
    for s in "AB":
        reset(s, shows=2, seats=10)
        order = {"requestId": str(uuid.uuid4()), "showId": 1, "userId": 7, "qty": 2}
        answers = [request(PORT[s], "POST", "/reservations", order) for _ in range(3)]
        report.check(f"{s}: three sends of one order", [a[0] for a in answers] == [201] * 3 and [bool(a[1].get("replay")) for a in answers] == [False, True, True],
                     [a[0] for a in answers])
        expect = {"sold out": (409, {**order, "requestId": str(uuid.uuid4()), "showId": 2, "qty": 4}, 2),
                  "unknown show": (404, {**order, "requestId": str(uuid.uuid4()), "showId": 999}, 0),
                  "bad quantity": (400, {**order, "requestId": str(uuid.uuid4()), "qty": 5}, 0),
                  "id of another order": (422, {**order, "qty": 1}, 0)}
        for name, (want, body, before) in expect.items():
            for _ in range(before):
                request(PORT[s], "POST", "/reservations", {**body, "requestId": str(uuid.uuid4())})
            got = request(PORT[s], "POST", "/reservations", body)[0]
            report.check(f"{s}: {name} -> {want}", got == want, got if got != want else "")
        report.check(f"{s}: GET /shows/1", request(PORT[s], "GET", "/shows/1")[1].get("remaining") == 8)
        if s == "B":
            settle()
            report.check("B: /admin is not reachable through the router", request(PORT[s], "GET", "/admin/stats")[0] == 404)
        rows = psql(s, f"SELECT count(*) FROM reservations WHERE id='{order['requestId']}'")
        report.check(f"{s}: one row in the database", rows == [["1"]], rows if rows != [["1"]] else "")


def sellout(report):
    """Many buyers, few seats: every show ends exactly full."""
    for s in "AB":
        reset(s, shows=5, seats=200)
        load = Load(s, shows=5, rate=5000, threads=48)
        wait_for("all shows to sell out", lambda: load.refused_in_a_row > 200, timeout=30, every=0.1)
        compare(report, load.finish())
        left = psql(s, "SELECT sum(capacity) - (SELECT sum(qty) FROM reservations) FROM shows")
        report.check(f"{s}: sold to the last seat", left == [["0"]], f"{left[0][0]} left" if left != [["0"]] else "")


def kill(report):
    """kill -9 one PU under load, then start it again."""
    reset("B", shows=20, seats=1_000_000)
    load = Load("B", shows=20)
    load.run_until(3)
    victim = containers("pu")[0][0]
    log(f"B: kill -9 {victim}")
    run("docker", "kill", "-s", "KILL", victim)
    load.run_until(12)
    run("docker", "start", victim)
    log(f"B: three members again after {wait_for('the PU to rejoin', pus_ready):.0f} s")
    load.run_until(20)
    compare(report, load.finish())


def stop(report):
    """SIGTERM (rolling update, node drain): no client may notice more than a retry."""
    reset("B", shows=20, seats=1_000_000)
    load = Load("B", shows=20)
    load.run_until(3)
    victim = containers("pu")[0][0]
    t0 = time.time()
    run("docker", "stop", "-t", "60", victim)
    log(f"B: {victim} stopped gracefully in {time.time() - t0:.0f} s")
    load.run_until(12)
    run("docker", "start", victim)
    wait_for("the PU to rejoin", pus_ready)
    compare(report, load.finish())
    errors = [e for o in load.orders for e in o.errors]
    log(f"B: failed attempts during the stop: {len(errors)} {sorted(set(errors))}")


def partition(report):
    """Cut one PU off from the other two while clients still reach all three. Shows sell out during the split."""
    reset("B", shows=6, seats=700)
    network, alias = "sba-ticket_grid", "pu-grid"
    victim = containers("pu")[0][0]
    ip = run("docker", "inspect", "-f", "{{(index .NetworkSettings.Networks \"" + network + "\").IPAddress}}", victim)
    load = Load("B", shows=6)
    load.run_until(3)
    run("docker", "network", "disconnect", network, victim)
    log(f"B: {victim} is cut off")
    load.run_until(28)
    # Asked from inside: the published port may itself be routed over the network that was just cut.
    stats = run("docker", "exec", victim, "curl", "-s", "-m", "5", "http://127.0.0.1:8080/admin/stats", check=False)
    alone = json.loads(stats) if stats else None
    run("docker", "network", "connect", "--alias", alias, "--ip", ip, network, victim)
    log("B: network healed")
    load.run_until(30)
    load.finish()
    log(f"B: three members again after {wait_for('the cluster to merge', pus_ready):.0f} s")
    report.check("B: the lone member refused to sell", bool(alone) and alone["members"] == 1 and alone.get("noQuorum", 0) > 0,
                 {k: alone[k] for k in ("members", "noQuorum") if k in alone} if alone else "no answer")
    # The merge keeps the lower count. Seats the lone member took without confirming them may stay blocked.
    compare(report, load, grid_exact=False)


def dbstop(report):
    """Stop PostgreSQL for 10 s. B keeps selling; A stops, and must not commit orders afterwards that it had refused."""
    for s in "AB":
        reset(s, shows=20, seats=1_000_000)
    loads = {"A": Load("A", shows=20, patience=0), "B": Load("B", shows=20)}
    loads["B"].run_until(3)
    before = len(loads["B"].orders)
    compose("stop", "-t", "2", "pg")
    log("PostgreSQL stopped")
    loads["B"].run_until(13)
    during = [o for o in list(loads["B"].orders)[before:]]
    confirmed = sum(1 for o in during if o.answer == 201 and o.attempts == 1)
    compose("start", "pg")
    log("PostgreSQL started")
    loads["B"].run_until(20)
    for load in loads.values():
        load.finish()
    report.check("B: kept selling without the database", confirmed > 0.95 * len(during), f"{confirmed} of {len(during)} orders at the first attempt")
    for s in "AB":
        compare(report, loads[s])
    a = loads["A"]
    rows = {r[0] for r in psql("A", "SELECT id FROM reservations")}
    ghosts = [o for o in a.orders if o.answer is None and o.id in rows]
    report.check("A: no order was sold after its client had been turned away", not ghosts, f"{len(ghosts)} ghost sales" if ghosts else "")


SCENARIOS = {f.__name__: f for f in (api, sellout, kill, stop, partition, dbstop)}
QUICK = ["api", "sellout", "kill"]


def main(names):
    names = QUICK if not names else list(SCENARIOS) if names == ["all"] else names
    unknown = [n for n in names if n not in SCENARIOS]
    if unknown:
        sys.exit(f"unknown scenario: {', '.join(unknown)}\n{__doc__}\nscenarios: {', '.join(SCENARIOS)}")
    report = Report()
    wait_for("the stack (start it with: docker compose up -d --build)", pus_ready, timeout=90)
    for name in names:
        print(f"\n== {name}: {SCENARIOS[name].__doc__}", flush=True)
        try:
            SCENARIOS[name](report)
        except RuntimeError as e:
            report.check(name, False, e)
    print(f"\n{'FAILED: ' + str(report.failed) + ' checks' if report.failed else 'all checks passed'}")
    return 1 if report.failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

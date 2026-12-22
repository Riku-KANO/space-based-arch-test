import os
import subprocess
import time

# Errors of the connection to the API server, not of the command. Seen on GKE when a node goes away.
TRANSIENT = ("No agent available", "unable to upgrade connection", "error dialing backend", "connection reset", "i/o timeout", "TLS handshake timeout")


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def sh(cmd, check=True, timeout=600, binary=False, env=None, stdin=None, retries=0):
    """Run a command and return its stdout. `retries` repeats it after transient connection errors and timeouts."""
    for attempt in range(retries + 1):
        last = attempt == retries
        try:
            p = subprocess.run(cmd, shell=isinstance(cmd, str), env={**os.environ, **(env or {})}, capture_output=True,
                               input=stdin.encode() if stdin is not None else None, timeout=timeout)
        except subprocess.TimeoutExpired:
            if last:
                raise
        else:
            err = p.stderr.decode(errors="replace")
            if p.returncode == 0 or last or not any(t in err for t in TRANSIENT):
                break
        time.sleep(2 + 2 * attempt)
    if check and p.returncode != 0:
        raise RuntimeError(f"cmd failed: {cmd}\n{err[-2000:]}")
    return p.stdout if binary else p.stdout.decode(errors="replace")

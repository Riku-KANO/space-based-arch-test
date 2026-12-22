"""Access to a cluster that runs deploy/k8s."""
import json
import os
import re
import subprocess
import urllib.error
import urllib.request
from collections import namedtuple

from .config import DATABASE, NAMESPACE
from .shell import sh

Pod = namedtuple("Pod", "name ip uid ready node")


def parse(text):
    """JSON if it looks like JSON, else the text."""
    text = text.strip()
    if text[:1] in ("{", "["):
        try:
            return json.loads(text)
        except ValueError:
            pass
    return text


class Cluster:
    retries = 0
    context = None
    env = {}

    def kubectl_argv(self, *args, ns=NAMESPACE):
        return ["kubectl", *(["--context", self.context] if self.context else []), "-n", ns, *args]

    def kubectl(self, *args, ns=NAMESPACE, **kw):
        return sh(self.kubectl_argv(*args, ns=ns), env=self.env, retries=self.retries, **kw)

    def spawn(self, *args):
        """Start a kubectl command and do not wait for it."""
        subprocess.Popen(self.kubectl_argv(*args), env={**os.environ, **self.env}, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def pods(self, app, ns=NAMESPACE):
        out = json.loads(self.kubectl("get", "pods", "-l", f"app={app}", "-o", "json", ns=ns))
        def ready(p):
            states = p["status"].get("containerStatuses", [])
            return bool(states) and all(c.get("ready") for c in states) and p["metadata"].get("deletionTimestamp") is None
        return [Pod(p["metadata"]["name"], p["status"].get("podIP"), p["metadata"]["uid"], ready(p), p["spec"].get("nodeName")) for p in out["items"]]

    def ready_pods(self, app, ns=NAMESPACE):
        return [p for p in self.pods(app, ns) if p.ready]

    def psql(self, system, sql, check=True):
        raise NotImplementedError

    def http(self, method, url, timeout=10):
        """Parsed answer of a 2xx response; raises otherwise."""
        raise NotImplementedError

    def http_multi(self, urls, timeout=5):
        """GET each url; None for the ones that did not answer."""
        raise NotImplementedError

    def post_json(self, url, body, timeout=10):
        """(status, parsed answer)"""
        raise NotImplementedError


class HostCluster(Cluster):
    """A single-node cluster (k3s) whose host runs this script: NodePorts, pod IPs and cgroup files are at hand."""

    def __init__(self):
        self.host = os.environ.get("SBA_HOST", "172.30.0.2")
        self.context = os.environ.get("KUBE_CONTEXT")
        self.app_url = {"A": f"http://{self.host}:30080", "B": f"http://{self.host}:30081"}
        self.writer_url = f"http://{self.host}:30082"
        box = "/workspace/k8s-research/kubeconfig-k3s.yaml"   # the machine of the first study
        self.env = {"PGPASSWORD": "bench", **({"KUBECONFIG": box} if "KUBECONFIG" not in os.environ and os.path.exists(box) else {})}

    def psql(self, system, sql, check=True):
        cmd = ["psql", "-h", self.host, "-p", "30432", "-U", "bench", "-At", "-q", "-d", DATABASE[system], "-c", sql]
        return sh(cmd, check=check, timeout=120, env=self.env).strip()

    def http(self, method, url, timeout=10):
        req = urllib.request.Request(url, method=method, data=b"" if method == "POST" else None)
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return parse(r.read().decode())

    def http_multi(self, urls, timeout=5):
        def get(url):
            try:
                return self.http("GET", url, timeout)
            except (OSError, ValueError):
                return None
        return [get(u) for u in urls]

    def post_json(self, url, body, timeout=10):
        req = urllib.request.Request(url, method="POST", data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, parse(r.read().decode())
        except urllib.error.HTTPError as e:
            return e.code, parse(e.read().decode())


class ExecCluster(Cluster):
    """Any other cluster (GKE, kind). Everything goes through `kubectl exec`; nothing has to be exposed."""
    retries = 5

    def __init__(self, context, http_app):
        self.context = context
        self.http_app = http_app   # the pods that have wget
        self._http_pod = None
        self.app_url = {"A": f"http://router.{NAMESPACE}.svc.cluster.local:8081", "B": f"http://router.{NAMESPACE}.svc.cluster.local:8080"}
        self.writer_url = f"http://writer.{NAMESPACE}.svc.cluster.local:8081"

    @property
    def http_pod(self):
        if not self._http_pod:
            self._http_pod = self.ready_pods(self.http_app)[0].name
        return self._http_pod

    def psql(self, system, sql, check=True):
        return self.kubectl("exec", "deploy/pg", "--", "psql", "-U", "bench", "-At", "-q", "-d", DATABASE[system], "-c", sql, check=check, timeout=300).strip()

    def http(self, method, url, timeout=10):
        data = ["--post-data="] if method == "POST" else []
        return parse(self.kubectl("exec", self.http_pod, "--", "wget", "-q", "-O-", "-T", str(timeout), *data, url, timeout=timeout + 30))

    def http_multi(self, urls, timeout=5):
        script = "; ".join(f"wget -q -O- -T {timeout} '{u}' || echo ERR; echo; echo '@@@'" for u in urls)
        out = self.kubectl("exec", self.http_pod, "--", "sh", "-c", script, timeout=60 + timeout * len(urls))
        parts = [x.strip() for x in out.split("@@@")][:len(urls)]
        return [parse(x) if x and x != "ERR" else None for x in parts]

    def post_json(self, url, body, timeout=10):
        script = f"wget -O- -T {timeout} --header 'Content-Type: application/json' --post-data '{json.dumps(body)}' '{url}' 2>&1"
        out = self.kubectl("exec", self.http_pod, "--", "sh", "-c", script, check=False, timeout=timeout + 30)
        failed = re.search(r"HTTP/1\.\d (\d{3})", out)
        answer = re.search(r"^\{.*\}", out, re.M)
        return int(failed.group(1)) if failed else 201, parse(answer.group(0)) if answer else None


def connect(target):
    if target == "k3s":
        return HostCluster()
    if target == "kind":
        return ExecCluster(os.environ.get("KUBE_CONTEXT", "kind-sba"), http_app="k6")
    context = os.environ.get("KUBE_CONTEXT") or sh(["kubectl", "config", "current-context"]).strip()
    if not os.environ.get("KUBE_CONTEXT") and not context.endswith("_sba-gke"):
        raise SystemExit(f"the current kubectl context is '{context}', not an sba-gke cluster. Switch to it, or set KUBE_CONTEXT.")
    return ExecCluster(context, http_app="artifact")

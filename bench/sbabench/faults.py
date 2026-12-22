"""Things that go wrong during a run. A fault is called as fault(ctx) at its time; it records what it did with ctx.event()."""
import json
import os
import time

from . import lifecycle
from .config import DEPLOYMENT, NAMESPACE
from .shell import log, sh


def kill_instance(ctx):
    """kill -9 one JVM. Needs to run on the cluster's host, with sudo."""
    victim = ctx.cluster.ready_pods(DEPLOYMENT[ctx.system])[-1].name
    pid = sh(f"pgrep -f 'sba.pod={victim}' | head -n 1").strip()
    if not pid:
        raise RuntimeError(f"no process found for {victim}")
    sh(["sudo", "kill", "-9", pid])
    ctx.event(f"kill -9 {victim}")


def stop_postgres(ctx):
    lifecycle.set_replicas(ctx.cluster, "pg", 0)
    ctx.event("pg scaled to 0")


def start_postgres(ctx):
    lifecycle.set_replicas(ctx.cluster, "pg", 1)
    ctx.event("pg scaled to 1")
    ctx.cluster.kubectl("wait", "--for=condition=Ready", "pod", "-l", "app=pg", "--timeout=180s", check=False)
    ctx.event("pg ready")


# ---------------------------------------------------------------- node crash (GKE)
def _movable_system_pods(cluster):
    """{node: kube-system pods not owned by a DaemonSet or the node itself}"""
    by_node = {}
    for p in json.loads(cluster.kubectl("get", "pods", "-o", "json", ns="kube-system", timeout=60))["items"]:
        owners = {o.get("kind") for o in p["metadata"].get("ownerReferences", [])}
        node = p["spec"].get("nodeName")
        if node and not owners & {"DaemonSet", "Node"}:
            by_node.setdefault(node, []).append(p["metadata"]["name"])
    return by_node


def prepare_node_crash(cluster, system):
    """Choose a victim node and move the cluster's own pods off it: losing konnectivity-agent would cut off kubectl too."""
    system_pods = _movable_system_pods(cluster)
    def cost(pod):
        names = system_pods.get(pod.node, [])
        return sum("konnectivity-agent" in n for n in names), len(names), pod.name
    victim = min(cluster.ready_pods(DEPLOYMENT[system]), key=cost)
    node, before = victim.node, system_pods.get(victim.node, [])
    log(f"  crash victim {victim.name} on {node}; kube-system pods to move: {before}")
    cluster.kubectl("cordon", node, check=False, ns="default")
    for name in before:
        cluster.kubectl("delete", "pod", name, "--wait=true", "--timeout=120s", check=False, ns="kube-system", timeout=180)
    if before:
        cluster.kubectl("rollout", "status", "deploy/konnectivity-agent", "--timeout=180s", check=False, ns="kube-system", timeout=200)
    after = _movable_system_pods(cluster).get(node, [])
    crash_pod = "crash-" + node[-6:]
    cluster.kubectl("delete", "pod", crash_pod, "--ignore-not-found", "--wait=true", check=False)
    cluster.kubectl("apply", "-f", "-", stdin=json.dumps({
        "apiVersion": "v1", "kind": "Pod", "metadata": {"name": crash_pod, "namespace": NAMESPACE, "labels": {"app": "crash"}},
        "spec": {"nodeName": node, "hostPID": True, "restartPolicy": "Never", "tolerations": [{"operator": "Exists"}],
                 "containers": [{"name": "c", "image": "mirror.gcr.io/library/busybox:1.37", "command": ["sleep", "3600"],
                                 "securityContext": {"privileged": True}}]}}))
    cluster.kubectl("wait", "--for=condition=Ready", f"pod/{crash_pod}", "--timeout=120s")
    k6_nodes = sorted({p.node for p in cluster.pods("k6")})
    return {"victim": victim.name, "node": node, "crash_pod": crash_pod, "ks_pods_before": before, "ks_pods_after": after,
            "k6_nodes": k6_nodes, "victim_is_k6_node": node in k6_nodes}


def crash_node(ctx):
    ctx.cluster.spawn("exec", ctx.prepared["crash_pod"], "--", "sh", "-c", "echo b > /proc/sysrq-trigger")
    ctx.event(f"node hard reboot (sysrq b) {ctx.prepared['node']} hosting {ctx.prepared['victim']}")


def clean_up_node_crash(cluster):
    cluster.kubectl("delete", "pod", "-l", "app=crash", "--wait=false", check=False)
    cluster.kubectl("uncordon", "-l", "role=pu", check=False, ns="default")


# ---------------------------------------------------------------- network partition
NET_SIDECAR = {"name": "net", "image": "mirror.gcr.io/nicolaka/netshoot:latest", "command": ["sleep", "infinity"],
               "securityContext": {"capabilities": {"add": ["NET_ADMIN"]}}, "resources": {"requests": {"cpu": "10m", "memory": "32Mi"}}}


def set_partition_sidecar(cluster, on):
    """Add or remove the container that can change the iptables rules of a PU pod."""
    container = NET_SIDECAR if on else {"name": "net", "$patch": "delete"}
    lifecycle.set_replicas(cluster, "pu", 0)
    cluster.kubectl("patch", "deploy/pu", "--type=strategic", "-p", json.dumps({"spec": {"template": {"spec": {"containers": [container]}}}}))


def partition(hold_s):
    """Drop all packets between two groups of PUs for hold_s seconds. PART_MINORITY=1 makes it 1 | 3 instead of 2 | 2."""
    def fault(ctx):
        live = sorted(ctx.cluster.ready_pods("pu"))
        cut = int(os.environ.get("PART_MINORITY", len(live) // 2))
        groups = live[:cut], live[cut:]
        for mine, others in (groups, groups[::-1]):
            rules = "; ".join(f"iptables -I INPUT -s {o.ip} -j DROP; iptables -I OUTPUT -d {o.ip} -j DROP" for o in others)
            script = f"nohup sh -c '{rules}; sleep {hold_s}; iptables -F INPUT; iptables -F OUTPUT' >/tmp/part.log 2>&1 &"
            for p in mine:
                ctx.cluster.spawn("exec", p.name, "-c", "net", "--", "sh", "-c", script)
        ctx.event(f"partition {[p.name for p in groups[0]]} | {[p.name for p in groups[1]]} for {hold_s}s")
        ctx.event("partition healed (scheduled iptables -F)", after=hold_s)
    return fault


def watch_members(ctx, until):
    """Every 2 s, the cluster size each PU sees: the evidence of a split and a merge."""
    while ctx.elapsed() < until:
        try:
            live = sorted(ctx.cluster.ready_pods("pu"))
            stats = ctx.cluster.http_multi([f"http://{p.ip}:8080/admin/stats" for p in live], timeout=2)
            ctx.event("members", members={p.name[-5:]: s.get("members") if isinstance(s, dict) else None for p, s in zip(live, stats)})
        except Exception as e:
            log("  member check failed", repr(e)[:120])
        time.sleep(2)

#!/usr/bin/env python3
"""Summarise a JFR file: CPU samples by thread group, top self frames, and inclusive package share."""
import collections, os, re, shutil, subprocess, sys
if len(sys.argv) != 2: sys.exit("usage: jfr-top.py <recording.jfr>")
JFR = shutil.which("jfr") or os.path.join(os.environ.get("JAVA_HOME", ""), "bin", "jfr")
txt = subprocess.run([JFR, "print", "--events", "jdk.ExecutionSample", sys.argv[1]], capture_output=True, text=True).stdout
samples = txt.split("jdk.ExecutionSample")[1:]
thr, top, inc = collections.Counter(), collections.Counter(), collections.Counter()
for s in samples:
    m = re.search(r'sampledThread = "([^"]*)"', s)
    thr[re.sub(r"\d+", "N", re.sub(r"hz\.[a-z_]+\.", "hz.", m.group(1) if m else "?"))] += 1
    fr = re.findall(r"^\s+([\w$.<>]+)\(", s, re.M)
    if fr: top[fr[0]] += 1
    seen = set()
    for f in fr:
        for k in ["com.hazelcast.map", "com.hazelcast.spi", "com.hazelcast.internal.serialization", "com.hazelcast.internal.server", "com.hazelcast.internal.networking",
                  "com.hazelcast", "org.apache.kafka", "io.netty", "io.ktor", "kotlinx.coroutines", "com.fasterxml", "java.util.UUID", "sun.nio", "jdk.internal.misc.Unsafe.park"]:
            if f.startswith(k) and k not in seen: seen.add(k); inc[k] += 1
n = len(samples)
print("samples", n)
print("threads:", [(k, f"{v/n*100:.0f}%") for k, v in thr.most_common(10)])
print("inclusive:", [(k, f"{v/n*100:.0f}%") for k, v in inc.most_common()])
print("top self:", [(k.split(".")[-2] + "." + k.split(".")[-1], v) for k, v in top.most_common(15)])

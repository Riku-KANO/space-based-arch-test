#!/usr/bin/env bash
# JDK 21 and k6 for a Linux x64 host without root.   usage: install-tools.sh <dir>
# Then: export JAVA_HOME=<dir>/jdk-21 K6_BIN=<dir>/k6/k6      (Gradle comes with app/gradlew)
set -euo pipefail
dir=${1:?usage: install-tools.sh <dir>}
mkdir -p "$dir" && cd "$dir"
if [ ! -d jdk-21 ]; then curl -sL -o jdk.tgz "https://api.adoptium.net/v3/binary/latest/21/ga/linux/x64/jdk/hotspot/normal/eclipse"; mkdir jdk-21 && tar xzf jdk.tgz -C jdk-21 --strip-components=1 && rm jdk.tgz; fi
if [ ! -x k6/k6 ]; then curl -sL -o k6.tgz https://github.com/grafana/k6/releases/download/v2.4.0/k6-v2.4.0-linux-amd64.tar.gz && mkdir -p k6 && tar xzf k6.tgz -C k6 --strip-components=1 && rm k6.tgz; fi
jdk-21/bin/java -version 2>&1 | head -1; k6/k6 version

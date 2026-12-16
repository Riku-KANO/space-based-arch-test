#!/usr/bin/env bash
# User-space toolchain under /workspace/tools (no apt)
set -e
mkdir -p /workspace/tools && cd /workspace/tools
if [ ! -d jdk-21 ]; then curl -sL -o jdk.tgz "https://api.adoptium.net/v3/binary/latest/21/ga/linux/x64/jdk/hotspot/normal/eclipse"; mkdir jdk-21 && tar xzf jdk.tgz -C jdk-21 --strip-components=1 && rm jdk.tgz; fi
if [ ! -d gradle-9.9.4 ]; then curl -sL -o g.zip https://services.gradle.org/distributions/gradle-9.9.4-bin.zip && python3 -c "import zipfile;zipfile.ZipFile('g.zip').extractall('.')" && chmod +x gradle-9.9.4/bin/gradle && rm g.zip; fi
if [ ! -x k6/k6 ]; then curl -sL -o k6.tgz https://github.com/grafana/k6/releases/download/v2.4.0/k6-v2.4.0-linux-amd64.tar.gz && mkdir -p k6 && tar xzf k6.tgz -C k6 --strip-components=1 && rm k6.tgz; fi
jdk-21/bin/java -version 2>&1 | head -1; k6/k6 version

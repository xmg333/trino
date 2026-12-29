#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0
# Install the pinned Linux x86_64 runtime into an isolated directory.
set -euo pipefail
runtime=${1:-/tmp/spark-runtime}
mkdir -p "$runtime"
cd "$runtime"

fetch() {
    local file=$1 digest=$2 url=$3
    if [[ -f $file ]] && echo "$digest  $file" | sha256sum --check --status; then
        return
    fi
    if command -v curl >/dev/null; then
        curl --fail --retry 3 --location "$url" --output "$file.part"
    else
        /usr/lib/apt/apt-helper -o Acquire::Retries=3 download-file "$url" "$file.part" "SHA256:$digest"
    fi
    echo "$digest  $file.part" | sha256sum --check -
    mv "$file.part" "$file"
}

fetch jdk17.tar.gz d8a350b5988f58e6186ddc1db584af170e9d56862816d4a578e9570d85307e2c \
    https://corretto.aws/downloads/resources/17.0.21.1.2/amazon-corretto-17.0.21.1.2-linux-x64.tar.gz &
jdk=$!
fetch pyspark.tar.gz 54cca0767b21b40e3953ad1d30f8601c53abf9cbda763653289cdcfcac52313c \
    https://files.pythonhosted.org/packages/80/5a/3806f44eb47387e8af803508cdd6bbc0df784febf4dc010700be04a1ff89/pyspark-3.5.8.tar.gz &
spark=$!
fetch rapids.jar 34e9e1ccb0ade136d77e2ed04909195f47802ce4f71c5b6a8946a7d695e948c2 \
    https://repo.maven.apache.org/maven2/com/nvidia/rapids-4-spark_2.12/26.04.2/rapids-4-spark_2.12-26.04.2-cuda12.jar &
rapids=$!
wait "$jdk"
wait "$spark"
wait "$rapids"
mkdir -p jdk pyspark
tar xzf jdk17.tar.gz -C jdk --strip-components=1
tar xzf pyspark.tar.gz -C pyspark --strip-components=1
mkdir -p pyspark/deps/python
ln -sfn ../../lib pyspark/deps/python/lib
test -x pyspark/deps/bin/spark-submit
test -s pyspark/deps/python/lib/pyspark.zip
test -s pyspark/deps/python/lib/py4j-0.10.9.7-src.zip

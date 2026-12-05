#!/bin/sh
# Regenerates golden.tsv: the cases of cases.py serialized by the Java
# client (kafka-clients of the apache/kafka image), with Docker.
set -e
cd "$(dirname "$0")"
image=apache/kafka:${KAFKA_VERSION:-4.1.1}
libs=$(mktemp -d)
id=$(docker create "$image")
docker cp -q "$id:/opt/kafka/libs" "$libs/libs"
docker rm -f "$id" >/dev/null
python3 cases.py | docker run --rm -i -v "$PWD":/g -v "$libs/libs":/libs -w /g eclipse-temurin:21-jdk sh -c \
  'javac --release 17 -d /tmp/classes -cp "/libs/*" Golden.java && java -cp "/tmp/classes:/libs/*" Golden' \
  >golden.tsv
rm -rf "$libs"
wc -l <golden.tsv

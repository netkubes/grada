#!/bin/sh
# Runs the kafkatest subset in tests.txt with Grada's Verifiable clients.
# Needs ~/kafka (Kafka 3.8.1 source), a JDK on the host (ducker-ak builds the
# broker jars with gradle) and build-release.sh run first.
set -eu
KAFKA_DIR=${KAFKA_DIR:-$HOME/kafka}
HERE=$(cd "$(dirname "$0")" && pwd)
# TESTS: another list of ids, in the format of tests.txt
TESTS=${TESTS:-$HERE/tests.txt}
cd "$KAFKA_DIR"

cp "$HERE/globals.json" grada-globals.json
docker ps --format '{{.Names}}' | grep -q '^ducker01$' ||
  tests/docker/ducker-ak up -n "${NODES:-9}" -j eclipse-temurin:17-jdk-jammy

# Ubuntu 22.04 nodes: java is only on Docker's PATH (not ducktape's ssh
# sessions), and Kafka 3.8's ducktape predates Python 3.10's collections.abc
for node in $(docker ps --format '{{.Names}}' | grep '^ducker'); do
  docker exec --user root "$node" sh -c 'ln -sf /opt/java/openjdk/bin/* /usr/bin/'
done
docker exec --user root ducker01 sed -i 's/collections\.Iterable/collections.abc.Iterable/' \
  /usr/local/lib/python3.10/dist-packages/ducktape/cluster/cluster.py

# The ids go through a `bash -c` inside ducker01: quote the parameter JSON
set --
for id in $(grep -v '^#' "$TESTS" | grep .); do
  set -- "$@" "./tests/kafkatest/tests/$(echo "$id" | sed "s|@{|@'{|; s|\$|'|")"
done

status=0
tests/docker/ducker-ak test "$@" -- --globals /opt/kafka-dev/grada-globals.json || status=$?

# ducktape's summary of the last session
mkdir -p "$HERE/results"
cp "$(ls -d results/20* | tail -1)/report.txt" "$HERE/results/"
exit "$status"

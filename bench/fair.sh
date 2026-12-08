#!/bin/sh
# The reference benchmark: every client and scenario, 5 runs,
# first on one broker, then on 3 brokers with RF=3 (test/cluster, reached
# through toxiproxy with no faults; toxiproxy shares the broker CPUs).
# Run on the benchmark host; writes bench/results/ and bench/FAIR_DONE at the end.
# ONE_BROKER and THREE_BROKERS (scenario names, "none" to skip) narrow a run;
# CLIENTS replaces the client list (the reference reports' by default).
cd "$(dirname "$0")/.." || exit 1
CLIENTS=${CLIENTS:-"java java-x8 librdkafka rdkafka-perf confluent-kafka kafka-python grada grada-sync grada-nospin brod brod-sync kafka_ex"}
rm -f bench/FAIR_DONE
docker compose -f test/cluster/docker-compose.yml down -v >/dev/null 2>&1
KAFKA_VERSION=3.8.1 docker compose -f test/integration/docker-compose.yml up -d --wait >/dev/null 2>&1
scenarios() { [ -n "$1" ] && echo "--scenarios $1"; }
[ "$ONE_BROKER" != none ] &&
  python3 bench/run.py --runs 5 --label "1 broker" --clients $CLIENTS $(scenarios "$ONE_BROKER") >>bench/fair-1.log 2>&1
docker compose -f test/integration/docker-compose.yml down -v >/dev/null 2>&1
KAFKA_VERSION=3.8.1 docker compose -f test/cluster/docker-compose.yml up -d --wait >/dev/null 2>&1
[ "$THREE_BROKERS" != none ] &&
  python3 bench/run.py --runs 5 --label "3 brokers RF=3" --clients $CLIENTS $(scenarios "$THREE_BROKERS") \
  --brokers localhost:29091,localhost:29092,localhost:29093 --container kafka1 --replication 3 \
  --broker-containers kafka1 kafka2 kafka3 toxiproxy >>bench/fair-3.log 2>&1
docker compose -f test/cluster/docker-compose.yml down -v >/dev/null 2>&1
touch bench/FAIR_DONE

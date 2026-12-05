#!/bin/sh
# Integration suite on Kafka 3.8.1 and 4.1.1, then every fault scenario for
# Grada and the Java client on a 3.8.1 and a 4.1.1 cluster. Summaries go to
# test/cluster/results-<version>/.
cd "$(dirname "$0")/../.." || exit 1
for v in 3.8.1 4.1.1; do
  docker compose -f test/integration/docker-compose.yml down -v >/dev/null 2>&1
  KAFKA_VERSION=$v docker compose -f test/integration/docker-compose.yml up -d --wait >/dev/null 2>&1
  echo "== integration $v"
  KAFKA_VERSION=$v mix test --only integration 2>&1 | grep -E "^\s+[0-9]+\) test|tests,|^Result:"
done
docker compose -f test/integration/docker-compose.yml down -v >/dev/null 2>&1
for v in 3.8.1 4.1.1; do
  KAFKA_VERSION=$v docker compose -f test/cluster/docker-compose.yml up -d --wait >/dev/null 2>&1
  rm -rf test/cluster/results
  for s in none kill_leader stop_leader pause_leader isolate_leader latency kill_coordinator kill_controller rolling_restart; do
    for c in grada java; do VERIFIABLE_LOG=info test/cluster/chaos.sh $c $s >/dev/null 2>&1; done
  done
  rm -rf "test/cluster/results-$v" && mv test/cluster/results "test/cluster/results-$v"
  docker compose -f test/cluster/docker-compose.yml down -v >/dev/null 2>&1
  echo "== faults $v"
  for d in test/cluster/results-$v/*; do
    python3 -c "import json,sys; d=json.load(open(sys.argv[1]+'/summary.json')); print(sys.argv[1].split('/')[-1], d['lost'], d['send_errors'], d['max_ack_gap_ms'], d['duplicates'], d['consumed_unique'])" "$d"
  done
done

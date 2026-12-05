#!/bin/bash
# Fault-injection scenarios against test/cluster (3 brokers behind toxiproxy).
#
#   test/cluster/chaos.sh CLIENT SCENARIO [OUT_DIR]
#
# CLIENT: grada | java (Kafka's own kafka-verifiable-* tools, as reference)
# SCENARIO: none kill_leader stop_leader pause_leader isolate_leader latency
#           kill_coordinator kill_controller rolling_restart
#
# A producer (acks=all, 500 msg/s, 60 s) and two group consumers run while the
# fault is active from t=15 s to t=35 s; tools/verifiable/scripts/verify.py
# then checks that no acked record was lost and reports duplicates and the
# longest stretch without acks.
set -u
CLIENT=$1
SCENARIO=$2
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${3:-$ROOT/test/cluster/results/$CLIENT-$SCENARIO}
TOPIC="chaos-$SCENARIO-$CLIENT-$(date +%s)"
GROUP="g-$TOPIC"
BOOT=localhost:29091,localhost:29092,localhost:29093
RATE=500
COUNT=30000
TOOLS=$ROOT/tools/verifiable
KAFKA_IMAGE=apache/kafka:3.8.1
mkdir -p "$OUT"
rm -f "$OUT"/*.out "$OUT"/*.err

log() { echo "$(date +%T) $*" | tee -a "$OUT/timeline.log"; }

kadmin() { docker exec kafka1 /opt/kafka/bin/"$@" 2>/dev/null || docker exec kafka2 /opt/kafka/bin/"$@"; }

leader_of() { # partition 0 leader broker id
  kadmin kafka-topics.sh --bootstrap-server kafka1:9092,kafka2:9092,kafka3:9092 --describe --topic "$TOPIC" |
    awk '/Partition: 0\t|Partition: 0 /{for(i=1;i<=NF;i++) if($i=="Leader:") print $(i+1)}' | head -1
}

coordinator_of() {
  kadmin kafka-consumer-groups.sh --bootstrap-server kafka1:9092,kafka2:9092,kafka3:9092 --describe --group "$GROUP" --state |
    awk 'NR>1 && $2 ~ /kafka[0-9]/ {split($2,a,":"); sub("kafka","",a[1]); sub("\\(.*","",a[1]); print a[1]}' | head -1
}

controller_of() {
  kadmin kafka-metadata-quorum.sh --bootstrap-server kafka1:9092,kafka2:9092,kafka3:9092 describe --status |
    awk '/LeaderId/{print $2}'
}

toxi() { curl -s -X "$1" "http://localhost:8474$2" ${3:+-H 'Content-Type: application/json' -d "$3"} >/dev/null; }

start_producer() {
  if [ "$CLIENT" = grada ]; then
    "$TOOLS/bin/verifiable-producer" --topic "$TOPIC" --bootstrap-server "$BOOT" \
      --max-messages $COUNT --throughput $RATE --acks -1 > "$OUT/p.out" 2> "$OUT/p.err" &
    PRODUCER=$!
  else
    docker run --rm --name "vp-$TOPIC" --network host $KAFKA_IMAGE \
      /opt/kafka/bin/kafka-verifiable-producer.sh --bootstrap-server "$BOOT" --topic "$TOPIC" \
      --max-messages $COUNT --throughput $RATE --acks -1 > "$OUT/p.out" 2> "$OUT/p.err" &
    PRODUCER=$!
  fi
}

start_consumer() { # $1 = index
  if [ "$CLIENT" = grada ]; then
    "$TOOLS/bin/verifiable-consumer" --topic "$TOPIC" --group-id "$GROUP" --bootstrap-server "$BOOT" \
      --verbose > "$OUT/c$1.out" 2> "$OUT/c$1.err" &
    eval "CONSUMER$1=$!"
  else
    docker run --rm --name "vc$1-$TOPIC" --network host $KAFKA_IMAGE \
      /opt/kafka/bin/kafka-verifiable-consumer.sh --bootstrap-server "$BOOT" --topic "$TOPIC" \
      --group-id "$GROUP" --verbose --reset-policy earliest > "$OUT/c$1.out" 2> "$OUT/c$1.err" &
    eval "CONSUMER$1=$!"
  fi
}

stop_consumer() {
  if [ "$CLIENT" = grada ]; then
    eval "kill -TERM \$CONSUMER$1"
  else
    docker kill --signal TERM "vc$1-$TOPIC" >/dev/null 2>&1
  fi
}

fault_on() {
  case $SCENARIO in
    none) ;;
    kill_leader) B=$(leader_of); log "kill kafka$B (leader of p0)"; docker kill kafka$B >/dev/null ;;
    stop_leader) B=$(leader_of); log "stop kafka$B (leader of p0)"; docker stop -t 30 kafka$B >/dev/null ;;
    pause_leader) B=$(leader_of); log "pause kafka$B (leader of p0)"; docker pause kafka$B >/dev/null ;;
    isolate_leader) B=$(leader_of); log "cut clients from kafka$B (leader of p0)"; toxi POST /proxies/kafka$B '{"enabled":false}' ;;
    latency) log "300±50 ms latency on every broker"
      for b in 1 2 3; do toxi POST /proxies/kafka$b/toxics '{"name":"lat","type":"latency","attributes":{"latency":300,"jitter":50}}'; done ;;
    kill_coordinator) B=$(coordinator_of); log "kill kafka$B (group coordinator)"; docker kill kafka$B >/dev/null ;;
    kill_controller) B=$(controller_of); log "kill kafka$B (active controller)"; docker kill kafka$B >/dev/null ;;
    rolling_restart) for b in 1 2 3; do log "restart kafka$b"; docker restart -t 30 kafka$b >/dev/null; sleep 5; done ;;
  esac
}

fault_off() {
  case $SCENARIO in
    kill_leader|stop_leader|kill_coordinator|kill_controller) log "start kafka$B"; docker start kafka$B >/dev/null ;;
    pause_leader) log "unpause kafka$B"; docker unpause kafka$B >/dev/null ;;
    isolate_leader) log "reconnect clients to kafka$B"; toxi POST /proxies/kafka$B '{"enabled":true}' ;;
    latency) log "remove latency"; for b in 1 2 3; do toxi DELETE /proxies/kafka$b/toxics/lat; done ;;
  esac
}

log "scenario=$SCENARIO client=$CLIENT topic=$TOPIC"
kadmin kafka-topics.sh --bootstrap-server kafka1:9092,kafka2:9092,kafka3:9092 --create --topic "$TOPIC" \
  --partitions 6 --replication-factor 3 --config min.insync.replicas=2 >/dev/null
start_consumer 1
start_consumer 2
sleep 5
start_producer
log "producing"
sleep 15
fault_on
sleep 20
fault_off
wait $PRODUCER
log "producer done"
sleep 25
stop_consumer 1
stop_consumer 2
sleep 5
wait 2>/dev/null
for b in 1 2 3; do docker start kafka$b >/dev/null 2>&1; docker unpause kafka$b >/dev/null 2>&1; toxi POST /proxies/kafka$b '{"enabled":true}'; done
python3 "$TOOLS/scripts/verify.py" "$OUT/p.out" "$OUT/c1.out" "$OUT/c2.out" | tee "$OUT/summary.json"

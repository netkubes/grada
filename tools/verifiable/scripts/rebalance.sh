#!/bin/sh
# Rebalance scenario: producer at 300 msg/s, consumer 1, then consumer 2 joins,
# then consumer 1 gets SIGTERM; checks no acked record is lost.
#   scripts/rebalance.sh BOOTSTRAP TOPIC OUT_DIR
set -u
B=$1; T=$2; O=$3
D=$(dirname "$0")/..
mkdir -p "$O"
"$D/bin/verifiable-producer" --topic "$T" --bootstrap-server "$B" --max-messages 6000 --throughput 300 > "$O/p.out" 2> "$O/p.err" &
P=$!
sleep 3
"$D/bin/verifiable-consumer" --topic "$T" --group-id "rg-$T" --bootstrap-server "$B" --verbose > "$O/c1.out" 2> "$O/c1.err" &
C1=$!
sleep 6
"$D/bin/verifiable-consumer" --topic "$T" --group-id "rg-$T" --bootstrap-server "$B" --verbose > "$O/c2.out" 2> "$O/c2.err" &
C2=$!
sleep 8
kill -TERM $C1
wait $P
sleep 8
kill -TERM $C2
wait $C1 $C2
python3 "$D/scripts/verify.py" "$O/p.out" "$O/c1.out" "$O/c2.out"

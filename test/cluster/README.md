# Cluster & fault-injection tests

A 3-broker KRaft cluster (`docker-compose.yml`, Kafka 3.8 or `KAFKA_VERSION`, RF=3,
`min.insync.replicas=2`) with **toxiproxy** in front of every broker's client
listener (`localhost:29091-29093`, API on `:8474`), so faults can hit brokers
(kill, graceful stop, pause, restart) or only the client↔broker network
(disconnect, latency).

```bash
docker compose -f test/cluster/docker-compose.yml up -d --wait
(cd tools/verifiable && mix compile)
test/cluster/chaos.sh grada kill_leader     # or: java kill_leader
```

`chaos.sh CLIENT SCENARIO` runs a VerifiableProducer (acks=all, 500 msg/s,
60 s) and two VerifiableConsumers in one group, applies the fault from
t=15 s to t=35 s, and checks with `tools/verifiable/scripts/verify.py`:

- `lost` — acked records never consumed (must be 0)
- `duplicates` — records consumed more than once (allowed: at-least-once)
- `send_errors` — records the producer gave up on (not acked, so not lost)
- `max_ack_gap_ms` — longest stretch without any ack (producer unavailability)

`CLIENT=java` runs Kafka's own `kafka-verifiable-producer/consumer` with the
same settings, as the reference to compare against.

Scenarios: `none`, `kill_leader`, `stop_leader`, `pause_leader`,
`isolate_leader` (clients cut from the leader, brokers still connected),
`latency` (300±50 ms on every broker), `kill_coordinator`, `kill_controller`,
`rolling_restart`. Results go to `test/cluster/results/CLIENT-SCENARIO/`.

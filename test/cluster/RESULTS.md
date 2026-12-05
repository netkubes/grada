# Fault-injection results

The test machine, 3 brokers, RF=3, `min.insync.replicas=2`; producer
acks=all at 500 msg/s for 60 s, two group consumers; fault from t=15 s to
t=35 s (`chaos.sh`). Both VerifiableProducers send asynchronously with a
per-record callback, so a stuck partition does not hold back the others.

## Grada with current protocol versions, SASL and the per-broker sender (2026-10-26)

Run on a laptop (OrbStack), not the test machine, while that ran the
benchmark: same cluster, scenarios and tools. Grada only; Java is the
reference below.

| Scenario | 3.8 lost | 3.8 errors | 3.8 gap | 4.1 lost | 4.1 errors | 4.1 gap |
|---|---:|---:|---:|---:|---:|---:|
| none | 0 | 0 | 0.04 s | 0 | 0 | 0.06 s |
| kill_leader | 0 | 0 | 8.7 s | 0 | 0 | 8.2 s |
| stop_leader | 0 | 0 | 0.06 s | 0 | 0 | 0.03 s |
| pause_leader | 0 | 0 | 7.4 s | 0 | 0 | 9.1 s |
| isolate_leader | 0 | 0 | 0.05 s | 0 | 0 | 0.07 s |
| latency (300 ms) | 0 | 0 | 0.29 s | 0 | 0 | 0.28 s |
| kill_coordinator | 0 | 0 | 12.0 s | 0 | 0 | 9.1 s |
| kill_controller | 0 | 0 | 12.6 s | 0 | 0 | 12.1 s |
| rolling_restart | 0 | 0 | 0.54 s | 0 | 0 | 2.6 s |

No duplicates in any run. kill_controller on 4.1, 21 s before, is now 12 s
(as Java).

## Kafka 3.8.1 and 4.1.1 (`verify-all.sh`, 2026-10-25)

The integration suite (`mix test --only integration` at the time) passed
on both versions, with no failures.

| Scenario | 3.8 Grada errors | 3.8 Grada gap | 3.8 Java errors | 3.8 Java gap | 4.1 Grada errors | 4.1 Grada gap | 4.1 Java errors | 4.1 Java gap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| none | 0 | 0.04 s | 0 | 0.02 s | 0 | 0.03 s | 0 | 0.03 s |
| kill_leader | 0 | 12.2 s | 5 | 11.8 s | 0 | 12.2 s | 5 | 11.1 s |
| stop_leader | 0 | 0.13 s | 3 | 0.03 s | 0 | 0.15 s | 3 | 1.0 s |
| pause_leader | 0 | 9.0 s | 3 611 | 8.9 s | 0 | 12.3 s | 1 177 | 11.2 s |
| isolate_leader | 0 | 5.6 s | 0 | 9.4 s | 0 | 0.04 s | 1 | 4.7 s |
| latency (300 ms) | 0 | 0.33 s | 0 | 0.35 s | 0 | 0.30 s | 0 | 0.35 s |
| kill_coordinator | 0 | 12.8 s | 0 | 7.8 s | 0 | 10.8 s | 0 | 11.4 s |
| kill_controller | 0 | 11.9 s | 0 | 12.0 s | 0 | 21.2 s | 0 | 11.4 s |
| rolling_restart | 0 | 0.48 s | 444 | 1.3 s | 0 | 4.5 s | 1 543 | 1.6 s |

No client lost a record in any run, and no consumer saw a duplicate. Grada
had no send errors; Java's are records its producer gave up on (not acked,
so not lost), where Grada keeps retrying within `delivery_timeout_ms`.

The gap (`max ack gap`) is the longest stretch without any acknowledgement.
When a leader dies it is bounded by the time Kafka takes to elect a new one
(the broker's session timeout), for both clients. Gaps vary between runs by
several seconds; Grada's 21 s for kill_controller on 4.1 (16 s in the
previous run) is the one still longer than Java's.

## Kafka 3.8.1 (2026-10-25)

| Scenario | Grada lost | Grada send errors | Grada max ack gap | Grada duplicates | Java lost | Java send errors | Java max ack gap |
|---|---:|---:|---:|---:|---:|---:|---:|
| none | 0 | 0 | 0.02 s | 0 | 0 | 0 | 0.03 s |
| kill_leader | 0 | 0 | 12.0 s | 6 | 0 | 5 | 8.5 s |
| stop_leader | 0 | 0 | 0.25 s | 0 | 0 | 163 | 0.8 s |
| pause_leader | 0 | 0 | 8.8 s | 0 | 0 | 2 496 | 9.7 s |
| isolate_leader | 0 | 0 | 0.02 s | 0 | 0 | 4 | 7.4 s |
| latency (300 ms) | 0 | 0 | 0.32 s | 0 | 0 | 0 | 0.31 s |
| kill_coordinator | 0 | 0 | 8.1 s | 4 | 0 | 0 | 13.1 s |
| kill_controller | 0 | 0 | 13.0 s | 0 | 0 | 5 | 12.5 s |
| rolling_restart | 0 | 0 | 0.74 s | 41 | 0 | 969 | 1.4 s |

Duplicates are consumer redeliveries after a rebalance (at-least-once,
allowed); the idempotent producer writes no duplicates. Java's send errors
are records its producer gave up on (not acked, so not lost); Grada keeps
retrying them within `delivery_timeout_ms`.

The `max ack gap` is the longest stretch without any acknowledgement. When a
leader dies it is bounded by the time Kafka takes to elect a new one (the
broker's session timeout), for both clients.

## Earlier runs

- Before the fixes of the run above, Grada consumers stopped consuming after
  `kill_leader`, `pause_leader`, `kill_coordinator` and `kill_controller`, and
  `isolate_leader` had 3 278 send errors.
- With the first pipelined producer, `isolate_leader` consumed nothing: a
  consumer whose start offset could not be resolved stopped for good, and a
  failed group join forgot its member id, so the next join waited a session
  timeout. Both fixed in the run above.

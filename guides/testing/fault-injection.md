# Fault Injection

What happens to records when brokers fail while clients run? These tests
break a real cluster in eight ways (plus a baseline with no fault), with a producer and a consumer group
running, and count what was lost. The Java client runs the same scenarios
with the same settings, as the reference.

## The setup

* **Cluster**: 3 KRaft brokers (`test/cluster/docker-compose.yml`), Kafka
  3.8.1 or 4.1.1, topics with replication factor 3 and
  `min.insync.replicas=2`.
* **Network**: a [toxiproxy](https://github.com/Shopify/toxiproxy) in
  front of every broker's client listener, so faults can hit the network
  between clients and one broker while the brokers still see each other.
* **Clients**: a `VerifiableProducer` (acks=all, 500 records/s for 60 s,
  30 000 records) and two `VerifiableConsumer`s in one group. For Grada
  they are `tools/verifiable`, Grada's implementation of Kafka's own
  verifiable clients (same arguments, same JSON events); for Java,
  Kafka's `kafka-verifiable-producer` and `kafka-verifiable-consumer`.
* **Fault**: from t=15 s to t=35 s.
* **Check** (`tools/verifiable/scripts/verify.py`):
  * **lost**: acknowledged records never consumed (must be 0);
  * **duplicates**: records consumed more than once (allowed:
    at-least-once);
  * **send errors**: records the producer gave up on (not acknowledged,
    so not lost);
  * **gap**: the longest stretch without any acknowledgement, how long
    producing stalled.

| Scenario | Fault |
|---|---|
| `none` | no fault: the baseline |
| `kill_leader` | `docker kill` the leader of the test partition, then start it again |
| `stop_leader` | stop it gracefully (controlled shutdown moves its leaderships first) |
| `pause_leader` | `docker pause` it: sockets stay open and nothing answers |
| `isolate_leader` | cut the clients from the leader (toxiproxy); the brokers still see it |
| `latency` | 300 ± 50 ms on every broker's link |
| `kill_coordinator` | kill the group coordinator of the consumers |
| `kill_controller` | kill the active KRaft controller |
| `rolling_restart` | restart the three brokers one after the other |

```bash
docker compose -f test/cluster/docker-compose.yml up -d --wait
(cd tools/verifiable && mix compile)
test/cluster/chaos.sh grada kill_leader     # or: java kill_leader
test/cluster/verify-all.sh                  # integration on both versions, then every scenario for both clients
```

## Results

Grada lost no acknowledged record in any scenario, on either version, and
gave up on none (it keeps retrying within `delivery_timeout_ms`). Run
2026-10-26, before the per-broker fetcher, on a laptop; the same cluster
and tools:

| Scenario | 3.8.1 lost | 3.8.1 send errors | 3.8.1 gap | 4.1.1 lost | 4.1.1 send errors | 4.1.1 gap |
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

No consumer saw a duplicate in these runs.

## Against the Java client

The same scenarios, Grada and Java one after the other on the same
cluster (an earlier Grada, before the per-broker sender and fetcher):

| Scenario | Grada errors | Grada gap | Java errors | Java gap |
|---|---:|---:|---:|---:|
| none | 0 | 0.04 s | 0 | 0.02 s |
| kill_leader | 0 | 12.2 s | 5 | 11.8 s |
| stop_leader | 0 | 0.13 s | 3 | 0.03 s |
| pause_leader | 0 | 9.0 s | 3 611 | 8.9 s |
| isolate_leader | 0 | 5.6 s | 0 | 9.4 s |
| latency (300 ms) | 0 | 0.33 s | 0 | 0.35 s |
| kill_coordinator | 0 | 12.8 s | 0 | 7.8 s |
| kill_controller | 0 | 11.9 s | 0 | 12.0 s |
| rolling_restart | 0 | 0.48 s | 444 | 1.3 s |

Kafka 3.8.1. Neither client lost a record. Java's errors are records its
producer gave up on: not acknowledged, so not lost, but the application
has to send them again; Grada retries them itself until
`delivery_timeout_ms`.

## Reading the gaps

When a leader dies, no client can produce to its partitions until Kafka
elects another, which takes the broker session timeout of KRaft: the 7-13
second gaps of `kill_leader`, `pause_leader`, `kill_coordinator` and
`kill_controller` are the cluster's, for both clients. A graceful stop or
a rolling restart moves leaderships first, so producing barely stalls. Gaps
vary between runs by a few seconds.

## What these tests found

They are why some of Grada's recovery code exists. Fixed along the way:

* consumers that stopped consuming for good after a killed or paused
  leader, coordinator or controller;
* a consumer whose start offset could not be resolved while the leader was
  unreachable, which stopped instead of retrying;
* a failed group join that forgot its member id, so the next join waited a
  whole session timeout;
* thousands of send errors when the clients were cut from a leader
  (`isolate_leader`), now none;
* a slow controller failover on Kafka 4.1 (21 s, now 12 s as Java).

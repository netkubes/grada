# Benchmark results

The tables and their reading are in the Benchmarks guide
(`guides/benchmarks.md`). Each report below has every scenario with the
median, minimum and maximum of the runs, latencies, CPU and peak RSS.

## December 2026 (Grada 0.2.1)

Clients: Java 3.8.1, librdkafka 2.8.0, confluent-kafka 2.16.0 (bundled
librdkafka 2.16.0), kafka-python 3.0.11, Grada 0.2.1, brod 4.7.1, kafka_ex
1.2.0. The OTP and Elixir versions were not recorded then; reports now
carry them.

`ONE` and `THREE` below stand for the broker options of `bench/run.py`:

```bash
# ONE: test/integration/docker-compose.yml, the defaults
# THREE: test/cluster/docker-compose.yml and
THREE="--brokers localhost:29091,localhost:29092,localhost:29093 --container kafka1 \
  --replication 3 --broker-containers kafka1 kafka2 kafka3 toxiproxy"
```

Reference machine (a VM with 10 vCPUs of an Intel i5-10500T, 11.6 GB;
brokers on CPUs 0-3, clients on 4-9), every client, 5 runs, `bench/fair.sh`:

- one broker: [results/2026-12-02-1224.md](results/2026-12-02-1224.md)
- three brokers, RF=3: [results/2026-12-02-1610.md](results/2026-12-02-1610.md)

Reference machine, 8 processes on one Grada service (`grada-x8`, 4
connections per broker) against Java, Grada, brod and kafka_ex, 3 runs,
`bench/run.py --runs 3 --clients java grada grada-x8 brod kafka_ex` (`$THREE`
for three brokers):

- one broker: [results/2026-12-03-0942.md](results/2026-12-03-0942.md)
- three brokers, RF=3: [results/2026-12-03-1033.md](results/2026-12-03-1033.md)

Apple M2 Max (Kafka in OrbStack's VM, brokers on 4 of its 12 CPUs, Java on
the other 8; BEAM clients on macOS with `+S 8`), 3 runs, `--client-cpus 4-11`:

- Java, Grada, brod, kafka_ex and the parallel clients (`java-x4`,
  `java-x8`, `grada-x8`, `grada-x8c1`), `bench/run.py --runs 3
  --client-cpus 4-11 --clients java java-x4 java-x8 grada grada-x8
  grada-x8c1 brod kafka_ex`: one broker
  [results/2026-12-03-1348.md](results/2026-12-03-1348.md), three brokers
  [results/2026-12-03-1438.md](results/2026-12-03-1438.md)
- 4 Grada services against 4 Java producers, `bench/run.py --runs 3
  --client-cpus 4-11 --clients java-x4 grada-x4`: one broker
  [results/2026-12-03-1605.md](results/2026-12-03-1605.md), three brokers
  [results/2026-12-03-1614.md](results/2026-12-03-1614.md). java-x4 ran
  in both sets an hour apart, and its numbers differ by up to 60 %.

Changes in the method since October: every consumer reads the same topic
per scenario, written once by Java's producer; runs of 15 M records of
100 B (1 M with 1 000 partitions), at `--scale 1`; new topics wait until
every partition's leader answers ListOffsets; brod lingers
(`max_linger_count`) and has a subscriber per partition; kafka_ex 1.2 uses
one client per partition, up to 8.

## Earlier runs (October 2026, Grada 0.1.2)

A test machine (a VM with 10 vCPUs on an Intel i5-10500T), Kafka 3.8.1
brokers pinned to CPUs 0-3, clients pinned to CPUs 4-9. Long runs
(`bench/fair.sh` as it was then, `--scale 10`: 10 M × 100 B (5 M to one partition, 500 k
to 1 000) or 3 M × 1 KB per run, so the JVM is warm), median of 5 runs after a warm-up, min-max in the full tables:

- one broker: [results/2026-10-26-1246.md](results/2026-10-26-1246.md)
  (Grada with the *Caller path* change; the changes are listed under *What
  changed since the first long run* below), and the two scenarios *Full buffer off the GC heap*
  changed: [results/2026-10-26-1958.md](results/2026-10-26-1958.md);
- three brokers, RF=3, through toxiproxy with no faults:
  [results/2026-10-26-1540.md](results/2026-10-26-1540.md) (*Caller path*), and
  the three scenarios both producer fixes changed:
  [results/2026-10-27-0737.md](results/2026-10-27-0737.md) (*Partitions without a leader*);
- the per-broker fetcher (KIP-227 fetch sessions), 100 B with 8, 1 and
  1 000 partitions: one broker
  [results/2026-10-27-1521.md](results/2026-10-27-1521.md) (Grada; Java and
  rdkafka-perf alongside in
  [results/2026-10-27-1254.md](results/2026-10-27-1254.md)), three brokers
  [results/2026-10-27-1629.md](results/2026-10-27-1629.md).

Every client sends the same payload as Java's `kafka-producer-perf-test`
(random A-Z, reused), with `linger.ms=5` and `batch.size=16384`; librdkafka
appears twice, with our C driver (`librdkafka`) and with its own
`rdkafka_performance` (`rdkafka-perf`). Every run consumed exactly what was
produced. The runs predate the 0.2.1 release: the tables show Grada
as `0.1.2`.

### One broker (msgs/s)

| Scenario | Java | librdkafka | rdkafka-perf | Grada | brod | kafka_ex |
|---|---:|---:|---:|---:|---:|---:|
| produce 100 B, 8 partitions, acks=1 | 1 160 k | 1 218 k | **1 258 k** | 1 103 k ¹ | 209 k | 341 k |
| produce 1 KB, acks=1 | 220 k | 134 k | 134 k | **243 k** | 112 k | 61 k |
| produce 100 B, acks=all | 1 121 k | 1 167 k | **1 169 k** | 1 003 k | 208 k | 333 k |
| produce 1 KB, lz4 | 166 k | 160 k | 157 k | **274 k** | 122 k | — ² |
| produce 100 B, 1 partition | 921 k | 1 214 k | **1 229 k** | 848 k ⁷ | 106 k | 361 k |
| produce 100 B, 1 000 partitions | **43 k** | 41 k | 40 k | 25 k | — ³ | — ³ |
| consume 100 B, 8 partitions | 3 681 k | 297 k | 962 k | **7 850 k** ⁵ | 816 k | 735 k |
| consume 1 KB | 717 k | 1 498 k | 1 489 k | **3 550 k** | 1 242 k | 426 k |
| consume 1 KB, lz4 | 628 k | 274 k | 190 k | **2 657 k** | 625 k | — ² |
| consume 100 B, 1 partition | **2 953 k** | 304 k | 938 k | 1 990 k ⁵ | 334 k | 771 k |
| consume 100 B, 1 000 partitions | 543 k | 382 k | 943 k | **3 710 k** ⁵ | — ³ | — ³ |

With a warm JVM, Java still produces small uncompressed records a little
faster than Grada from one process (5 % with 8 partitions, 1.1× with one)
and consumes one partition faster (1.5×). Grada produces faster with 1 KB
records and with compression (1.6×), and consumes several partitions 2× to
7× faster (7× with 1 000 partitions): one process per partition decodes in parallel, with about the
same CPU per record as Java.

¹ Grada with *Full buffer off the GC heap* (results/2026-10-26-1958.md, with Java and rdkafka-perf
run again alongside); the other Grada rows are from *Caller path*. ⁵ The per-broker
fetcher (results/2026-10-27-1521.md); with 1 000 partitions it was 1 195 k
with one connection per partition. Java and rdkafka-perf made 2 919 k and
945 k with 8 partitions, 2 960 k and 932 k with one, 536 k and 945 k with
1 000 alongside (results/2026-10-27-1254.md). ² kafka_ex cannot
produce lz4. ³ brod and kafka_ex did not finish with 1 000 partitions.
⁷ Since acknowledgements reach a partition producer ahead of the records
queued for it (priority messages, OTP 28):
[results/2026-10-28-0801.md](results/2026-10-28-0801.md),
where Java made 889 k. With
*Full buffer off the GC heap* alone it was 598 k (results/2026-10-26-1958.md).

### Three brokers, RF=3 (msgs/s)

| Scenario | Java | librdkafka | rdkafka-perf | Grada | brod | kafka_ex |
|---|---:|---:|---:|---:|---:|---:|
| produce 100 B, 8 partitions, acks=1 | **888 k** | 755 k | 761 k | 726 k | 191 k | 176 k |
| produce 1 KB, acks=1 | **126 k** | 86 k | 85 k | 90 k | 67 k | 25 k |
| produce 100 B, acks=all | **564 k** | 355 k | 349 k | 513 k ⁴ | 184 k | — ⁸ |
| produce 1 KB, lz4 | 109 k | 99 k | 102 k | **123 k** | 74 k | — ² |
| produce 100 B, 1 partition | 431 k | **584 k** | 555 k | 390 k ⁴ | 114 k | 209 k |
| produce 100 B, 1 000 partitions | 32 k | 45 k | **48 k** | 19 k ⁴ | — ³ | — ³ |
| consume 100 B, 8 partitions | 2 238 k | 206 k | 912 k | **5 939 k** ⁶ | 731 k | 672 k |
| consume 1 KB | 536 k | 723 k | 732 k | **1 054 k** | 729 k | 270 k |
| consume 1 KB, lz4 | 512 k | 158 k | 131 k | **2 447 k** | 501 k | — ² |
| consume 100 B, 1 partition | **2 081 k** | 1 563 k | 1 574 k | 1 836 k ⁶ | 296 k | 686 k |
| consume 100 B, 1 000 partitions | 505 k | — | 984 k | **2 276 k** ⁶ | — ³ | — ³ |

⁴ Grada with *Partitions without a leader* (results/2026-10-27-0737.md); in that run Java made
552 k, 430 k, 35 k and 505 k, and rdkafka-perf 341 k, 545 k, 43 k and 984 k.
With *Caller path* Grada made 361 k, 285 k and 16 k: with acks=all and one
partition it held 1.3-2.2 GB, the full buffer that *Full buffer off the GC heap* keeps out of the GC
heap (now 470 and 191 MB), and up to 380 k of 500 k records per run failed
with `:partition_not_found` on the 1 000 new partitions, which had no leader
yet; since *Partitions without a leader* such a partition keeps its records until one is elected,
as in Java. Consume with 1 000 partitions varies a lot from run to run
(Grada 48-457 k, Java 224-554 k).

⁶ The per-broker fetcher (results/2026-10-27-1629.md); before it Grada made
6 802 k, 1 799 k and 306 k. In that run Java made 1 815 k, 2 056 k and
505 k, rdkafka-perf 856 k, 1 546 k and 627 k; Grada produced 800 k, 385 k
and 22 k with no errors. With 1 000 partitions one Grada run in five made
51 k (a partition subscribed during a long poll waits for it) and the
consumer peaked at 1.4 GB RSS: the read-ahead holds up to two 1 MB
deliveries per partition. That benchmark also found new topics failing
`send/4` with `:topic_not_found` (up to 355 k of 500 k records): a broker
that had not caught up left the topic out of its metadata, and Grada
dropped it; a topic missing from a response is now kept for
`metadata_max_age_ms`.

⁸ kafka_ex reported 160 k, but nearly every record failed (14.9 M errors
over the runs, results/2026-10-26-1540.md).

### CPU per message (µs, whole process, one broker)

| Scenario | Java | librdkafka | rdkafka-perf | Grada | Grada `+sbwt none` |
|---|---:|---:|---:|---:|---:|
| produce 100 B | 2.2 | 1.2 | 1.0 | 3.7 | 3.0 |
| produce 1 KB | 10.3 | 3.3 | 3.4 | 18.4 | 16.6 |
| consume 100 B | 0.80 | 0.98 | 0.96 | 0.79 | 0.76 |

Part of Grada's produce CPU is the BEAM's schedulers spinning while they
wait for work (busy wait, on by default), which `time` counts as CPU:
`grada-nospin` runs the same client with `+sbwt none +sbwtdcpu none
+sbwtdio none` and spends 15-20 % less at the same throughput.

### What changed since the first long run

The first long run is
[results/2026-10-26-fair-1broker.md](results/2026-10-26-fair-1broker.md);
the end of October is the runs above (one partition:
[results/2026-10-28-0801.md](results/2026-10-28-0801.md)).

| | First long run | End of October |
|---|---:|---:|
| produce 100 B, 8 partitions | 868 k | 1 103 k |
| produce 100 B, 1 partition | 67 k | 848 k |
| produce 100 B, 1 partition: client RSS | 855 MB | 238 MB |
| produce 1 KB, lz4 | 253 k | 274 k |

- **send/4 waits only for room**: with a full `buffer_memory`,
  `send/4` used to wait for its own record's acknowledgement.
- **Per-broker sender**: one connection per broker, every ready
  partition in each Produce request.
- **Caller path**: one `persistent_term` read fewer and a plain
  message, about 505 ns per record on an M-series Mac.
- **Full buffer off the GC heap**: a caller faster than its
  partition fills that partition's 32 MB; closed batches are now one binary
  each and the mailbox is off the heap. One partition 391 k → 598 k.
- **Acknowledgements as priority messages** (EEP 76, OTP 28+): they reach
  a busy partition producer ahead of the records queued for it. One
  partition 598 k → 848 k.
- **Partitions without a leader**: a new partition keeps its records
  until a leader is elected, as Java, instead of failing them with
  `:partition_not_found`.

### How to read it

- **Grada** (`grada`) uses `send/4`, as Java's perf tool uses `send()`, from
  one process; `grada-sync` sends with 20 000 concurrent `send_sync/4`.
- **Grada consumes in parallel**: one process per partition, where Java's
  consumer is a single thread.
- The C driver polls one message at a time (`rd_kafka_consumer_poll`);
  `rdkafka_performance` uses its batch consumer.
- **kafka_ex** produces with explicit synchronous batch requests per
  partition (no per-record API), so its produce numbers measure a different
  pattern.
- **brod** produces with `brod:produce/5` and a window of 20 000 in-flight
  calls; `brod-sync` with `produce_sync`.
- Java's idempotence is on by default (acks=all); so is Grada's.
  librdkafka's is off by default.

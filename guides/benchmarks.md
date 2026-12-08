# Benchmarks

How fast is Grada against the Java client, librdkafka (C), brod (Erlang)
and kafka_ex (Elixir)? Every client gets the same broker, topics, payload
and settings, on one broker and on a 3-broker cluster, on two machines.

## Summary

* **Producing from one process**, as Java's `kafka-producer-perf-test`
  does from one thread (reference machine): Grada matches Java with small
  records (within 10 % on one broker, ahead on three with `acks=all`), and
  is faster with 1 KB records on one broker (1.7×) and with compression
  (1.5× to 3.3× with lz4).
* **Producing from several processes** (M2 Max): four Grada services
  against four Java producers, taking the faster of two Java runs, Grada is
  ahead in 9 cases of 12, up to 2.6× with 1 000 partitions and 2.8× with
  lz4, with a twentieth of the memory; Java is ahead with 1 KB on three
  brokers (1.3×) and with one partition on one broker (7 %), and level
  with `acks=all` on three brokers (2 %).
* **Consuming**: on the reference machine Grada is the fastest client with
  several partitions, 1.6× to 10× one Java consumer, because each
  partition is decoded by its own process in parallel; it uses about 40 %
  more CPU per record than Java. Java consumes a single partition on one
  broker faster, and on the M2 Max kafka_ex is ahead with 1 KB on three
  brokers, and 8 Java consumers in one group are 2× Grada with 1 000
  partitions on three brokers.
* **Against the BEAM clients**: brod is 1.8× to 35× slower producing and
  up to 33× slower consuming. kafka_ex produces close to Grada on one broker
  only because its driver opens a connection per partition; with the same
  parallelism Grada is 1.2× to 2.3× ahead.
* **Memory**: Grada producing holds 130-520 MB against Java's 0.9-2.3 GB
  per producer.

Where Java is still ahead, it is listed [below](#where-java-is-still-ahead).

## Method

* **Kafka** 3.8.1 (`apache/kafka:3.8.1`): one broker, or three with
  replication factor 3 (reached through toxiproxy, with no faults).
* **Clients**: Java 3.8.1 (the broker image's), librdkafka 2.8.0 (the C
  driver and `rdkafka-perf`), confluent-kafka 2.16.0 (with its bundled
  librdkafka 2.16.0), Grada 0.2.1, brod 4.7.1, kafka_ex 1.2.0.
* **Brokers and clients on separate CPUs**: brokers on 4, clients on the
  rest.
* **Same settings for every producer**: `linger.ms=5`, `batch.size=16384`,
  the scenario's `acks` and compression, and the payload of Java's
  `kafka-producer-perf-test` (random A-Z, the same for every record).
  Idempotence is on by default in Java and Grada, off in librdkafka; it
  needs `acks=all`, so Java and Grada use it only in that scenario.
* **Producing**: every run writes to a fresh topic: 15 M records of 100 B
  (1 M with 1 000 partitions), or 3 M of 1 KB. Java's producer takes about
  12 s with 100 B on the reference machine; each Java run starts a new JVM,
  so its warm-up weighs on the short runs (about 1.4 s with 1 000
  partitions).
* **Consuming**: every consumer reads the same topic per scenario, written
  once by Java's producer, so all read the same batches: 30 M records of
  100 B (15 M with 1 or 1 000 partitions), or 5 M of 1 KB. Each run uses a
  new consumer group.
* **New topics** wait until every partition's leader answers ListOffsets, so
  no client starts on a topic that is still settling.
* **Runs**: a warm-up run, then 5 measured runs on the reference machine
  (3 for the parallel comparisons, and on the M2 Max); the median is
  reported, with min and max in the full reports.
* **CPU and memory**: user + system CPU and peak RSS of the whole client
  process, startup included (`time`).
* Clients that would take minutes per run produce and consume fewer
  records (brod 2 M, kafka_ex and `grada-sync` 3 M, confluent-kafka 5 M,
  kafka-python 200 k).

| Scenario | Records | Partitions | acks | Compression |
|---|---|---:|---|---|
| 100 B | 100 B | 8 | 1 | none |
| 1 KB | 1 KB | 8 | 1 | none |
| 100 B, acks=all | 100 B | 8 | all | none |
| 1 KB, lz4 | 1 KB | 8 | 1 | lz4 |
| 100 B, 1 partition | 100 B | 1 | 1 | none |
| 100 B, 1 000 partitions | 100 B | 1 000 | 1 | none |

### How each client is driven

| Client | Producing | Consuming |
|---|---|---|
| Java | `kafka-producer-perf-test`: `send()` from one thread | `kafka-consumer-perf-test`: one `KafkaConsumer`, one thread |
| librdkafka | a C driver (`librdkafka`) and librdkafka's own `rdkafka_performance` (`rdkafka-perf`) | the C driver polls one message at a time; `rdkafka-perf` uses the batch consumer |
| confluent-kafka | Python, `produce()` and `poll()` | Python, `consume()` |
| Grada | `send/4` from one process | `assign`, one process per partition |
| brod | `brod:produce/5` from 8 processes | one subscriber per partition |
| kafka_ex | synchronous requests of `batch.size` bytes, one task and one client per partition, up to 8 (it has no batching producer) | one client per partition, up to 8 |

kafka-python was measured too, at 5-50 k records/s; it is left out of the
tables.

The parallel comparisons add:

| Client | |
|---|---|
| `java-x4` | 4 `kafka-producer-perf-test` at once, each with a quarter of the records: every record over the slowest one's time |
| `grada-x4` | 4 Grada services, one process sending to each, as 4 Java producers |
| `grada-x8` | 8 processes sending to one service with `connections_per_broker: 4` (`grada-x8c1`: 1) |
| `java-x8` | up to 8 `kafka-consumer-perf-test` in one group |

## Reference machine

A VM with 10 vCPUs of an Intel i5-10500T (a 35 W low-power desktop CPU)
and 11.6 GB, Linux 6.12: brokers on 4 CPUs, clients on the other 6. Compare
clients with each other, not with published numbers.

### One broker (records/s)

| Scenario | Java | librdkafka | rdkafka-perf | confluent-kafka | Grada | brod | kafka_ex |
|---|---:|---:|---:|---:|---:|---:|---:|
| produce 100 B | 1 205 k | 1 184 k | **1 225 k** | 459 k | 1 085 k | 258 k | 1 622 k ¹ |
| produce 1 KB | 224 k | 134 k | 134 k | 129 k | **382 k** | 105 k | 272 k |
| produce 100 B, acks=all | **1 179 k** | 1 172 k | 1 178 k | 460 k | 1 109 k | 258 k | 1 475 k ¹ |
| produce 1 KB, lz4 | 165 k | 155 k | 156 k | 151 k | **541 k** | 118 k | 305 k |
| produce 100 B, 1 partition | 1 052 k | 1 202 k | **1 204 k** | 456 k | 1 038 k | 149 k | 345 k |
| produce 100 B, 1 000 partitions | 726 k | **1 125 k** | 953 k | 433 k | 911 k | 29 k | 709 k |
| consume 100 B | 4 275 k | 318 k | 950 k | 169 k | **10 284 k** | 758 k | 941 k |
| consume 1 KB | 566 k | 1 485 k | 1 498 k | 124 k | **2 974 k** | 908 k | 1 329 k |
| consume 1 KB, lz4 | 611 k | 964 k | 1 008 k | 155 k | **1 929 k** | 681 k | 858 k |
| consume 100 B, 1 partition | **3 964 k** | 316 k | 993 k | 172 k | 3 558 k | 320 k | 284 k |
| consume 100 B, 1 000 partitions | 838 k | 396 k | 998 k | 418 k | **8 685 k** | 266 k | 852 k |

Bold: the fastest, kafka_ex's produce rows aside.

¹ kafka_ex's driver uses 8 clients, so 8 connections to the broker; every
other client here uses one. A broker handles one request per connection at
a time, so on one broker that is a ceiling the others share (Java,
librdkafka and Grada all stop at 1.1-1.2 M). With the same parallelism
Grada makes 1 937 k and 1 926 k ([parallel producing](#parallel-producing)).
kafka_ex wrote every record: the topics held exactly what it reported.

### Three brokers, replication factor 3 (records/s)

| Scenario | Java | librdkafka | rdkafka-perf | confluent-kafka | Grada | brod | kafka_ex |
|---|---:|---:|---:|---:|---:|---:|---:|
| produce 100 B | **910 k** | 811 k | 792 k | 397 k | 905 k | 214 k | 573 k |
| produce 1 KB | **133 k** | 92 k | 91 k | 87 k | 122 k | 67 k | 74 k |
| produce 100 B, acks=all | 575 k | 363 k | 366 k | 325 k | **601 k** | 193 k | 391 k |
| produce 1 KB, lz4 | 117 k | 102 k | 104 k | 99 k | **176 k** | 76 k | 91 k |
| produce 100 B, 1 partition | 473 k | **583 k** | 565 k | 397 k | 456 k | 128 k | 216 k |
| produce 100 B, 1 000 partitions | **613 k** | 289 k | 317 k | 323 k | 419 k ² | 12 k | 227 k |
| consume 100 B | 2 425 k | 223 k | 840 k | 178 k | **6 019 k** | 682 k | 756 k |
| consume 1 KB | 449 k | 585 k | 557 k | 315 k | **727 k** | 504 k | 297 k |
| consume 1 KB, lz4 | 501 k | 640 k | 710 k | 376 k | **837 k** | 449 k | 579 k |
| consume 100 B, 1 partition | 2 298 k | 1 240 k | 1 478 k | 263 k | **2 956 k** | 284 k | 263 k |
| consume 100 B, 1 000 partitions | 1 656 k | 959 k | 1 132 k | 1 030 k | **5 130 k** | 155 k | 729 k |

² Between 307 k and 820 k from run to run; with 8 processes it is a steady
675 k.

### CPU and memory (one broker, 100 B)

| | Java | librdkafka | rdkafka-perf | confluent-kafka | Grada | brod | kafka_ex |
|---|---:|---:|---:|---:|---:|---:|---:|
| produce, CPU µs per record | 1.85 | 1.21 | 0.99 | 2.90 | 2.97 | 17.8 | 3.27 |
| consume, CPU µs per record | 0.40 | 0.98 | 0.95 | 0.92 | 0.57 | 8.20 | 6.36 |
| produce, peak RSS | 943 MB | 813 MB | 541 MB | 244 MB | 130 MB | 684 MB | 943 MB |
| consume, peak RSS | 1 223 MB | 74 MB | 306 MB | 106 MB | 306 MB | 286 MB | 274 MB |

Part of Grada's producing CPU is the BEAM's schedulers spinning while they
wait for work, which the OS counts as CPU. With `+sbwt none +sbwtdcpu none
+sbwtdio none` the same client spends 2.41 µs per record (20 % less) at the
same throughput.

## Parallel producing

Java's perf test sends from one thread, and the `grada` rows from one
process. There the caller sets the pace: one process tops out near 2 M
records/s on an M2 Max, about 500 ns per `send/4`. Two things
lift it:

* **More connections per broker** (`connections_per_broker`): a broker
  handles one request per connection at a time. This matters when one
  broker leads many partitions. A partition always uses the same
  connection, so its order and idempotence are kept.
* **More independent producers**: several Grada services, each with its
  own partition producers and connections, as several Java producers.

### 8 processes on one service (reference machine, records/s)

| Scenario | 1 broker: Java | Grada | **grada-x8** | kafka_ex | 3 brokers: Java | Grada | **grada-x8** |
|---|---:|---:|---:|---:|---:|---:|---:|
| 100 B | 1 179 k | 1 063 k | **1 937 k** | 1 639 k | **920 k** | 849 k | 854 k |
| 1 KB | 220 k | 386 k | **410 k** | 271 k | **127 k** | 122 k | 108 k |
| 100 B, acks=all | 1 168 k | 1 086 k | **1 926 k** | 1 524 k | **579 k** | 562 k | 402 k |
| 1 KB, lz4 | 166 k | **551 k** | 476 k | 307 k | 112 k | **171 k** | 141 k |
| 100 B, 1 partition | 1 055 k | **1 063 k** | 798 k | 345 k | **468 k** | 449 k | 425 k |
| 100 B, 1 000 partitions | 708 k | 885 k | **1 330 k** | 780 k | 629 k | 398 k | **675 k** |

With one broker, 4 connections break the one-connection ceiling: 1.6× Java
with 100 B. With three brokers each broker leads only 2-3 of the 8
partitions; split over 4 connections a request carries a single batch, which
costs most with `acks=all`. And 8 processes sending to the one producer of a
single partition are slower than one: they contend for it.

### Independent producers (M2 Max, records/s)

4 Grada services against 4 Java producers, each with a quarter of the
records:

| Scenario | 1 broker: java-x4 | java-x4, earlier | grada-x4 | 3 brokers: java-x4 | java-x4, earlier | grada-x4 |
|---|---:|---:|---:|---:|---:|---:|
| 100 B | 3 898 k | 3 332 k | **4 573 k** | 1 632 k | 2 197 k | **2 377 k** |
| 1 KB | 476 k | 610 k | **649 k** | 248 k | **291 k** | 217 k |
| 100 B, acks=all | 3 526 k | 4 192 k | **4 593 k** | 1 155 k | **1 518 k** | 1 490 k |
| 1 KB, lz4 | 460 k | 579 k | **1 632 k** | 209 k | 287 k | **497 k** |
| 100 B, 1 partition | 2 513 k | **2 661 k** | 2 486 k | 933 k | 957 k | **1 075 k** |
| 100 B, 1 000 partitions | 657 k | 1 059 k | **1 762 k** | 496 k | 352 k | **1 279 k** |
| CPU µs per record, 100 B | 1.68 | | **1.47** | 3.08 | | **1.96** |
| peak RSS, 100 B | 5 255 MB | | **251 MB** | 9 084 MB | | **314 MB** |

Bold: the fastest of the three. "java-x4, earlier" is the same client an
hour before, in the runs of the [M2 Max tables](#second-machine-m2-max);
the two java-x4 runs differ by up to 60 % (four JVMs share the machine's
cores), Grada's runs by less. In those earlier runs `grada-x8` (8 processes
on one service) was behind java-x4 in 8 cases of 12: several services
scale better than several processes on one.

## Second machine: M2 Max

An Apple M2 Max (8 performance + 4 efficiency cores, 32 GB), with Kafka in
OrbStack's Linux VM (12 CPUs): brokers on 4 of them, Java on the other 8.
The BEAM clients run on macOS, which cannot pin processes, with 8
schedulers (`+S 8`). Java runs in the same VM network as the brokers,
while the BEAM clients reach them through OrbStack's port forwarding, a
step Java does not pay.

| Scenario | 1 broker: Java | Grada | kafka_ex | 3 brokers: Java | Grada | kafka_ex |
|---|---:|---:|---:|---:|---:|---:|
| produce 100 B | **2 010 k** | 1 995 k | 2 163 k ¹ | 1 503 k | **1 675 k** | 1 253 k |
| produce 1 KB | 299 k | **423 k** | 316 k | **231 k** | 199 k | 130 k |
| produce 100 B, acks=all | 1 724 k | **1 988 k** | 2 331 k ¹ | 856 k | **1 374 k** | 887 k |
| produce 1 KB, lz4 | 264 k | **869 k** | 443 k | 207 k | **533 k** | 208 k |
| produce 100 B, 1 partition | 1 300 k | **1 631 k** | 562 k | 522 k | **535 k** | 296 k |
| produce 100 B, 1 000 partitions | 868 k | **905 k** | 1 301 k ¹ | 351 k | **437 k** | 428 k |
| consume 100 B | 5 118 k | **7 630 k** | 3 285 k | 4 312 k | **6 900 k** | 3 169 k |
| consume 1 KB | 731 k | **2 185 k** | 2 182 k | 421 k | 756 k | **803 k** |
| consume 1 KB, lz4 | 631 k | **2 103 k** | 2 098 k | 386 k | 1 233 k | **1 488 k** |
| consume 100 B, 1 partition | **8 897 k** | 5 647 k | 456 k | 2 330 k | **3 286 k** | 364 k |
| consume 100 B, 1 000 partitions | 872 k | **7 895 k** | 3 609 k | 2 115 k | **4 332 k** | 2 530 k |

¹ 8 processes and 8 connections, against one for Java and Grada.

## Several Java consumers

Java's perf test consumes from one thread. `java-x8` runs up to 8 Java
consumers in one group (every record over the slowest one's fetch time),
against Grada's one service (records/s):

| Consume | Reference, 1 broker: java-x8 | Grada | 3 brokers: java-x8 | Grada | M2 Max, 1 broker: java-x8 | Grada | 3 brokers: java-x8 | Grada |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 B | 1 159 k | **10 284 k** | 2 191 k | **6 019 k** | 1 624 k | **7 630 k** | 2 833 k | **6 900 k** |
| 1 KB | 177 k | **2 974 k** | 374 k | **727 k** | 222 k | **2 185 k** | 279 k | **756 k** |
| 1 KB, lz4 | 188 k | **1 929 k** | 296 k | **837 k** | 214 k | **2 103 k** | 282 k | **1 233 k** |
| 100 B, 1 partition | **3 913 k** | 3 558 k | 2 521 k | **2 956 k** | **8 287 k** | 5 647 k | 3 057 k | **3 286 k** |
| 100 B, 1 000 partitions | 3 304 k | **8 685 k** | 2 618 k | **5 130 k** | 7 589 k | **7 895 k** | **8 693 k** | 4 332 k |

With 8 partitions, 8 consumers wait for the slowest and are slower than
one; with 1 000 partitions they scale, and on the M2 Max with three brokers
they are 2× Grada.

## Where Java is still ahead

* **Producing 1 KB on three brokers**: Java is 9-16 % ahead from one
  process, and up to 34 % from four.
* **Consuming 1 000 partitions with 8 consumers**: on the M2 Max with
  three brokers, java-x8 is 2× Grada.
* **Consuming one partition on one broker**: Java is 10 % ahead on the
  reference machine and 1.6× on the M2 Max. A single partition is decoded
  by one process, where Grada's parallel decoding does not help.
* **Producing to 1 000 partitions on three brokers from one process**:
  Java's 613 k against Grada's 419 k, which varies a lot from run to run;
  with several processes Grada is ahead.
* **librdkafka produces to one partition faster** than Java and Grada on
  the reference machine (1.2 M against 1.05 M).

## How Grada got there

The benchmarks drove most of the producer and consumer design. Against the
first long run
([2026-10-26](https://github.com/netkubes/grada/blob/main/bench/results/2026-10-26-fair-1broker.md),
Grada 0.1.2), one broker, reference machine. The method changed since (10 M
records of 100 B, 500 k with 1 000 partitions; each consumer read its own
topic), so only the large gaps mean something:

| | October | Now |
|---|---:|---:|
| produce 100 B, 8 partitions | 868 k | 1 085 k |
| produce 100 B, 1 partition | 67 k | 1 038 k |
| produce 100 B, 1 partition: client memory | 855 MB | 215 MB |
| consume 100 B, 1 000 partitions | 1 133 k | 8 685 k |

* **One sender per broker**: every ready partition of a broker in one
  Produce request, as Java; it gets the next batch of every partition while
  a request is in flight, so `acks=all` requests carry several batches.
* **Batches the size of Java's**: a record that would not fit in
  `batch_size` (header included) starts the next batch.
* **A full buffer off the GC heap**: closed batches are one binary each
  and producers keep their mailbox off the heap, so a caller faster than
  Kafka costs the garbage collector nothing.
* **`send/4` waits for room**, not for its own record's acknowledgement,
  when `buffer_memory` is full.
* **Acknowledgements as priority messages** (EEP 76): they reach a busy
  partition producer ahead of the records queued for it.
* **One fetcher per broker** with fetch sessions (KIP-227), reading ahead
  within `fetch_max_bytes`; records decoded straight into
  `Grada.ConsumerRecord` structs; consumers that hibernate when idle.

## Running them

[`bench/`](https://github.com/netkubes/grada/tree/main/bench) has one
driver per client, with the same command line and the same JSON output, and
`bench/run.py`, which pins brokers and clients to CPUs (on Linux), runs the
scenarios and writes `bench/results/<date>.md`:

```bash
bench/setup.sh            # once (Debian/Ubuntu): the clients and their environments
bench/fair.sh             # the reference tables: every client, 1 broker, then 3

# or by hand, one broker:
KAFKA_VERSION=3.8.1 docker compose -f test/integration/docker-compose.yml up -d --wait
bench/run.py --runs 3 --clients java java-x4 grada grada-x4

# three brokers (replication factor 3):
KAFKA_VERSION=3.8.1 docker compose -f test/cluster/docker-compose.yml up -d --wait
bench/run.py --runs 3 --brokers localhost:29091,localhost:29092,localhost:29093 \
  --container kafka1 --replication 3 --broker-containers kafka1 kafka2 kafka3 toxiproxy
```

On macOS the BEAM clients cannot be pinned: `--client-cpus` sets how many
schedulers they get (the M2 Max runs used `--client-cpus 4-11`).

[`bench/README.md`](https://github.com/netkubes/grada/blob/main/bench/README.md)
describes the method in detail, and
[`bench/RESULTS.md`](https://github.com/netkubes/grada/blob/main/bench/RESULTS.md)
lists every report with the command that produced it, each run's minimum
and maximum, latencies, CPU and memory.

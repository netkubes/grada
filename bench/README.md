# Benchmarks

Same broker, same topics and payloads for every client:

| Client | Driver |
|---|---|
| Java (reference) | `kafka-producer-perf-test` / `kafka-consumer-perf-test` in `apache/kafka` |
| librdkafka (C) | `c/bench.c`, and librdkafka's own `rdkafka_performance` (`rdkafka-perf`, built by `setup.sh`) |
| confluent-kafka (Python on librdkafka), kafka-python (pure Python) | `python/bench.py` |
| Grada, brod (Erlang), kafka_ex (Elixir) | `beam/` (`--client grada\|brod\|kafka_ex`) |

Every driver takes `produce|consume --brokers --topic --messages --size --acks
--linger-ms --batch-size --compression` and prints one JSON line
(`msgs_per_sec`, `mb_per_sec`, `p50_ms`/`p99_ms` produce ack latency, `errors`).
Consumers time from their first record, so group joins do not count.

```bash
bench/setup.sh                                   # once, on the benchmark host (Debian/Ubuntu)
KAFKA_VERSION=3.8.1 docker compose -f test/integration/docker-compose.yml up -d --wait
bench/run.py --runs 3                            # bench/results/<date>.md + .json
```

Three brokers (`test/cluster/docker-compose.yml`) need `--brokers
localhost:29091,localhost:29092,localhost:29093 --container kafka1
--replication 3 --broker-containers kafka1 kafka2 kafka3 toxiproxy`;
`RESULTS.md` gives the command of every report. On macOS (Docker in a VM)
clients cannot be pinned, and `--client-cpus` sets the BEAM's schedulers.

`run.py` pins the broker container and the clients to separate CPUs
(`--broker-cpus`, `--client-cpus`), runs a warm-up plus `--runs` measured runs
per scenario and client, and reports the median. A new topic waits until every
partition's leader answers ListOffsets, so no client starts on a topic still
settling.

- **Producing**: each run writes to a fresh topic (Java's producer takes
  about 12 s with 100 B on the reference machine; each Java run is a new
  JVM, so its warm-up weighs on the 1 000-partition runs). Producers use the
  same settings everywhere: `linger.ms=5`, `batch.size=16384`, the scenario's
  `acks` and compression (brod: `max_linger_ms` 5 and `max_linger_count`, the
  records that fill a batch; without a count brod never lingers).
  Java's producer test sends from one thread, and `grada` from one process,
  one record at a time: there the caller sets the pace (about 2 M records/s
  for Grada on an M2 Max). brod and kafka_ex send from 8 processes, and so
  does `grada-x8`, with 4 connections per broker (`--callers 8 --connections
  4`): a broker handles one request per connection at a time, which caps
  one-connection clients on a single broker.
- **Consuming**: every consumer reads the same topic per scenario, written once
  by Java's producer, so all read the same batches; each run uses a new group.
  `java-x8` is up to 8 Java consumers in one group, as one `KafkaConsumer` is
  one thread while Grada, brod and kafka_ex read partitions in parallel: every
  record over the slowest consumer's fetch time.
- **brod and kafka_ex**: one subscriber per partition (brod), one client per
  partition, up to 8 (kafka_ex): a single one would serialize the partitions.
  kafka_ex has no batching producer, so its driver hands it requests of
  `batch.size` bytes built by the application, one task per partition (8
  connections on 8 partitions).
- Grada's driver waits for each partition's last record with one more
  `send_sync/4` per partition, not counted (8 records in millions).
- Clients that would take minutes per run are capped (`CAPS` in `run.py`).

`fair.sh` runs every scenario on one broker, then on 3 brokers with RF=3,
with the client set of the reference reports (`CLIENTS` replaces it).

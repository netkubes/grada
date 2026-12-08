# Grada

[![CI](https://github.com/netkubes/grada/actions/workflows/ci.yml/badge.svg)](https://github.com/netkubes/grada/actions/workflows/ci.yml)
[![Hex.pm](https://img.shields.io/hexpm/v/grada.svg)](https://hex.pm/packages/grada)
[![Docs](https://img.shields.io/badge/hex-docs-blue.svg)](https://hexdocs.pm/grada)
[![License](https://img.shields.io/hexpm/l/grada.svg)](https://github.com/netkubes/grada/blob/main/LICENSE)

A full-featured Kafka client in pure Elixir, built to match the speed of the
Java and C clients while keeping OTP's clean structure, low memory footprint,
and fault isolation. It speaks the Kafka protocol itself (33 APIs, flexible
versions) with one required dependency (`:telemetry`) and no native code
required.

## Why Grada

- **Clean pure-Elixir OTP structure**: ~14k LOC in 30 modules and one
  required dependency (`:telemetry`) — no `brod`/`kafka_protocol` or
  `kayrock` stack underneath, no mandatory C toolchain or NIFs, no Erlang
  records. One supervision tree per client (`Grada.ServiceSup`), one process
  per partition, one sender and one fetcher per broker, and ordered
  reverse shutdown.
- **Easy to use, familiar Kafka semantics**: one `use Grada` module under
  your supervisor handles producing, consuming, and administration. Names,
  defaults, partitioning (`murmur2` + sticky), idempotence, retries, and
  group assignors follow the Java client (`linger.ms` → `linger_ms`), so
  Grada and Java clients interoperate cleanly in the same cluster and
  consumer groups.
- **Native-class speed, a fraction of the memory**: around Java's speed
  producing from one process, up to 3.3× ahead with compression and ahead in
  9/12 parallel producing scenarios, 1.6× to 10× faster than one Java
  consumer across multiple partitions, and 1.8×–35× faster than `brod` —
  using 130–523 MB RSS where Java takes 0.9–2.3 GB (and ~1/20th the RAM when
  scaling parallel producers).
- **Resilient by design and verified against Kafka**: per-partition OTP
  process isolation (a failing or slow partition cannot crash the VM or
  stall other partitions), bounded off-heap buffers without JVM GC pauses,
  356 byte-for-byte golden wire tests against `kafka-clients`, 9 broker
  fault-injection scenarios (0 acknowledged records lost and 0 send errors,
  compared side by side with Java), and 21/21 of Apache Kafka's own system
  tests (ducktape).

## Benchmarks at a glance

Median throughput (records/sec) on a Linux VM (Kafka 3.8.1, 4 broker CPUs /
6 client CPUs, 1 broker / 3 brokers). Full methodology, CPU/record, parallel
runs, and second-machine results are in [Benchmarks](guides/benchmarks.md).

| Scenario (1B / 3B) | Java | `rdkafka-perf` (C) | **Grada** | `brod` | `kafka_ex` |
|---|---:|---:|---:|---:|---:|
| Produce 100 B | 1 205 k / 910 k | 1 225 k / 792 k | **1 085 k / 905 k** | 258 k / 214 k | 1 622 k¹ / 573 k |
| Produce 1 KB `lz4` | 165 k / 117 k | 156 k / 104 k | **541 k / 176 k** | 118 k / 76 k | 305 k / 91 k |
| Produce 100 B, 1 000 part. | 726 k / 613 k | 953 k / 317 k | **911 k / 419 k** | 29 k / 12 k | 709 k / 227 k |
| Consume 100 B, 8 part. | 4 275 k / 2 425 k | 950 k / 840 k | **10 284 k / 6 019 k** | 758 k / 682 k | 941 k / 756 k |
| Consume 100 B, 1 000 part. | 838 k / 1 656 k | 998 k / 1 132 k | **8 685 k / 5 130 k** | 266 k / 155 k | 852 k / 729 k |
| Peak RSS (single producer) | 918 MB – 2.31 GB | — | **130 – 523 MB** | 523 – 816 MB | 548 – 949 MB |

¹ `kafka_ex` uses 8 connections; with 4 connections (`grada-x8`), Grada
reaches **1 937 k** (1.2×–2.3× ahead of `kafka_ex`). Benchmarks enable the
optional `crc32cer` NIF (and `lz4b` for `lz4`). Where native clients stay
ahead: single-partition 100 B produce (`rdkafka-perf`), single-partition
consume on 1 broker (Java), and lower CPU per 100 B record from a single
process.

## Features

### Producing

- Async batched `send/4` (with optional per-record callback) and synchronous
  `send_sync/4` returning `%Grada.RecordMetadata{}`.
- Idempotent producer on by default with `acks: :all` (sequence numbers and
  KIP-360 epoch bump), configurable `acks` (`0`, `1`, `:all`), and pipelined
  in-flight requests (`max_in_flight_requests_per_connection`).
- Java-compatible partitioning: `murmur2` by key, sticky and adaptive
  partitioning without a key (per-scheduler counters), explicit partition
  override, record headers, and custom timestamps.
- Shared `buffer_memory` backpressure across all partitions, `batch_size` /
  `linger_ms` batching, retries of retriable and transport errors up to
  `delivery_timeout_ms`, per-broker `Grada.Sender` (`connections_per_broker`
  for parallel broker connections), off-heap closed batches, and OTP 28
  priority acknowledgements (EEP 76).
- Compression: `:none`, `:gzip` (OTP `:zlib`, no extra dependency),
  `:snappy` (xerial and raw), `:lz4` (frame), and `:zstd` (including
  streaming and concatenated frames), with configurable levels.

### Consuming & Consumer Groups

- Manual partition assignment (`assign` config or `Grada.Consumer.start/4`),
  one-shot `fetch/5`, and consumer groups (`subscribe/3`), running one
  process per partition in parallel.
- Per-record (`handle_record/1`) or per-batch (`handle_records/3`) callbacks,
  plus `after_poll/3` and `on_commit/4`; live `seek/4`, per-partition
  `pause/4` / resume, and client-wide `pause/3`.
- Range, round-robin, and **cooperative-sticky** (KIP-429 incremental
  rebalance) assignors; static membership (`group_instance_id`), rebalance
  listeners, `max_poll_interval_ms` stuck-worker detection, automatic worker
  restarts, and automatic rebalance when subscribed topics appear or gain
  partitions.
- Auto-commit (`enable_auto_commit`, `auto_commit_interval_ms`, final commit
  on stop and rebalance) or explicit `:commit` from callbacks; start
  positions `:earliest`, `:latest`, `:committed`, or an exact offset;
  `auto_offset_reset`; `read_committed` isolation by default (skipping
  aborted transactions).
- Per-broker `Grada.Fetcher` with KIP-227 incremental fetch sessions, shared
  `fetch_max_bytes` backpressure, and idle consumer hibernation.
- Offset inspection: `beginning_offsets/3`, `end_offsets/3`,
  `offsets_for_times/4`, and `committed/4`.

### Administration (`Grada.Admin`)

Full admin API matching Java's `Admin`:

- **Topics & partitions**: `create_topic/3`, `delete_topic/3`,
  `describe_topic/3`, `create_partitions/3`, `delete_records/3`.
- **Configs & brokers**: `describe_configs/2`,
  `incremental_alter_configs/2`, `describe_log_dirs/2`, `elect_leaders/3`,
  `list_partition_reassignments/2`, `alter_partition_reassignments/2`.
- **Consumer groups**: `list_consumer_groups/2`,
  `describe_consumer_groups/2`, `list_consumer_group_offsets/2`,
  `list_consumer_group_lag/2`, `alter_consumer_group_offsets/3`,
  `delete_consumer_group_offsets/3`, `remove_members_from_consumer_group/3`,
  `delete_consumer_groups/2`.
- **ACLs & quotas**: `describe_acls/2`, `create_acls/2`, `delete_acls/2`,
  `describe_client_quotas/3`, `alter_client_quotas/2`.

### Security & Networking

- TLS (`:ssl`, `:sasl_ssl`) with peer verification, HTTPS hostname matching,
  and the OS CA store enabled by default (`ssl_verify: true`), custom
  `socket_opts`, and RFC 6066 SNI.
- SASL `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, and `OAUTHBEARER`
  (RFC 7628), with connection draining and renewal before broker session
  expiry.
- Multi-cluster support (each `use Grada` module is an isolated client),
  IPv4 and IPv6, exponential reconnect backoff with jitter, broker quota
  throttling (KIP-219), and non-blocking startup when brokers are initially
  unreachable.

### Protocol, Observability & Verification

- 33 Kafka APIs with KIP-482 flexible versions negotiated per broker
  (`ApiVersions`), up to Produce v11 and Fetch v12; pure-Elixir CRC32-C with
  optional `crc32cer` acceleration; tested on Kafka 3.8.1 and 4.1.1.
- `:telemetry` events on batches, requests, deliveries, commits, rebalances,
  throttling, and connections; `Grada.Telemetry.metrics/0`
  (`Telemetry.Metrics`) for Prometheus or LiveDashboard; live `status/1`.
- Checked byte for byte against `kafka-clients` (356 golden cases), property
  tests on corrupt/truncated batches, 9 broker fault-injection scenarios
  (0 acknowledged records lost, 0 send errors), and 21/21 Kafka system tests
  (ducktape).

Not implemented: transactions (exactly-once), the KIP-848 consumer
protocol, SASL GSSAPI (Kerberos) and AWS MSK IAM. See
[Limitations](guides/limitations.md) and the
[Roadmap](https://github.com/netkubes/grada/blob/main/docs/ROADMAP.md).

## Installation

```elixir
def deps do
  [
    {:grada, "~> 0.2"},
    # optional: a compression codec (gzip needs nothing), a faster CRC32-C
    {:ezstd, "~> 1.2"},
    {:crc32cer, "~> 1.1"}
  ]
end
```

The other optional NIFs (snappy, lz4, `telemetry_metrics`) are in
[Installation](guides/installation.md); `lz4b` is GPL-3.0-or-later, unlike
Grada (Apache-2.0). Elixir 1.17 or later.

## Quick start

```elixir
defmodule MyClient do
  use Grada

  @impl true
  def handle_record(%Grada.ConsumerRecord{offset: offset, value: value}) do
    IO.inspect({offset, value})
    :ok
  end

  # commit after the records of each fetch
  @impl true
  def after_poll(_topic, _partition, _next_offset), do: :commit
end

# in your application's children
{MyClient, bootstrap_servers: ["localhost:9092"]}

:ok = MyClient.create_topic("events", num_partitions: 8)

# produce
:ok = MyClient.send("events", "hello", key: "user-1")
{:ok, %Grada.RecordMetadata{offset: offset}} = MyClient.send_sync("events", "hello", key: "user-1")

# consume as a member of a group
{:ok, _member} = MyClient.subscribe(["events"], group_id: "my-service")
```

The [Quick Start](guides/quick-start.md), the tutorial
[Your First Grada App](guides/tutorials/first-app.md) and the
[Cheatsheet](guides/cheatsheet.cheatmd) go further. Options follow the Java
client (`linger.ms` is `linger_ms`): see the
[Configuration Reference](guides/configuration-reference.md).

## Documentation

On [HexDocs](https://hexdocs.pm/grada), or built locally with `mix docs`.

### Getting started & tutorials

| Guide | Topic |
|---|---|
| [Introduction](guides/introduction.md) | What Grada is and is not |
| [Installation](guides/installation.md) | Dependency, optional NIFs and their licences, requirements |
| [Quick Start](guides/quick-start.md) | First produce / fetch / subscribe |
| [Cheatsheet](guides/cheatsheet.cheatmd) | The common calls on one page |
| [Your First Grada App](guides/tutorials/first-app.md) | Tutorial: produce, consume and fetch ([`examples/hello_kafka`](https://github.com/netkubes/grada/tree/main/examples/hello_kafka)) |
| [A Consumer Group Service](guides/tutorials/consumer-group-service.md) | Tutorial: groups, commits, rebalances ([`examples/order_processor`](https://github.com/netkubes/grada/tree/main/examples/order_processor)) |
| [Exploring a Cluster](https://github.com/netkubes/grada/blob/main/examples/cluster_explorer.livemd) | Livebook: topics, records, groups, configs, status |

### Core concepts

| Guide | Topic |
|---|---|
| [Configuration](guides/configuration.md) | Options, multi-cluster, pause |
| [Producing](guides/producing.md) | Batching, acks, partitioner |
| [Consuming](guides/consuming.md) | Consumers and callbacks |
| [Compression](guides/compression.md) | Codecs, levels and their optional dependencies |
| [Offsets & Groups](guides/offsets-and-groups.md) | Stored offsets, rebalance, `subscribe` |
| [TLS & Security](guides/tls.md) | Peer verification, SASL, socket opts |
| [Administration](guides/administration.md) | `Grada.Admin`: configs, groups, ACLs, quotas |
| [Monitoring](guides/monitoring.md) | Telemetry, metrics, `status/1` |

### How-to guides & reference

| Guide | Topic |
|---|---|
| [Handling Errors](guides/howto/handling-errors.md) | Final errors, poison records, dead letter topics |
| [Testing Your App](guides/howto/testing-your-app.md) | Callbacks, boundaries and a real broker in tests |
| [Performance Tuning](guides/howto/performance-tuning.md) | Throughput, latency, memory and CPU knobs |
| [Running in Production](guides/howto/production.md) | Security, supervision, shutdown, deploys, alerts |
| [Coming from the Java Client](guides/howto/from-java.md) · [from brod](guides/howto/from-brod.md) | API and config mappings |
| [Configuration Reference](guides/configuration-reference.md) | Every option and its default |
| [Telemetry Reference](guides/telemetry.md) | Every event and metric |
| [Errors](guides/errors.md) | Error reasons and what Grada retries |
| [Limitations](guides/limitations.md) | Explicit non-goals |

### Testing, benchmarks & internals

| Guide | Topic |
|---|---|
| [Benchmarks](guides/benchmarks.md) | Throughput, CPU and memory against Java, librdkafka, brod and kafka_ex, on two machines |
| [Test Suite](guides/testing/test-suite.md) | Every level of tests, from unit to the Java client's bytes |
| [Fault Injection](guides/testing/fault-injection.md) | Brokers killed, paused and isolated: 0 records lost, against Java |
| [Kafka System Tests](guides/testing/kafka-system-tests.md) | Kafka's own client tests (ducktape) with Grada: 21/21 |
| [Architecture](guides/architecture.md) | Supervision tree and data flows |
| [Kafka Protocol](guides/protocol.md) | Versions and message formats |

What comes next is in the
[Roadmap](https://github.com/netkubes/grada/blob/main/docs/ROADMAP.md).

## Status

Version `0.2.3`; 0.2.1 was the first public release. A similar Erlang codebase has
been in production for years; Grada itself is younger. Its tests range from
unit and property tests and byte-for-byte checks against the Java client for
every protocol version, to integration tests on Kafka 3.8.1 and 4.1.1, fault
injection on a 3-broker cluster (no acknowledged record lost) and Kafka's
own system tests (21/21): see [Test Suite](guides/testing/test-suite.md) and
[Benchmarks](guides/benchmarks.md).

## License

Copyright 2021-2026 NetKubes. Licensed under the
[Apache License, Version 2.0](https://github.com/netkubes/grada/blob/main/LICENSE).

# Grada

[![CI](https://github.com/netkubes/grada/actions/workflows/ci.yml/badge.svg)](https://github.com/netkubes/grada/actions/workflows/ci.yml)
[![Hex.pm](https://img.shields.io/hexpm/v/grada.svg)](https://hex.pm/packages/grada)
[![Docs](https://img.shields.io/badge/hex-docs-blue.svg)](https://hexdocs.pm/grada)
[![License](https://img.shields.io/hexpm/l/grada.svg)](https://github.com/netkubes/grada/blob/main/LICENSE)

A Kafka client in pure Elixir, with the Java client's names, defaults and
behaviour, and its speed: about Java's producing from one process, ahead
of it with compression and mostly ahead from several processes, and 1.6×
to 10× faster than one Java consumer reading several partitions
([Benchmarks](guides/benchmarks.md)). It speaks the Kafka protocol itself,
with no other Kafka library and no native code required.

## Features

- **Producing**: `send/4` (batched, without waiting) and `send_sync/4`;
  idempotent by default; Java's partitioning; retries within
  `delivery_timeout_ms`; gzip, snappy, lz4 and zstd
- **Consuming**: assigned partitions or consumer groups (`subscribe/3`),
  one process per partition, in parallel; range, round-robin and
  cooperative-sticky assignors, static membership; auto-commit as Java,
  or commits after processing
- **Admin** (`Grada.Admin`, as Java's `Admin`): topics, configs, partitions,
  records, groups and their lag, ACLs, quotas, leader elections,
  reassignments, log dirs
- **Security**: TLS with verification by default; SASL PLAIN,
  SCRAM-SHA-256/512 and OAUTHBEARER
- **Observability**: `:telemetry` events, `Telemetry.Metrics` definitions
  for Prometheus or LiveDashboard, and `status/1`
- **Protocol**: recent versions of every API, flexible versions
  (KIP-482), negotiated per broker, checked byte for byte against the Java
  client; tested on Kafka 3.8 and 4.1, under broker failures, and with
  Kafka's own system tests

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
    {:crc32cer, "~> 0.1.10"}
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

| Guide | Topic |
|---|---|
| [Introduction](guides/introduction.md) | What Grada is and is not |
| [Installation](guides/installation.md) | Dependency, optional NIFs and their licences, requirements |
| [Quick Start](guides/quick-start.md) | First produce / fetch / subscribe |
| [Your First Grada App](guides/tutorials/first-app.md) | Tutorial: produce, consume and fetch ([`examples/hello_kafka`](https://github.com/netkubes/grada/tree/main/examples/hello_kafka)) |
| [A Consumer Group Service](guides/tutorials/consumer-group-service.md) | Tutorial: groups, commits, rebalances ([`examples/order_processor`](https://github.com/netkubes/grada/tree/main/examples/order_processor)) |
| [Exploring a Cluster](https://github.com/netkubes/grada/blob/main/examples/cluster_explorer.livemd) | Livebook: topics, records, groups, configs, status |
| [Configuration](guides/configuration.md) | Options, multi-cluster, pause |
| [Producing](guides/producing.md) | Batching, acks, partitioner |
| [Consuming](guides/consuming.md) | Consumers and callbacks |
| [Compression](guides/compression.md) | Codecs, levels and their optional dependencies |
| [Offsets & Groups](guides/offsets-and-groups.md) | Stored offsets, rebalance, `subscribe` |
| [TLS & Security](guides/tls.md) | Peer verification, socket opts |
| [Architecture](guides/architecture.md) | Supervision tree and data flows |
| [Kafka Protocol](guides/protocol.md) | Versions and message formats |
| [Limitations](guides/limitations.md) | Explicit non-goals |
| [Administration](guides/administration.md) | `Grada.Admin`: configs, groups, ACLs, quotas |
| [Monitoring](guides/monitoring.md) | Telemetry, metrics, `status/1` |
| [Cheatsheet](guides/cheatsheet.cheatmd) | The common calls on one page |
| [Handling Errors](guides/howto/handling-errors.md) | Final errors, poison records, dead letter topics |
| [Testing Your App](guides/howto/testing-your-app.md) | Callbacks, boundaries and a real broker in tests |
| [Performance Tuning](guides/howto/performance-tuning.md) | Throughput, latency, memory and CPU knobs |
| [Running in Production](guides/howto/production.md) | Security, supervision, shutdown, deploys, alerts |
| [Coming from the Java Client](guides/howto/from-java.md) · [from brod](guides/howto/from-brod.md) | API and config mappings |
| [Configuration Reference](guides/configuration-reference.md) | Every option and its default |
| [Telemetry Reference](guides/telemetry.md) | Every event and metric |
| [Errors](guides/errors.md) | Error reasons and what Grada retries |
| [Test Suite](guides/testing/test-suite.md) | Every level of tests, from unit to the Java client's bytes |
| [Fault Injection](guides/testing/fault-injection.md) | Brokers killed, paused and isolated: 0 records lost, against Java |
| [Kafka System Tests](guides/testing/kafka-system-tests.md) | Kafka's own client tests (ducktape) with Grada: 21/21 |
| [Benchmarks](guides/benchmarks.md) | Throughput, CPU and memory against Java, librdkafka, brod and kafka_ex, on two machines |

What comes next is in the
[Roadmap](https://github.com/netkubes/grada/blob/main/docs/ROADMAP.md).

## Status

Version `0.2.2`; 0.2.1 was the first public release. A similar Erlang codebase has
been in production for years; Grada itself is younger. Its tests range from
unit and property tests and byte-for-byte checks against the Java client for
every protocol version, to integration tests on Kafka 3.8.1 and 4.1.1, fault
injection on a 3-broker cluster (no acknowledged record lost) and Kafka's
own system tests (21/21): see [Test Suite](guides/testing/test-suite.md) and
[Benchmarks](guides/benchmarks.md).

## License

Copyright 2021-2026 NetKubes. Licensed under the
[Apache License, Version 2.0](https://github.com/netkubes/grada/blob/main/LICENSE).

# Introduction

Grada is a full-featured Kafka client written in pure Elixir, with one
required dependency (`:telemetry`), no native code required, and no other
Kafka library underneath: it speaks the Kafka protocol itself across 33 APIs.

It is designed around two goals:

1. **Familiar Java-client semantics**: the same names, defaults and
   behaviour where it matters (partitioning, idempotence, consumer groups,
   retries, `Grada.Admin`), wrapped in a single `use Grada` module and
   idiomatic Elixir structs.
2. **Native-class speed with OTP resilience**: around a million records per
   second produced from one process, several million consumed in parallel,
   and 10×–20× less memory than the JVM ([Benchmarks](benchmarks.md)) — with
   per-partition process isolation, bounded off-heap buffers, and no native
   crashes in the core client.

## At a glance

```elixir
defmodule MyClient do
  use Grada

  @impl true
  def handle_record(%Grada.ConsumerRecord{offset: offset, value: value}) do
    IO.inspect({offset, value})
    :ok
  end
end

# Under your application supervisor
{MyClient, bootstrap_servers: ["localhost:9092"]}

:ok = MyClient.send("events", "hello", key: "user-1")
{:ok, %Grada.RecordMetadata{offset: offset}} = MyClient.send_sync("events", "hello", key: "user-1")
{:ok, _member} = MyClient.subscribe(["events"], group_id: "my-service")
```

## What it does

- **Producing** with batching, compression, idempotence (on by default) and
  retries within `delivery_timeout_ms`; `send/4` without waiting or
  `send_sync/4` for the acknowledgement
- **Consuming** assigned partitions or as a member of a **consumer group**:
  range, round-robin and cooperative-sticky assignors, static membership,
  auto-commit as Java, or commits after processing; one process per
  partition, in parallel
- **Offsets**: beginning, end, by time, committed
- **Administration**: topics, configs, partitions, records, groups and lag,
  ACLs, quotas, leader elections, reassignments, log dirs (`Grada.Admin`)
- **Security**: TLS with verification by default, SASL PLAIN,
  SCRAM-SHA-256/512 and OAUTHBEARER
- **Observability**: `:telemetry` events, `Telemetry.Metrics` definitions
  for Prometheus or LiveDashboard, and `status/1`
- **Several clusters** at once: each `use Grada` module is its own client

It is tested against the Java client's bytes (356 golden cases), on Kafka
3.8 and 4.1, under broker failures (0 acknowledged records lost, 0 send
errors), and with Kafka's own system tests (21/21 ducktape): see
[Test Suite](testing/test-suite.md).

## What it does not do

| Missing | Notes |
|---|---|
| Transactions (exactly-once) | Consuming skips aborted records (`read_committed`) |
| KIP-848 consumer protocol | The classic group protocol, as most clients use today |
| SASL GSSAPI (Kerberos), AWS MSK IAM | PLAIN, SCRAM and OAUTHBEARER are supported |
| Serializers | Keys and values are binaries: encode them yourself |

See [Limitations](limitations.md).

## Mental model

```mermaid
flowchart TB
    App[Your application] --> Client["MyClient (use Grada)"]
    Client --> Producers[Producer per partition]
    Client --> Consumers[Consumer per partition]
    Client --> Admin[Admin and metadata]
    Producers --> Senders[Sender per broker]
    Consumers --> Fetchers[Fetcher per broker]
    Senders --> Kafka[(Kafka brokers)]
    Fetchers --> Kafka
    Admin --> Kafka
```

A **client** (a service) is a module that calls `use Grada`: one
client of one cluster, started by your supervisor. You call its
functions (`MyClient.send/3`, `MyClient.subscribe/2`...) and it calls
yours with the records it consumes (`handle_record/1`). Each partition you
produce to or consume has its own process, and each broker one sender and
one fetcher that batch the work of its partitions, as the Java client
does. [Architecture](architecture.md) has the details.

## Where to go next

1. [Installation](installation.md)
2. [Quick Start](quick-start.md), or the tutorial
   [Your First Grada App](tutorials/first-app.md)
3. [Configuration](configuration.md) and the
   [Configuration Reference](configuration-reference.md)
4. [Coming from the Java Client](howto/from-java.md) or
   [from brod](howto/from-brod.md)

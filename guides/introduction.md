# Introduction

Grada is a Kafka client written in Elixir, with no native code required
and no other Kafka library underneath: it speaks the Kafka protocol
itself. It follows the Java client: the same names, defaults and
behaviour where it matters (partitioning, idempotence, consumer groups,
retries), and about the same speed: around a million records per second
produced from one process, and several million consumed
([Benchmarks](benchmarks.md)).

## What it does

- **Producing** with batching, compression, idempotence (on by default) and
  retries within `delivery_timeout_ms`; `send/4` without waiting or
  `send_sync/4` for the acknowledgement
- **Consuming** assigned partitions or as a member of a **consumer group**:
  range, round-robin and cooperative-sticky assignors, static membership,
  auto-commit as Java, or commits after processing; one process per
  partition, in parallel
- **Offsets**: beginning, end, by time, committed
- **Administration**: topics, configs, partitions, records, groups, ACLs,
  quotas, leader elections, reassignments, log dirs (`Grada.Admin`)
- **Security**: TLS with verification by default, SASL PLAIN,
  SCRAM-SHA-256/512 and OAUTHBEARER
- **Observability**: `:telemetry` events, `Telemetry.Metrics` definitions
  for Prometheus or LiveDashboard, and `status/1`
- **Several clusters** at once: each `use Grada` module is its own client

It is tested against the Java client's bytes, on Kafka 3.8 and 4.1, under
broker failures, and with Kafka's own system tests
([Test Suite](testing/test-suite.md)).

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

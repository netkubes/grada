# Limitations

This page lists what Grada does **not** do, and what that means for
production use.

## Protocol and features

| Area | Status |
|---|---|
| Compression (gzip / snappy / lz4 / zstd) | **Yes** — see [Compression](compression.md) |
| SASL | **Yes** — PLAIN, SCRAM-SHA-256/512, OAUTHBEARER; **no** GSSAPI (Kerberos) or AWS MSK IAM |
| Idempotent producer | **Yes** (default with `acks: :all`) |
| Transactional producer (exactly-once) | **No** — consuming is read_committed by default (aborted records skipped) |
| Flexible versions (KIP-482) | **Yes** — recent versions of every API (all that Kafka 4 accepts), negotiated per broker |
| AdminClient | **Yes** — topics, configs, partitions, elections, reassignments, log dirs, records, groups, ACLs, quotas ([`Grada.Admin`](`Grada.Admin`)); **no** delegation tokens, features, transactions, replica log dir moves |
| Assignors | range, round-robin, cooperative-sticky (incremental rebalance); **no** eager sticky |
| Static membership (`group_instance_id`) | **Yes** |
| Auto-commit (`enable_auto_commit`) | **Yes** for group members (`subscribe/3`, default on); partitions of `assign` commit only when a callback returns `:commit` |
| KIP-848 consumer protocol | **No** — classic Join/Sync/Heartbeat |
| Telemetry / metrics | `:telemetry` events per batch and request, `Telemetry.Metrics` definitions and gauges (`Grada.Telemetry`), `status/1`; no Java-style metrics registry (JMX) |
| Fetch sessions / one fetch per broker | **Yes** — `Grada.Fetcher`, one connection and one incremental Fetch (KIP-227) per broker |

## Operational caveats

### Temporary children

Connections, producers, and consumers use `restart: :temporary`. After a
crash they are **not** restarted by the supervisor. Producers come back on
the next produce; consumers of the `assign` config on the next metadata
refresh (up to `metadata_max_age_ms`), a group member's on its next
rebalance, and those of `Grada.Consumer.start/4` not at all. Plan for
that lag, or restart the service.

### Leadership recovery

Both **producers** and **partition consumers** recover leadership changes
in-process (force metadata refresh, re-resolve leader, retry). Producers also
treat broker-unavailable / network errors as retriable for the same path.

### Multi-instance consumption

For automatic partition assignment across instances, use
`subscribe/3` (range by default, as Java; cooperative-sticky available).
The `assign` config leaves it to you: each instance lists its own
partitions (`partitions: [0, 1]` on one, `partitions: [2, 3]` on another).

### Committed offset outside the log

A committed offset below the log start, or past its end, is clamped to
that end. With `auto_offset_reset: :latest` (the default), a group whose
committed offset was deleted by retention reads again from the first
offset still kept. Java applies `auto.offset.reset` and, with `latest`,
skips to the end.

### Rebalance timeout

`rebalance_timeout_ms` defaults to `session_timeout_ms` (30 seconds). Java
sends `max.poll.interval.ms` (5 minutes). A member that takes longer than
30 seconds to rejoin can be removed from the group.

### Multi-cluster config

Application env under `:grada` is shared by every service. Always put
`bootstrap_servers` / `assign` in per-service start config or `otp_app` when
talking to more than one cluster.

### Maturity

Grada is young (v0.2); a related Erlang codebase has run in production
for years. It is tested from unit tests to fault injection on a 3-broker
cluster and Kafka's own system tests: see [Test Suite](testing/test-suite.md).

## Choosing Grada

**Good fit**

- Elixir apps that need a fast client for produce + consume
- Self-managed or managed Kafka with TLS and SASL (PLAIN / SCRAM / OAUTHBEARER)
- Consumer groups mixing Grada and Java consumers (same assignors and
  protocol names)
- Static partition assignment when you want full control

**Poor fit**

- Kerberos (GSSAPI) or AWS MSK IAM authentication
- KIP-848 consumers, or exactly-once / transactional pipelines

## Related reading

- [Architecture](architecture.md) — recovery and process model
- [Kafka Protocol](protocol.md) — exact version table
- [Test Suite](testing/test-suite.md) — how it is tested

# Changelog

## 0.2.2

- A client asks the brokers' API versions before it is ready, as Java does
  before a connection's first request. They came asynchronously, and a
  request sent meanwhile went at its oldest version: a consumer subscribing
  right after the client started could join without its `group_instance_id`,
  as a dynamic member.
- `rejoin_delay_ms` in the `Grada.subscribe/3` options type.
- Docs: a `send/4` that times out waiting for `buffer_memory` dropped its
  record (two guides said it was queued); TLS handshake errors and the
  Admin error shapes in Errors; benchmark summaries checked against their
  reports.

## 0.2.1

The first public release.

### Producing

- `send/4` (batched, returns once queued, with an optional callback per
  record) and `send_sync/4` (waits for the acknowledgement), named as the
  Java client's `send()` and `send().get()`.
- Idempotent producer, on by default with `acks: :all`. A retry of the same
  epoch keeps its sequence numbers. `:unknown_producer_id`,
  `:invalid_producer_epoch`, and `:out_of_order_sequence_number` on the
  oldest pending batch, bump the epoch of the current producer id (KIP-360)
  and resend the pending batches from sequence 0, as Java; a batch stored
  under the previous epoch can be written again.
- `send_sync/4`, or a `send/4` waiting for room in the buffer, that times
  out while its record is still in the open batch drops the record and
  returns `{:error, :timeout}`; once the batch is closed or in flight, it
  returns the produce result.
- Java's partitioning: murmur2 of the key, the sticky partitioner without
  one.
- Retries of retriable errors until `delivery_timeout_ms`; `buffer_memory`
  shared by every partition, with `send/4` waiting for room.
- One sender per broker packing every ready partition into each Produce
  request; closed batches off the GC heap; acknowledgements as priority
  messages (EEP 76, OTP 28+).
- gzip, snappy, lz4 and zstd compression (`compression_type`).

### Consuming

- Assigned partitions (`assign` config, `Grada.Consumer.start/4`) and
  consumer groups (`subscribe/3`), with the callbacks `handle_record/1`,
  `handle_records/3`, `after_poll/3` and `on_commit/4`.
- Range, round-robin and cooperative-sticky assignors; static membership
  (`group_instance_id`); `max_poll_interval_ms`; rebalance notices
  (`rebalance_listener`); a rebalance when a subscribed topic gains
  partitions or is created.
- One fetcher per broker with fetch sessions (KIP-227), reading ahead
  within `fetch_max_bytes`; consumers that hibernate when idle.
- Auto-commit as Java's `enable.auto.commit` (`enable_auto_commit`, on by
  default, every `auto_commit_interval_ms`), and commits from the
  callbacks (`:commit`).
- `seek/4`, `pause/4`, start positions `:earliest`, `:latest`,
  `:committed` or an offset; `read_committed` by default.

### Admin, offsets and metadata

- `Grada.Admin`: topic and broker configs, partitions, records, consumer
  groups and their offsets and lag, members, ACLs, client quotas, leader
  elections, partition reassignments, log dirs.
- `beginning_offsets/3`, `end_offsets/3`, `offsets_for_times/4`,
  `committed/4`, `create_topic/3`, `delete_topic/3`, `describe_topic/3`.

### Connections and protocol

- Recent versions of every API (all that Kafka 4 accepts, up to Produce
  v11 and Fetch v12), flexible versions (KIP-482), negotiated
  per broker; Kafka 3.8 and 4.1 tested.
- TLS with verification by default; SASL PLAIN, SCRAM-SHA-256/512 and
  OAUTHBEARER; connections are renewed before the broker ends their session.
- Reconnect backoff per broker; throttling (KIP-219).

### Observability

- `:telemetry` events per batch, request, delivery and commit;
  `Grada.Telemetry.metrics/0` (`Telemetry.Metrics`, for Prometheus or
  LiveDashboard) and `measure/1` gauges; `status/1`.

### Documentation

- API reference, guides, tutorials with working projects, a Livebook,
  how-to guides, configuration, telemetry and errors references, the test
  suite and benchmarks.

# Changelog

## 0.2.3

### Bug fixes

- **Sender / Producer**:
  - `Grada.Sender` drains `:batch` and `:cancel` casts in mailbox order
    (capped per turn), preventing a `:batch` after leader bounce from
    overtaking `:cancel` and stalling the partition producer.
  - `Grada.Producer` drains any open batch before stopping on `stop_all/1`
    or `stop/2`; `send/4` and `send_sync/4` return
    `{:error, :topic_not_found}` instead of raising `ArithmeticError` on
    cached topics with 0 partitions; request sizing accounts for batch and
    Produce framing overhead against `max_request_size`.
  - Fixed a cancellation race in blocked `send/4` (`:record_when_room` /
    `wake_waiting/1`), bounded `state.cancels` with expiry, reset
    `producer: {-1, -1}` on `:invalid_producer_epoch` / `:producer_fenced`
    from `InitProducerId`, used monotonic batch creation time for
    `latency_ms`, and added `:invalid_message` and
    `:throttling_quota_exceeded` to retriable produce errors.
- **Compression & CRC32-C**:
  - `Grada.Compression.decompress(:zstd, ...)` validates RFC 8878 frame
    boundaries before streaming fallback, rejecting empty/truncated/corrupt
    zstd frames instead of returning `{:ok, <<>>}` or partial bytes, and
    decompresses concatenated frames.
  - `Grada.Application` probes `:crc32cer.nif/1` at startup so an unloadable
    NIF cleanly falls back to the pure-Elixir CRC32-C implementation.
- **Consumer, Fetcher & Consumer Groups**:
  - `Grada.Consumer` with `start_at: :committed` queries offsets for its own
    partition only (O(1) per partition instead of O(P²) across all
    partitions), rejects `leader: -1` without leaking a fetcher, and applies
    `auto_offset_reset` consistently for out-of-range offsets.
  - `Grada.Fetcher` schedules a room check when blocked on shared
    `fetch_max_bytes` so another broker releasing bytes cannot starve it.
  - `Grada.Groups` invalidates the cached coordinator on Kafka-level
    `:not_coordinator_for_group` / `:group_coordinator_not_available`
    replies as well as transport errors (fixing `Grada.Admin` group calls,
    `LeaveGroup`, and offset commits).
  - `Grada.Group.Coordinator` preserves KIP-394 assigned `member_id` across
    transient errors, separates `owned_generation` from uncompleted
    `JoinGroup` generations for `cooperative-sticky`, cancels stale
    `:stabilize` timers, leaves/revokes on `:max_poll_interval_exceeded`, and
    preserves metadata watching on static leader `skip_assignment`.
  - `Grada.Group.Consumer` derives worker stop timeout from
    `rebalance_timeout_ms`, respects paused consumers on worker exit, and
    initializes progress atomics on worker restart.
- **Connections, Service, TLS, SASL & Admin**:
  - TCP/TLS connect and SASL handshake run outside `Grada.ConnectionSup`
    `init/1`, preventing a blackholed broker from blocking new connections
    to healthy brokers; idle timeouts reset on send (`acks: 0`) and never
    close sockets with in-flight requests; SASL session expiry drains
    in-flight requests; any-broker requests fail over across brokers;
    `Grada.Service` avoids a startup race that could skip `ApiVersions` and
    periodic metadata refresh, and parses IPv6 bootstrap addresses.
  - TLS omits SNI for IP literals (RFC 6066) and reads OS CAs lazily;
    `Grada.Config` preserves raw Erlang `socket_opts` without map
    conversion; SASL OAUTHBEARER handles RFC 7628 error challenges; SCRAM
    uses constant-time signature checks (`:crypto.hash_equals/2`) and
    validates nonces, extensions, base64, and iteration bounds.
  - Eliminated O(N) metadata refreshes when passing `use_cache: false` to
    offset/fetch helpers; `Grada.Admin` validates `elect_leaders/3`, skips
    deleted topics in `list_consumer_group_lag/2`, clears deleted group
    coordinators, and reports fresh coordinator IDs in `describe_group`.

### Documentation

- Updated `README.md`, `guides/introduction.md`, and `guides/quick-start.md`
  with the four design pillars, a benchmark summary table, and local broker
  setup; updated `crc32cer` to `~> 1.1`; fixed stale notes in
  `guides/limitations.md`, `guides/producing.md`,
  `guides/offsets-and-groups.md`, and `guides/testing/test-suite.md`.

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

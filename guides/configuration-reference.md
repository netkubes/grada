# Configuration Reference

Every option of a service, of an `assign` entry and of `subscribe/3`, with
its default. Names are the Java client's in snake case (`linger.ms` is
`linger_ms`); the Java column names the Java config when it differs or
has no equivalent. How options are merged (application env, `otp_app`,
start options) is in [Configuration](configuration.md).

The defaults of the service options are the `:grada` application env in
`mix.exs`, so `Application.get_all_env(:grada)` lists them too.

## Connection

| Option | Type | Default | Java | Description |
|---|---|---|---|---|
| `bootstrap_servers` | `["host:port"]` or a comma-separated string | `[]` | `bootstrap.servers` | Brokers to get the first metadata from; the others are found through it. `[[host: h, port: p]]` also works |
| `client_id` | string | `"grada"` | `client.id` | Sent with every request: brokers log it and apply client-id quotas by it |
| `metadata_max_age_ms` | ms | `30_000` | `metadata.max.age.ms` | Time between metadata refreshes; a producer or consumer that loses its leader refreshes it sooner |
| `socket_connection_setup_timeout_ms` | ms | `30_000` | `socket.connection.setup.timeout.ms` | TCP and TLS connect timeout |
| `reconnect_backoff_ms` | ms | `50` | `reconnect.backoff.ms` | After a failed connect to a broker, new connections to it fail at once for this long, doubled on each failure |
| `reconnect_backoff_max_ms` | ms | `1_000` | `reconnect.backoff.max.ms` | Longest reconnect backoff, with ±20 % jitter |
| `connections_max_idle_ms` | ms | `60_000` | `connections.max.idle.ms` | An idle connection closes after this long |
| `request_timeout_ms` | ms | `30_000` | `request.timeout.ms` | How long a request waits for its response; also sent as the Produce request timeout |
| `socket_opts` | keyword list | `[]` | — | Extra `:gen_tcp` / `:ssl` connect options; they override Grada's TLS defaults |

## Security

| Option | Type | Default | Java | Description |
|---|---|---|---|---|
| `security_protocol` | `:plaintext`, `:ssl`, `:sasl_plaintext` or `:sasl_ssl` | `:plaintext` | `security.protocol` | Transport and authentication of every connection. See [TLS & Security](tls.md) |
| `ssl_verify` | boolean | `true` | — | With `:ssl` and `:sasl_ssl`, verifies the broker certificate against the OS CA store, with SNI |
| `sasl_mechanism` | string | `"PLAIN"` | `sasl.mechanism` | `"PLAIN"`, `"SCRAM-SHA-256"`, `"SCRAM-SHA-512"` or `"OAUTHBEARER"` |
| `sasl_username` | string | `nil` | `sasl.jaas.config` | User for PLAIN and SCRAM |
| `sasl_password` | string | `nil` | `sasl.jaas.config` | Password for PLAIN and SCRAM |
| `sasl_oauthbearer_token` | `{module, function, args}` | `nil` | `sasl.login.callback.handler.class` | Called for each new connection with OAUTHBEARER; returns `{:ok, token}` |

## Consumer

| Option | Type | Default | Java | Description |
|---|---|---|---|---|
| `assign` | list of entries | `[]` | `assign()` | Partitions to consume without a group, started with the service and after every metadata refresh. See [assign entries](#assign-entries) |
| `group_id` | string | `"grada"` | `group.id` | Group of `subscribe/3`, of `start_at: :committed` and of the `:commit` callback results |
| `fetch_max_wait_ms` | ms | `500` | `fetch.max.wait.ms` | How long a Fetch waits at the broker for data |
| `fetch_max_bytes` | bytes | `52_428_800` | `fetch.max.bytes` | Bytes per Fetch response, every partition of a broker together; also the most the client's consumers hold fetched and not processed yet |
| `max_partition_fetch_bytes` | bytes | `1_048_576` | `max.partition.fetch.bytes` | Bytes per partition in a Fetch response; a larger batch is still returned whole |
| `isolation_level` | `:read_committed` or `:read_uncommitted` | `:read_committed` | `isolation.level` | `:read_committed` skips aborted transactions and reads up to the last stable offset; Java's default is `:read_uncommitted` |

## Producer

| Option | Type | Default | Java | Description |
|---|---|---|---|---|
| `acks` | `0`, `1` or `:all` | `:all` | `acks` | Replicas that must have a batch before it is acknowledged. With `0` brokers do not answer and offsets are `:unknown` |
| `enable_idempotence` | boolean | `true` | `enable.idempotence` | Same-epoch retries keep sequence numbers. An epoch bump can write a stored batch again. Only with `acks: :all` |
| `max_in_flight_requests_per_connection` | integer | `5` | `max.in.flight.requests.per.connection` | Produce requests in flight per connection, and batches in flight per partition (at most 5 with idempotence) |
| `connections_per_broker` | integer | `1` | — | Producer connections to each broker; a broker handles one request per connection at a time |
| `buffer_memory` | bytes | `33_554_432` | `buffer.memory` | Bytes of records not acknowledged yet, every partition together; when full, `send/4` waits for room |
| `delivery_timeout_ms` | ms | `120_000` | `delivery.timeout.ms` | Time for a record to be acknowledged, retries included; then it is dropped with the last error, or `:timeout` |
| `linger_ms` | ms | `5` | `linger.ms` | Longest a batch waits for more records after its first one |
| `batch_size` | bytes | `16_384` | `batch.size` | A partition's batch is sent when the next record would not fit (header included); a larger record gets a batch of its own |
| `max_request_size` | bytes | `1_048_576` | `max.request.size` | Largest Produce request; a larger record is rejected with `:message_size_too_large` |
| `compression_type` | `:none`, `:gzip`, `:snappy`, `:lz4` or `:zstd` | `:none` | `compression.type` | Codec of the batches written. See [Compression](compression.md) |
| `compression_gzip_level` | integer | `nil` | `compression.gzip.level` | gzip level (0-9); `nil` is the codec default |
| `compression_lz4_level` | integer | `nil` | `compression.lz4.level` | lz4 level (0-12); `nil` is the codec default |
| `compression_zstd_level` | integer | `nil` | `compression.zstd.level` | zstd level (1-22); `nil` is the codec default |

## assign entries

Each entry of `assign`, and the options of `Grada.Consumer.start/4`:

| Key | Type | Default | Description |
|---|---|---|---|
| `topic` | string | *(required)* | Topic to consume (not in `Grada.Consumer.start/4`, which takes it as an argument) |
| `partitions` | list of integers | every partition | Partitions to consume |
| `start_at` | `:earliest`, `:latest`, `:committed` or an offset | `:latest` | Where to start; `:committed` is the group's committed offset |
| `auto_offset_reset` | `:earliest` or `:latest` | `:latest` | Where `:committed` starts when the group committed nothing, and where an offset `start_at` out of range goes |
| `group_id` | string | the service `group_id` | Group of `:committed` and of the `:commit` callback results |

```elixir
assign: [
  [topic: "events", start_at: :committed],
  [topic: "audit", partitions: [0, 1], start_at: :earliest]
]
```

## Options of subscribe

Options of `Grada.subscribe/3` (and `Grada.Group.Consumer.start_link/2`,
which needs `group_id`: only `subscribe/3` takes the service's), per group
member:

| Option | Type | Default | Java | Description |
|---|---|---|---|---|
| `group_id` | string | the service `group_id` | `group.id` | Group to join |
| `auto_offset_reset` | `:earliest` or `:latest` | `:latest` | `auto.offset.reset` | Where partitions without a committed offset start |
| `session_timeout_ms` | ms | `30_000` | `session.timeout.ms` | A member without heartbeats for this long leaves the group |
| `heartbeat_interval_ms` | ms | `3_000` | `heartbeat.interval.ms` | Time between heartbeats |
| `rebalance_timeout_ms` | ms | `session_timeout_ms` | — (Java sends `max.poll.interval.ms`) | How long the coordinator waits for members to rejoin in a rebalance |
| `max_poll_interval_ms` | ms | `300_000` | `max.poll.interval.ms` | A partition whose callback does not return for this long makes the member rejoin the group |
| `partition_assignment_strategy` | list of strings | `["range", "cooperative-sticky"]` | `partition.assignment.strategy` | Assignors in order of preference: `"range"`, `"roundrobin"`, `"cooperative-sticky"` (`Grada.Group.Assignor`) |
| `group_instance_id` | string | `nil` | `group.instance.id` | Static membership (KIP-345): a member restarted within the session timeout gets its partitions back without a rebalance |
| `enable_auto_commit` | boolean | `true` | `enable.auto.commit` | Each partition worker commits its position (the offset after the last record processed) every `auto_commit_interval_ms` and when it stops (revocation, `unsubscribe/1`, the client stopping); `:commit` from a callback still commits at once |
| `auto_commit_interval_ms` | ms | `5_000` | `auto.commit.interval.ms` | With `enable_auto_commit`, the longest a processed position waits to be committed |
| `rejoin_delay_ms` | ms | `1_000` | — | Wait before joining again after a failed join, growing with each attempt up to 10 s |
| `rebalance_listener` | pid | `nil` | `ConsumerRebalanceListener` | Gets `{:grada_rebalance, pid, :partitions_assigned \| :partitions_revoked, [{topic, partition}]}` |
| `name` | `GenServer.name()` | `nil` | — | Name of the member process |

## Not supported

Java configs without a Grada option: `key.serializer` and
`value.serializer` (keys and values are binaries), `transactional.id`
(no transactions), `partitioner.class` (pass `:partition` to `send/4`),
`interceptor.classes` (use [telemetry](telemetry.md)), `retries` (retries
are bounded by `delivery_timeout_ms`) and `group.protocol=consumer`
(KIP-848). Auto-commit (`enable_auto_commit`) is only for group members:
partitions of `assign` or `Grada.Consumer.start/4` commit when a callback
returns `:commit`. See
[Limitations](limitations.md).

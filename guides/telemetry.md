# Telemetry Reference

Every `:telemetry` event Grada emits, and the `Telemetry.Metrics`
definitions of `Grada.Telemetry.metrics/0`. How to use them (handlers,
Prometheus, LiveDashboard, `status/1`) is in [Monitoring](monitoring.md).

Events are per batch, request or delivery, never per record. Every event's
metadata has `service`, the client module. Durations are in `:native` time
units (`System.convert_time_unit/3`); `result` is `:ok` or `{:error,
reason}` (see [Errors](errors.md)).

## Producer

### `[:grada, :producer, :batch]`

A batch was acknowledged, or dropped after its retries.

| Measurement | Unit | Description |
|---|---|---|
| `records` | count | Records in the batch |
| `bytes` | bytes | Size of its encoded records, before compression |
| `latency_ms` | ms | From its first record's timestamp to the result |

| Metadata | Description |
|---|---|
| `topic`, `partition` | Where it went |
| `result` | `:ok`, or `{:error, reason}` when dropped |

### `[:grada, :producer, :retry]`

A partition producer starts a retry round after a retriable error.

| Measurement | Unit | Description |
|---|---|---|
| `batches` | count | Batches retried: the one that failed and those in flight behind it |

| Metadata | Description |
|---|---|
| `topic`, `partition` | The partition |
| `error` | The error that caused it |

### `[:grada, :producer, :request]`

A Produce request was answered, or failed.

| Measurement | Unit | Description |
|---|---|---|
| `duration` | native | From sending it to its response |
| `batches` | count | Batches in it, of any partition of the broker |
| `bytes` | bytes | Size of the batches as sent, compressed |

| Metadata | Description |
|---|---|
| `broker_id` | The broker |
| `result` | `:ok` or `{:error, reason}` for the request as a whole |

## Consumer

### `[:grada, :consumer, :fetch]`

A partition consumer processed what a Fetch response brought for it.

| Measurement | Unit | Description |
|---|---|---|
| `duration` | native | From the Fetch request until the consumer processed the delivery (callbacks included) |
| `bytes` | bytes | Size of the partition's records in the response |
| `records` | count | Offsets delivered to the callbacks |
| `lag` | count | Records after them up to the high watermark (Java `records-lag`); missing until the first delivery |

| Metadata | Description |
|---|---|
| `topic`, `partition` | The partition |
| `result` | `:ok` or `{:error, reason}` |

### `[:grada, :consumer, :commit]`

An offset commit, because a callback returned `:commit` or a group
member auto-committed its position (`enable_auto_commit`).

| Measurement | Unit | Description |
|---|---|---|
| `duration` | native | Of the OffsetCommit request |
| `offset` | offset | The committed offset, the next to consume |

| Metadata | Description |
|---|---|
| `topic`, `partition` | The partition |
| `group_id` | The group |
| `result` | `:ok` or `{:error, reason}` |

### `[:grada, :group, :assigned]`

A member of a group (`subscribe/3`) got its assignment after a rebalance.

| Measurement | Unit | Description |
|---|---|---|
| `assigned` | count | Partitions added to its assignment (all of them after an eager rebalance, only the new ones in a cooperative one) |
| `revoked` | count | Partitions it gave up in this assignment (cooperative rebalance) |

| Metadata | Description |
|---|---|
| `group_id` | The group |
| `generation_id` | The new generation |

## Connections and metadata

### `[:grada, :connection, :connect]`

A connection opened (TCP or TLS, and SASL), or failed to.

| Measurement | Unit | Description |
|---|---|---|
| `duration` | native | Of connecting and authenticating |

| Metadata | Description |
|---|---|
| `broker` | `{host, port}` |
| `group` | What it is for: `:shared`, `:fetcher`, `{:sender, {n, acks}}` or `{:coordinator, group_id}` |
| `result` | `:ok` or `{:error, reason}` |

### `[:grada, :connection, :close]`

A connection closed.

| Measurement | Unit | Description |
|---|---|---|
| `in_flight` | count | Requests left without a response |

| Metadata | Description |
|---|---|
| `broker`, `group` | As in `connect` |
| `reason` | `:normal`, `{:shutdown, :idle}`, `{:shutdown, :closed}` when the broker closed it, ... |

### `[:grada, :connection, :request]`

A request of any API was answered or timed out (Java's per-broker
`request-latency`).

| Measurement | Unit | Description |
|---|---|---|
| `duration` | native | From sending it to its response |
| `response_bytes` | bytes | Size of the response |

| Metadata | Description |
|---|---|
| `broker`, `group` | As in `connect` |
| `api` | `:PRODUCE`, `:FETCH`, `:METADATA`, ... |
| `result` | `:ok` or `{:error, reason}` |

### `[:grada, :metadata]`

A metadata refresh.

| Measurement | Unit | Description |
|---|---|---|
| `duration` | native | Of the Metadata request |
| `brokers` | count | Brokers in it (0 when it failed) |
| `topics` | count | Topics in it (0 when it failed) |

| Metadata | Description |
|---|---|
| `result` | `:ok` or `{:error, reason}` |

### `[:grada, :throttle]`

A broker throttled the client for its quota (KIP-219): nothing more is sent
to it for that long, as Java.

| Measurement | Unit | Description |
|---|---|---|
| `throttle_ms` | ms | How long |

| Metadata | Description |
|---|---|
| `broker_id` | The broker |
| `api` | `:produce` or `:fetch` |

## Gauges

### `[:grada, :client]`

Emitted by `Grada.Telemetry.measure/1`, for `:telemetry_poller`, from
shared counters: no process is called.

| Measurement | Unit | Description |
|---|---|---|
| `producer_buffered_bytes` | bytes | Closed batches waiting to be sent or in flight |
| `consumer_buffered_bytes` | bytes | Fetched and not processed yet |
| `producers` | count | Partition producers |
| `consumers` | count | Partition consumers |
| `connections` | count | Open connections |

```elixir
{:telemetry_poller, measurements: [{Grada.Telemetry, :measure, [MyClient]}], period: 10_000}
```

## Metrics

`Grada.Telemetry.metrics/0` (needs the optional `:telemetry_metrics`
dependency) defines these metrics. Durations are converted to
milliseconds, and distributions have the buckets 1, 2, 5, 10, 25, 50, 100,
250, 500, 1000, 2500, 5000 and 10000 ms.

| Metric | Type | Tags |
|---|---|---|
| `grada.producer.batch.count` | counter | `service`, `topic`, `result` |
| `grada.producer.batch.records` | sum | `service`, `topic`, `result` |
| `grada.producer.batch.bytes` | sum | `service`, `topic`, `result` |
| `grada.producer.batch.latency_ms` | distribution | `service`, `topic` |
| `grada.producer.retry.batches` | sum | `service`, `topic` |
| `grada.producer.request.duration` | distribution | `service`, `broker_id`, `result` |
| `grada.consumer.fetch.records` | sum | `service`, `topic` |
| `grada.consumer.fetch.bytes` | sum | `service`, `topic` |
| `grada.consumer.fetch.lag` | last value | `service`, `topic`, `partition` |
| `grada.consumer.commit.duration` | distribution | `service`, `group_id`, `result` |
| `grada.group.assigned.count` | counter | `service`, `group_id` |
| `grada.group.assigned.assigned` | last value | `service`, `group_id` |
| `grada.connection.connect.count` | counter | `service`, `broker`, `result` |
| `grada.connection.close.count` | counter | `service`, `broker` |
| `grada.connection.request.duration` | distribution | `service`, `api`, `result` |
| `grada.connection.request.response_bytes` | sum | `service`, `api` |
| `grada.metadata.duration` | distribution | `service`, `result` |
| `grada.throttle.throttle_ms` | sum | `service`, `api` |
| `grada.client.producer_buffered_bytes` | last value | `service` |
| `grada.client.consumer_buffered_bytes` | last value | `service` |
| `grada.client.producers` | last value | `service` |
| `grada.client.consumers` | last value | `service` |
| `grada.client.connections` | last value | `service` |

Tag values are strings: `service` is the module name without `Elixir.`,
`result` is `"ok"` or `"error"`, `broker` is `"host:port"` and `api` the
lowercase API name.

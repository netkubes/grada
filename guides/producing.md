# Producing

Grada sends records through a **batched, pipelined producer** per
topic-partition, like the Java client's record accumulator and sender. Names
follow the Java client.

## APIs

| Function | Waits for | Returns | Java |
|---|---|---|---|
| `send/4` | Nothing (the record is queued) | `:ok` \| `{:error, _}` | `send()` |
| `send_sync/4` | Kafka acknowledges the batch holding the record | `{:ok, %Grada.RecordMetadata{}}` \| `{:error, _}` | `send().get()` |

```elixir
:ok = MyClient.send("events", payload, key: "user-1", headers: [{"x-trace", id}])

{:ok, %Grada.RecordMetadata{topic: "events", partition: p, offset: offset}} =
  MyClient.send_sync("events", payload, key: "user-1")
```

`send/4` returns as soon as the record is handed to the partition producer.
`send_sync/4` still batches: concurrent callers share one Produce request,
and each gets the offset of its own record. The offset is `:unknown` when
`acks` is `0`. With idempotence (the default) records sent to a partition
are written in the order they were sent, retries included.

With `use Grada`, drop the service id argument:

```elixir
MyClient.send("events", "hello", key: "k")
```

`MyClient.send/3` needs its options (pass `[]` for none), so it does not
clash with `Kernel.send/2`.

## Options

| Option | Default | Meaning |
|---|---|---|
| `:key` | `nil` | Record key (also used for partitioning) |
| `:partition` | `:any` | Explicit partition, or `:any` to pick one |
| `:timestamp` | now (ms) | Record timestamp (`CreateTime`) |
| `:headers` | `[]` | List of `{name, value}` pairs |
| `:callback` | `nil` | `send/4` only: `{pid, tag}`; `pid` gets `{tag, {:ok, %Grada.RecordMetadata{}}}` or `{tag, {:error, reason}}` (Java `send(record, callback)`) |

## Partition selection

When `:partition` is `:any` (the default), as the Java default partitioner:

- **With a key** (including `""`): `murmur2(key) & 0x7fffffff rem num_partitions`,
  so a key lands on the same partition as when the Java client sends it.
- **Without a key**: the *sticky* partitioner (Java ≥ 3.3) sends `batch_size`
  bytes to one partition, then moves to the next, so batches fill quickly.
  Each scheduler keeps its own position, so concurrent senders spread over
  partitions instead of queueing on one.

## The critical path

```mermaid
sequenceDiagram
    participant App as Caller
    participant Producer as Partition producer
    participant Sender as Broker sender
    participant Connection
    participant Kafka
    App->>Producer: send record (send/4) or call (send_sync/4)
    Note over Producer: encode the record into the open batch
    Note over Producer: batch_size bytes or linger_ms (close to one binary)
    Producer->>Sender: encoded batch (async)
    Sender->>Connection: Produce request (one batch per partition)
    Connection->>Kafka: up to 5 requests in flight
    Kafka-->>Connection: base offset / error
    Connection-->>Sender: response
    Sender-->>Producer: partition result (priority message)
    Producer-->>App: send_sync callers get their offsets
```

Per record:

1. **The caller** picks the partition, reserves the record's bytes in the
   partition's buffer (an `:atomics` counter) and sends the record to the
   partition producer (a plain Erlang message for `send/4`, a `GenServer`
   call for `send_sync/4`). Producers are found through `:persistent_term`,
   with no process round trip.
2. **The partition producer** encodes the record as a v2 record and appends
   it to the open batch.

Per batch: the producer closes it at `batch_size` bytes or `linger_ms` after
its first record, flattens its records into one off-heap binary, adds the
batch header and CRC, and hands it to the sender of its leader without
waiting; records keep accumulating meanwhile.

3. **The sender** (`Grada.Sender`, one per broker, as the Java client's
   sender thread) packs the ready batches of every partition of that broker
   into each Produce request, one batch per partition, with up to
   `max_in_flight_requests_per_connection` requests in flight on its
   connection, and hands each producer its part of the response. A
   producer hands over up to twice as many batches as can be in flight, so
   when a request ends the sender already has the next batch of every
   partition for the next one, as Java's sender drains its accumulator.

Each topic-partition has its own `Grada.Producer` process, started on first
use: records are encoded for every partition in parallel, and a broker gets
few, large requests. Kafka handles one request per connection at a time;
`connections_per_broker` gives each broker more senders, each with its own
connection.

## Configuration

| Config key | Default | Java | Meaning |
|---|---|---|---|
| `acks` | `:all` | `acks` | `0` (no wait), `1` (leader), or `:all` (every in-sync replica) |
| `enable_idempotence` | `true` | `enable.idempotence` | Producer id, epoch and sequence numbers (only with `acks: :all`) |
| `max_in_flight_requests_per_connection` | `5` | `max.in.flight.requests.per.connection` | Produce requests in flight per connection (at most 5 when idempotent) |
| `connections_per_broker` | `1` | — | Senders (and connections) per broker; partition `p` uses sender `p` mod this |
| `linger_ms` | `5` | `linger.ms` | Max time a batch waits after its first record |
| `batch_size` | `16_384` | `batch.size` | Bytes per partition batch before it is sent |
| `max_request_size` | `1_048_576` | `max.request.size` | A batch never grows past it; a larger record is rejected |
| `buffer_memory` | `33_554_432` | `buffer.memory` | Bytes the client may hold unsent or unacknowledged, every partition together |
| `delivery_timeout_ms` | `120_000` | `delivery.timeout.ms` | Time for a record to be acknowledged, retries included |
| `request_timeout_ms` | `30_000` | `request.timeout.ms` | Produce request timeout (also the client-side wait) |
| `compression_type` | `:none` | `compression.type` | Batch codec: `:gzip`, `:snappy`, `:lz4` or `:zstd` |
| `compression_<codec>_level` | `nil` | `compression.<codec>.level` | Codec level (`nil` = codec default) |

As in Java, idempotence is only used with `acks: :all`; other `acks` values
produce without it.

When the client holds more than `buffer_memory` bytes, `send/4` waits until
acknowledgements make room (Java blocks `send()` for up to `max.block.ms`;
Grada waits up to `delivery_timeout_ms` + 5 s). If the wait runs out and the
record is still in the open batch, it is dropped and `send/4` returns
`{:error, :timeout}`. If the batch has already been closed, `send/4`
returns `:ok`.
As in Java, the limit is shared by every partition: a caller counts the
closed batches of every partition and the records its own partition has not
closed into a batch yet.

## Errors and retries

- If producers are paused (`Grada.pause(svc, :producers)`), `send/4` returns
  `{:error, :service_not_available}`.
- A record larger than `max_request_size` returns
  `{:error, :message_size_too_large}` at once.
- A topic the client's metadata does not have yet returns
  `{:error, :topic_not_found}` at once (Java waits up to `max.block.ms`);
  it is known after the next refresh (`metadata_max_age_ms`) or
  `MyClient.update_metadata()`.

As the Java client, **retriable** errors are retried until
`delivery_timeout_ms` has passed since the batch was created, with
exponential backoff from 100 ms to 1 s:

| Error | Typical cause |
|---|---|
| `:not_leader_for_partition`, `:leader_not_available` | Leadership moved / election in progress |
| `:broker_not_available`, `:broker_id_unknown` | Broker down / stale metadata |
| `:request_timed_out`, `:not_enough_replicas`, `:not_enough_replicas_after_append` | Broker-side timeouts, ISR shrunk below `min.insync.replicas` |
| `:unknown_topic_or_partition`, `:kafka_storage_error`, `:network_exception` | Transient on the broker |
| `:out_of_order_sequence_number` | A later batch arrived before an earlier sequence. Retried with the same sequences behind an earlier failed batch; on the oldest pending batch the epoch is bumped, as Java |
| `:unknown_producer_id`, `:invalid_producer_epoch` | The broker lost this producer id. Its epoch is bumped and pending batches are numbered from zero |
| `:timeout`, `:econnrefused`, `:closed`, `:einval`, … | Connection lost or broker unreachable on our side |

A retry waits until every request in flight has returned, refreshes the
partition leader and sends all unacknowledged batches again, in their
original order. With idempotence, a retry of the same epoch keeps its
sequence numbers, so the broker drops a batch it already stored and rejects
a batch that would skip one. `:out_of_order_sequence_number` is retried that
way while an earlier batch is pending; on the oldest pending batch the
broker has a gap, and, as `:unknown_producer_id` and
`:invalid_producer_epoch`, it bumps the producer epoch and resends from
sequence 0. A batch the broker already stored under
the previous epoch can be appended again, because that epoch's sequences are
forgotten. Without idempotence a retry may duplicate or reorder records when
more than one request is in flight, as in Java.

A partition that has no leader yet (a topic just created, a broker
election) takes records as usual: its batches wait, and the leader is
looked up with the same backoff, until one is elected or
`delivery_timeout_ms` passes.

Errors that are not retriable (or a batch past `delivery_timeout_ms`) fail
that batch: `send_sync/4` callers and `send/4` callbacks get the error, and
later batches go on. Without a callback, a `send/4` failure is only logged
and emitted as `[:grada, :producer, :batch]`.

## Message format

Grada writes **v2 record batches** (Produce v3+). Kafka 4 dropped the older
message formats; brokers since 0.11 support v2. The consumer still reads
legacy message sets stored in old logs. See [Compression](compression.md)
and [Kafka Protocol](protocol.md).

## Stopping producers

```elixir
Grada.Producer.stop(MyClient, "events")   # all partitions of the topic
Grada.Producer.stop_all(MyClient)         # entire service (pauses first)
```

A producer stops once its queued records are sent. Stopping is temporary:
the next `send/4` starts a fresh producer for that partition. `stop_all/1`
leaves the producers paused: resume them with `Grada.pause(MyClient,
:producers, false)`. It waits up to 30 seconds and returns
`{:error, :producer_stop_timeout}` if some are still running. Call it
before shutting down, so nothing queued is lost
([Running in Production](howto/production.md)).

## See also

- [Performance Tuning](howto/performance-tuning.md) — batching,
  compression, memory
- [Handling Errors](howto/handling-errors.md) — what to do with the errors
  that reach you

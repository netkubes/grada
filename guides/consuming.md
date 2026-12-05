# Consuming

Grada supports three consumption styles, named as in the Java client:

1. **One-shot fetch** — pull a batch yourself (`fetch/5`)
2. **Assigned partitions** — long-lived consumers for partitions you choose
   (Java `assign()`)
3. **Subscribed topics** — a consumer group that spreads partitions across
   instances (Java `subscribe()`)

## One-shot fetch

```elixir
{:ok, records} = MyClient.fetch("events", partition, offset,
  max_bytes: 1_048_576,
  min_bytes: 0,
  max_wait_time: 100
)
```

Each record is:

```elixir
{offset, key, value, %{attributes: attrs, timestamp: ts, headers: headers}}
```

Requesting an offset before the beginning or past the end offset returns an
error. Requesting exactly the end offset returns `{:ok, []}`.

Prefer consumers for continuous work.

## Assigned partitions

Configure them at service start:

```elixir
{MyClient,
 bootstrap_servers: ["127.0.0.1:9092"],
 assign: [
   [topic: "events", start_at: :latest],
   [topic: "audit", partitions: [0], start_at: :committed, auto_offset_reset: :earliest]
 ]}
```

Or start one later:

```elixir
Grada.Consumer.start(MyClient, "events", 0, start_at: :earliest)
```

The service (re)starts any **missing** consumer of `assign` after each
metadata update: every `metadata_max_age_ms`, and after `create_topic/2`.
Consumers started with `Grada.Consumer.start/4` are not restarted.

### Lifecycle per partition

```mermaid
flowchart TD
    A[Consumer start] --> B[Resolve leader]
    B --> C[Resolve start offset]
    C --> D[Fetch long-poll]
    D --> E[handle_record/1 per record]
    E --> F[after_poll/3]
    F --> D
    D -->|not_leader| G[Refresh metadata]
    G --> B
    D -->|offset_out_of_range| C
```

1. Look up the partition leader in the cached metadata
2. Resolve the start offset (`:earliest` / `:latest` / `:committed` / an offset)
3. Subscribe the partition at the leader's fetcher (`Grada.Fetcher`, one per
   broker, as the Java client's fetcher): one connection and one Fetch for
   every partition of that broker, with a fetch session (KIP-227), so after
   the first request only partitions whose position changed are listed
4. The fetcher reads ahead by itself: up to two deliveries per partition
   that the consumer has not processed yet, so the broker round trip
   overlaps the callbacks
5. Call `handle_record/1` for each record
6. Call `after_poll/3` once per delivery, and give the delivery back to the
   fetcher
7. Repeat

Kafka answers one request per connection at a time, so a partition must
not wait behind a long poll for others. The fetcher asks with no wait, and
long-polls (`fetch_max_wait_ms`) only after an empty response while every
partition has room for more records. After an empty response with a
partition out of room it waits until that partition has room again (or
`fetch_max_wait_ms`).

As in Java, `fetch_max_bytes` bounds the memory the read-ahead takes: it
caps the bytes fetched that the client's consumers have not processed yet,
every broker and partition together. While they are at the limit, the fetchers wait
for the consumers, and a fetcher with nothing pending still asks, so no
broker stalls.

### The critical path

The fetcher only splits the Fetch response per partition (sub-binaries, no
copy), so the records reach each consumer undecoded: they are neither
decoded in a shared process nor copied between processes, and partitions
are decoded in parallel.
The consumer decodes them **one record batch at a time** and calls
`handle_record/1` for that batch's records before decoding the next: only
a batch of records is alive at once,
which keeps garbage collection cheap even for large fetches. The prefetch
offset comes from the batch headers alone.

If a callback changes the position (`{:seek, n}`, an exception), the
records read ahead no longer match: they are dropped and the partition is
fetched again from the new position.

### Callbacks

Implement these in your `use Grada` module:

```elixir
defmodule MyClient do
  use Grada

  @impl true
  def handle_record(%Grada.ConsumerRecord{} = record) do
    # record: topic, partition, offset, key, value, timestamp, headers, attributes
    handle(record)
    :ok
  end

  @impl true
  def after_poll(_topic, _partition, next_offset) do
    # next_offset is the first offset NOT yet consumed (last + 1)
    :commit
  end
end
```

#### `handle_record/1`

| Return | Meaning |
|---|---|
| `:ok` | Processed; do not commit |
| `:commit` | Commit `offset + 1` for this record (slow if used for every record) |

Any other return value is a bug, treated as an error: it is logged and the
callback is called again with the same records after 5 seconds, as when it
raises.

If the callback **raises**, the consumer calls it again with the same
record after 5 seconds, without end: a record that always fails stops its
partition. Catch what will never work and set it aside; see
[Handling Errors](howto/handling-errors.md).

#### `handle_records/3` (optional)

Define it instead to get the records of each record batch in one call, in
offset order, as the records a Java `poll()` returns (for bulk inserts, for
example). `handle_record/1` is then not called.

```elixir
@impl true
def handle_records(topic, partition, records) do
  MyRepo.insert_all(Event, Enum.map(records, &to_row/1))
  :ok
end
```

| Return | Meaning |
|---|---|
| `:ok` | Processed; do not commit |
| `:commit` | Commit the offset after the last of these records |

If it **raises**, the same records are retried after 5 seconds, as with
`handle_record/1`.

#### `after_poll/3`

The third argument is **`next_offset`** — not the last processed offset.

| Return | Meaning | Java |
|---|---|---|
| `:ok` | Continue from `next_offset`; no commit | — |
| `:commit` | Commit `next_offset` and continue | `commitSync()` |
| `{:seek, n}` | Continue from `n` if `n` is past the last processed offset | `seek()` |

If it **raises**, the records of that delivery are delivered again after 5
seconds: `handle_record/1` sees them twice.

Prefer committing from `after_poll/3` over per-record `:commit`. Do **not**
mix both on the same consumer: commits only move forward, so committing twice
is just wasted requests.

#### `on_commit/4` (optional)

Called after every offset commit (a callback's `:commit`, or a group
auto-commit), as Java `OffsetCommitCallback`, with the committed next
offset and `:ok` or `{:error, reason}`. A failed commit is not retried;
the next one commits a later offset.

### Start positions

| `start_at` | Behaviour |
|---|---|
| `:latest` (default) | Log end offset (only new records) |
| `:earliest` | Beginning of the log |
| `:committed` | The group's committed offset; if none, `auto_offset_reset`; out-of-range values are clamped |
| integer | Absolute offset |

`:committed` uses the group in `group_id`. Details in
[Offsets & Consumer Groups](offsets-and-groups.md).

### Recovery

| Error | Consumer reaction |
|---|---|
| `:not_leader_for_partition` | Refresh metadata, re-resolve leader, retry |
| `:offset_out_of_range` | Resolve `start_at` again (`:earliest`, `:latest`, `:committed` clamped to the log); an integer `start_at` goes to `auto_offset_reset` instead, as Java's `auto.offset.reset`; `:latest` if that fails |

These do not raise; the process recovers in place after a brief delay.

### Pause and stop

```elixir
MyClient.pause(:consumers, true)
Grada.Consumer.stop(MyClient, "events")
Grada.Consumer.stop_all(MyClient)
MyClient.pause(:consumers, false)
```

While paused, the delivery being processed finishes and nothing more
reaches the callbacks; `Grada.Consumer.stop_all/1` pauses and stops in one
call. It waits up to 30 seconds and returns
`{:error, :consumer_stop_timeout}` if some are still running. Configured
(`assign`) consumers start again at the next metadata refresh unless
consumers are paused.

One partition at a time, assigned or of a group (Java `pause()`, `resume()`
and `seek()`):

```elixir
MyClient.pause("events", 3, true)   # nothing of it reaches the callbacks
MyClient.pause("events", 3, false)  # continues where it was
MyClient.seek("events", 3, 1_000)   # continues from offset 1000
```

They do not wait for the consumer: a delivery being processed finishes
first, and the partition's own callbacks can call them. They return
`{:error, :consumer_not_found}` if the partition has no consumer in this
node.

## Subscribed topics (consumer groups)

For multi-instance parallel consumption with **automatic rebalance**:

```elixir
{:ok, pid} =
  MyClient.subscribe(["events", "audit"],
    group_id: "my-service",
    auto_offset_reset: :earliest,
    session_timeout_ms: 30_000,
    heartbeat_interval_ms: 3_000
  )

# later
MyClient.unsubscribe(pid)
```

This joins the group, receives its partitions (range assignor by default,
as Java; see `partition_assignment_strategy`), and starts one
`Grada.Consumer` per assigned topic-partition with `start_at: :committed`.
The same `handle_record/1` / `after_poll/3` callbacks apply.

Offsets are committed as Java's `enable.auto.commit` (`enable_auto_commit`,
default `true`): each worker commits its position (the offset after the
last record processed) at most `auto_commit_interval_ms` (default `5_000`)
after a delivery, and when it stops (revocation, `unsubscribe/1`, the
client stopping).
`:commit` from a callback still commits at once. Delivery is at least
once: records processed since the last commit are delivered again after a
crash. Auto-commit is only for group members, not for `assign` or
`Grada.Consumer.start/4` consumers.

Pass `rebalance_listener: pid` (Java `ConsumerRebalanceListener`) to receive
`{:grada_rebalance, consumer_pid, :partitions_assigned | :partitions_revoked,
[{topic, partition}]}`. As in Java, `:partitions_assigned` arrives after every
rebalance, with an empty list when the member got nothing new;
`:partitions_revoked` arrives before every eager rebalance and, with
cooperative-sticky, only when partitions are given up. A static member
(`group_instance_id`) fenced by another with the same id stops with
`{:shutdown, :fenced_instance_id}`, which reaches the `subscribe/3` caller
through its link.

See [Offsets & Consumer Groups](offsets-and-groups.md) for protocol details,
options, custom `Grada.Group.Member` implementations, and limitations.

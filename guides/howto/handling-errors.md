# Handling Errors

Grada retries by itself what can succeed later: leaders that move, brokers
that restart, connections that drop. What is left to the application is
deciding what to do with the errors that do not go away. This guide shows
the usual patterns; [Errors](../errors.md) lists every reason.

## Sending

### Wait for the outcome when it matters

`send/4` returns `:ok` once the record is queued, before Kafka has it. When
the caller must know, use `send_sync/4`, or a callback:

```elixir
case MyClient.send_sync("payments", payload, key: payment.id) do
  {:ok, %Grada.RecordMetadata{offset: offset}} -> {:ok, offset}
  {:error, reason} -> {:error, reason}
end
```

```elixir
:ok = MyClient.send("payments", payload, key: payment.id, callback: {self(), payment.id})

receive do
  {id, {:ok, _metadata}} -> mark_sent(id)
  {id, {:error, reason}} -> mark_failed(id, reason)
end
```

Many processes calling `send_sync/4` at once still batch together: only
the caller waits.

### Errors you get are final

Retriable errors are retried until `delivery_timeout_ms` (2 minutes by
default). An error that reaches you is one that did not go away in that
time, or one that cannot (a record too large, an authorization failure).
Retrying it at once usually fails again. Either:

* **fail the operation**, if the caller can tell its own client (an HTTP
  request answering 503);
* **keep it and send it later**, from your own outbox: a database table
  written in the same transaction as the change that produced the record,
  and a process that sends what is pending (the *transactional outbox*
  pattern). This is the way to never lose a record whose source of truth
  is your database.

### Errors at once

These come back without retries, and mean the record was never queued:

| Reason | Do |
|---|---|
| `:topic_not_found` | Create the topic, or fix its name |
| `:partition_not_found` | Use a partition the topic has |
| `:message_size_too_large` | Raise `max_request_size` (and the broker's `message.max.bytes`), or send less. The broker's limit comes later, as a dropped batch |
| `:service_not_available` | Producers are paused (`Grada.pause/3`): resume them |

When `buffer_memory` is full, `send/4` waits for room up to
`delivery_timeout_ms` + 5 s and then returns `{:error, :timeout}`; that
record was dropped (it never left the open batch): send it again.

## Consuming

### A callback that raises is called again

If `handle_record/1`, `handle_records/3` or `after_poll/3` raises, or
returns something it may not, the consumer waits 5 seconds and calls it
again with the same records, without end: the partition does not move past
a record that keeps failing (an `after_poll/3` that fails repeats the whole
fetch, `handle_record/1` included). That is right for a transient failure (a database restarting) and wrong for a
record that will never be processed (bad data, a *poison* record).

Decide which is which in the callback:

```elixir
@impl true
def handle_record(%Grada.ConsumerRecord{} = record) do
  case Orders.process(record.value) do
    :ok ->
      :ok

    # will never work: set it aside and go on
    {:error, :invalid_order} = error ->
      DeadLetters.put(record, error)
      :ok

    # may work later: raise, and the consumer retries in 5 s
    {:error, reason} ->
      raise "order #{record.key} failed: #{inspect(reason)}"
  end
end
```

### A dead letter topic

`DeadLetters.put/2` can send the record to another topic, with why it
failed in its headers, so it can be inspected and replayed later:

```elixir
defmodule DeadLetters do
  def put(%Grada.ConsumerRecord{} = record, error) do
    headers = [
      {"dlt.topic", record.topic},
      {"dlt.partition", Integer.to_string(record.partition)},
      {"dlt.offset", Integer.to_string(record.offset)},
      {"dlt.error", inspect(error)}
      | record.headers
    ]

    {:ok, _} = MyClient.send_sync(record.topic <> ".dlt", record.value, key: record.key, headers: headers)
    :ok
  end
end
```

`send_sync/4` here, so the record is in the dead letter topic before the
consumer moves past it.

### A stuck consumer in a group

In a group, a callback that does not return for `max_poll_interval_ms`
(5 minutes) makes its member rejoin the group, as Java: the rebalance
gives the partition to a new worker, in this member or another, which
retries the same records. A callback that raises does not trigger it: it
is retried every 5 s, as above.

### Commits that fail

Group members commit their position by themselves every
`auto_commit_interval_ms` (5 s) and when they stop (`enable_auto_commit`,
as Java), and at once when a callback returns `:commit`. A commit can fail
during a rebalance (`:rebalance_in_progress`, `:illegal_generation`) or
while the coordinator moves. Nothing is lost: the next commit covers
those offsets, and if the partition moved, its new owner starts from the
last commit that worked, so some records are processed twice (at least
once). `c:Grada.on_commit/4` tells you, for both kinds of commit:

```elixir
@impl true
def on_commit(topic, partition, offset, {:error, reason}) do
  Logger.warning("commit #{topic}:#{partition}@#{offset} failed: #{inspect(reason)}")
end

def on_commit(_topic, _partition, _offset, :ok), do: :ok
```

### Processing twice

Because delivery is at least once, design processing so that a repeat is
harmless: keep the ids of what was processed (the record's key, an id in
its value, or `{topic, partition, offset}`) with its effects, in the same
transaction, and skip ids you have. The
[consumer group tutorial](../tutorials/consumer-group-service.md) does it
with an ETS table.

## Admin and metadata calls

`Grada.Admin` and the metadata functions (`describe_topic/3`,
`end_offsets/3`, ...) do not retry, except group calls while the
coordinator is not ready. They are usually called from tools and
dashboards, which can show the error, or retry it themselves:

```elixir
def with_retries(fun, attempts \\ 3) do
  case fun.() do
    {:error, _} when attempts > 1 ->
      Process.sleep(500)
      with_retries(fun, attempts - 1)

    result ->
      result
  end
end

with_retries(fn -> Grada.committed(MyClient, "orders", "billing") end)
```

## Seeing errors

* **Telemetry**: `[:grada, :producer, :batch]` with `result: {:error, _}`
  is a dropped batch; `[:grada, :producer, :retry]` a retry round;
  `[:grada, :connection, :connect]` with an error a broker that cannot be
  reached. Alert on the first, graph the others; see
  [Monitoring](../monitoring.md).
* **Logs**: retries and recoveries are warnings; what Grada gave up on is
  an error.
* **`status/1`**: batches `retrying`, callers `waiting` for buffer room,
  a lag that grows.

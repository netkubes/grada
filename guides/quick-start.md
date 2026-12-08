# Quick Start

This guide gets you from a blank module to sending, fetching, and consuming
against a local Kafka broker. Names follow the Java client.

> **Need a local broker?** From a checkout of Grada, start a single-node
> Kafka 4.1 broker with:
>
> ```bash
> docker compose -f examples/docker-compose.yml up -d --wait
> ```

## 1. Define a client module

```elixir
defmodule MyClient do
  use Grada

  @impl true
  def handle_record(%Grada.ConsumerRecord{offset: offset, key: key, value: value}) do
    IO.inspect({offset, key, value}, label: "record")
    :ok
  end
end
```

`use Grada` injects `child_spec/1`, `start_link/1`, and shorthand wrappers
(`send/3`, `fetch/4`, `subscribe/2`, …) that bind the first argument to your
module.

Optional: isolate app-env config with `use Grada, otp_app: :my_app` (see
[Configuration](configuration.md)).

## 2. Start it under your application supervisor

```elixir
# lib/my_app/application.ex
children = [
  {MyClient,
   bootstrap_servers: ["127.0.0.1:9092"],
   assign: [
     [topic: "events", start_at: :latest]
   ]}
]

opts = [strategy: :one_for_one, name: MyApp.Supervisor]
Supervisor.start_link(children, opts)
```

On start, Grada:

1. Merges config into `:persistent_term`
2. Opens connections to the bootstrap servers and fetches cluster metadata
3. Negotiates API versions
4. Starts a consumer process per assigned topic-partition

If Kafka is temporarily unreachable, the service keeps the seed brokers and
retries with exponential backoff instead of crash-looping. Until `events`
exists, it logs `Could not start consumer for events: topic not found` at
each metadata refresh.

## 3. Create the topic

```elixir
:ok = MyClient.create_topic("events", num_partitions: 8, replication_factor: 1)
```

Grada does not create topics when sending to them: `send/4` to a topic that
does not exist returns `{:error, :topic_not_found}`. The consumers of
`assign` start with the metadata `create_topic/3` refreshes.

## 4. Send records

```elixir
# Batched; returns once the partition producer has queued the record
:ok = MyClient.send("events", "hello", key: "user-1")

# Waits for the ack and returns the record metadata
{:ok, %Grada.RecordMetadata{partition: p, offset: offset}} =
  MyClient.send_sync("events", "hello", key: "user-1")
```

Partition selection when `:partition` is omitted, as in the Java client:

- with a `:key` → murmur2 of the key, so the same key lands on the same
  partition whichever client sent it
- with a `nil` key (the default) → the sticky partitioner: one partition
  until its batch is full, then the next

See [Producing](producing.md) for acks, batching, headers, and timestamps.

## 5. One-shot fetch

```elixir
{:ok, records} = MyClient.fetch("events", 0, 0)
# records = [{offset, key, value, %{attributes, timestamp, headers}}, ...]
```

Useful for tooling and tests. For continuous consumption, use `assign` or
`subscribe/2`.

## 6. Offsets

```elixir
{:ok, [0, 1, 2, 3, 4, 5, 6, 7]} = MyClient.partitions_for("events")
{:ok, %{0 => 0, 1 => 0, 2 => 0, 3 => 0, 4 => 0, 5 => 0, 6 => 0, 7 => 0}} =
  MyClient.beginning_offsets("events")   # partition => offset
{:ok, end_offsets} = MyClient.end_offsets("events")
```

## 7. Consumer group (optional)

For multi-instance load-balanced consumption, of a topic this client does
not also assign (a topic is either assigned or subscribed, not both, in one
client):

```elixir
MyClient.create_topic("orders", num_partitions: 8)   # once
{:ok, _pid} = MyClient.subscribe(["orders"], group_id: "my-app")
```

Run the same `subscribe` on each instance; Kafka spreads the partitions over them
(range assignor by default, as Java) and moves them when instances come
and go. See [Offsets & Consumer Groups](offsets-and-groups.md).

Members commit their position every `auto_commit_interval_ms` (5 seconds)
and when they stop, as Java's `enable.auto.commit`; returning `:commit`
from a callback commits at once.

## 8. Pause / resume

```elixir
MyClient.pause(:producers)      # reject new sends
MyClient.pause(:consumers)      # stop fetching
MyClient.pause(:all, false)     # resume everything
```

## 9. Clean up

```elixir
:ok = MyClient.delete_topic("orders")
:ok = MyClient.delete_topic("events")
```

## Next steps

- [Your First Grada App](tutorials/first-app.md) and
  [A Consumer Group Service](tutorials/consumer-group-service.md) — step-by-step
  tutorials, with working projects
- [Configuration](configuration.md) — every option and multi-cluster setups
- [Consuming](consuming.md) — callbacks, `:commit`, recovery behaviour
- [Offsets & Consumer Groups](offsets-and-groups.md) — rebalance + `start_at: :committed`
- [TLS & Security](tls.md) — peer verification and local self-signed brokers

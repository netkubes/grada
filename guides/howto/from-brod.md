# Coming from brod

[brod](https://github.com/kafka4beam/brod) is the Erlang client most BEAM
applications use, directly or through `broadway_kafka`. Grada covers the
same ground (producing, partition and group consumers, offsets, topics)
with Java's names and defaults, and adds an idempotent producer,
cooperative-sticky rebalancing and an admin client for configs, groups,
ACLs and quotas.

## The client

```elixir
:ok = :brod.start_client([{"kafka1", 9092}], :my_client, ssl: true, sasl: {:plain, "user", "pass"})
:ok = :brod.start_producer(:my_client, "orders", [])
```

```elixir
defmodule MyClient do
  use Grada
end

{MyClient,
 bootstrap_servers: ["kafka1:9092"],
 security_protocol: :sasl_ssl,
 sasl_mechanism: "PLAIN",
 sasl_username: "user",
 sasl_password: "pass"}
```

The client is a module instead of an atom, started as a supervisor child.
Producers start by themselves on the first record of a partition: there is
no `start_producer`.

| brod client config | Grada |
|---|---|
| endpoints `[{host, port}]` | `bootstrap_servers: ["host:port"]` (`[[host: h, port: p]]` also works) |
| `ssl: true \| [ssl options]` | `security_protocol: :ssl`, options in `socket_opts` |
| `sasl: {:plain \| :scram_sha_256 \| :scram_sha_512, user, pass}` | `sasl_mechanism: "PLAIN" \| "SCRAM-SHA-256" \| "SCRAM-SHA-512"`, `sasl_username`, `sasl_password` |
| `connect_timeout` | `socket_connection_setup_timeout_ms` |
| `request_timeout` | `request_timeout_ms` |
| `reconnect_cool_down_seconds` | `reconnect_backoff_ms`, `reconnect_backoff_max_ms` |
| `client_id` (the atom) | `client_id` (a string) |
| `extra_sock_opts` | `socket_opts` |
| `auto_start_producers`, `default_producer_config` | not needed: producers start on demand, with the client's config |

## Producing

| brod | Grada |
|---|---|
| `:brod.produce_sync(client, topic, partition, key, value)` | `MyClient.send_sync(topic, value, key: key, partition: p)` |
| `:brod.produce_sync_offset(...)` | `send_sync/4` returns `{:ok, %Grada.RecordMetadata{offset: offset}}` |
| `:brod.produce(...)` + `#brod_produce_reply{}` | `MyClient.send(topic, value, key: key, callback: {pid, tag})` → `{tag, {:ok, metadata} \| {:error, reason}}` |
| `:brod.produce_cb(..., fun)` | `send/4` with `callback:` |
| `:brod.produce_no_ack(...)` | `send/4` (returns once queued) |
| partitioner `:hash` / `:random` / a fun | `:key` (murmur2, as Java) / no key (sticky partitioner) / `:partition` |
| a value `[%{key: k, value: v, headers: h}]` (batch) | one `send/4` per record: they are batched |

Partitioning differs: brod's `:hash` partitioner uses `erlang:phash2`,
Grada uses murmur2 like Java. **The same key goes to a different partition**
than with brod. A topic produced by both clients at once does not keep a
key's records together; switch producers per topic, or pass `:partition`
computed as before.

| brod producer config | Grada (client config, for every partition) |
|---|---|
| `required_acks` (-1) | `acks: :all` (also `0`, `1`) |
| `ack_timeout` | `request_timeout_ms` |
| `max_linger_ms` (0), `max_linger_count` | `linger_ms` (5) |
| `max_batch_size` | `batch_size` (16 KB) and `max_request_size` |
| `partition_buffer_limit`, `partition_onwire_limit` | `buffer_memory` (all partitions), `max_in_flight_requests_per_connection` |
| `max_retries`, `retry_backoff_ms` | `delivery_timeout_ms`: retries until then |
| `compression` | `compression_type` (same optional NIFs: `snappyer`, `lz4b`, `ezstd`) |
| — | `enable_idempotence: true` (only with `acks: :all`): a same-epoch retry keeps its sequences; an epoch bump can write a stored batch again |

## Consuming

### Partition consumers

| brod | Grada |
|---|---|
| `:brod.start_consumer` + `:brod.subscribe(client, pid, topic, partition, opts)` | the `assign` config, or `Grada.Consumer.start(MyClient, topic, partition, start_at: ...)` |
| `#kafka_message_set{}` messages to the subscriber | `handle_records/3` (or `handle_record/1`) of the client module |
| `:brod.consume_ack(pid, offset)` | not needed: the next batch comes after the callback returns |
| `begin_offset: :earliest \| :latest \| offset` | `start_at: :earliest \| :latest \| offset`, or `:committed` |
| `prefetch_count`, `prefetch_bytes` | `fetch_max_bytes`, `max_partition_fetch_bytes` |
| `offset_reset_policy` | `auto_offset_reset`: where partitions the group never committed start, and where an offset `start_at` out of range goes; otherwise on `:offset_out_of_range` a consumer starts again from its `start_at` |
| `:brod.fetch(client, topic, partition, offset)` | `MyClient.fetch(topic, partition, offset)` |
| `:brod.resolve_offset(hosts, topic, partition, time)` | `Grada.beginning_offsets/3`, `end_offsets/3`, `offsets_for_times/4` |

### Group subscribers

`brod_group_subscriber_v2` starts a process per partition and calls a
callback module; that is what `subscribe/3` does, with the callbacks in the
client module:

```elixir
defmodule MyApp.OrdersSubscriber do
  @behaviour :brod_group_subscriber_v2

  def init(_info, config), do: {:ok, config}

  def handle_message(message, state) do
    process(message)
    {:ok, :commit, state}
  end
end

:brod_group_subscriber_v2.start_link(%{
  client: :my_client,
  group_id: "billing",
  topics: ["orders"],
  cb_module: MyApp.OrdersSubscriber,
  message_type: :message,
  consumer_config: [begin_offset: :earliest]
})
```

```elixir
defmodule MyClient do
  use Grada

  @impl true
  def handle_record(%Grada.ConsumerRecord{} = record) do
    process(record)
    :ok
  end
end

MyClient.subscribe(["orders"], group_id: "billing", auto_offset_reset: :earliest)
```

brod's `{:ok, :commit, state}` acknowledges the message for the next
periodic commit; Grada's group members do that by themselves
(`enable_auto_commit`, every `auto_commit_interval_ms`). To commit at once
instead, return `:commit` from `after_poll/3` (once per fetch), or from
`handle_record/1` (once per record, much slower). Per-partition state (brod's `init/2`
state) has no slot in Grada's callbacks: keep it in ETS or in your own
processes, keyed by `{topic, partition}`.

| brod group config | Grada `subscribe/3` option |
|---|---|
| `session_timeout_seconds` | `session_timeout_ms` |
| `heartbeat_rate_seconds` | `heartbeat_interval_ms` |
| `rebalance_timeout_seconds` | `rebalance_timeout_ms` |
| `offset_commit_interval_seconds` | `auto_commit_interval_ms` (with `enable_auto_commit`, on by default) |
| `partition_assignment_strategy: :roundrobin_v2` | `partition_assignment_strategy: ["roundrobin"]`; also `"range"` and `"cooperative-sticky"` |
| `group_instance_id` | `group_instance_id` |
| `brod_group_member` behaviour | `Grada.Group.Member` |

## Topics, groups and offsets

| brod | Grada |
|---|---|
| `:brod.get_metadata(hosts, topics)` | `Grada.describe_cluster/2`, `list_topics/2`, `describe_topic/3` |
| `:brod.create_topics(hosts, [config], opts)` | `MyClient.create_topic(topic, num_partitions: n, replication_factor: r)` |
| `:brod.delete_topics(hosts, topics, timeout)` | `MyClient.delete_topic(topic)` |
| `:brod.list_all_groups`, `:brod.describe_groups` | `Grada.Admin.list_consumer_groups/2`, `describe_consumer_groups/2` |
| `:brod.fetch_committed_offsets(client, group)` | `Grada.Admin.list_consumer_group_offsets/2`, `Grada.committed/4` |

## broadway_kafka

Grada has no Broadway producer yet: `broadway_kafka` is built on brod.
A Grada consumer group already processes partitions in parallel, one
process each; for Broadway's batching and acknowledgement stages, keep
`broadway_kafka` or call into Broadway from the callbacks.

## Telemetry

Grada emits events for batches, requests, fetches, commits, rebalances and
connections, with `Telemetry.Metrics` definitions for Prometheus or
LiveDashboard ([Monitoring](../monitoring.md)).

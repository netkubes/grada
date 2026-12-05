# Coming from the Java Client

Grada's API is named after the Java client's: its configs are Java's in
snake case (`linger.ms` is `linger_ms`), with Java's defaults for producing
and fetching (a few connection and group defaults differ; see the
[Configuration Reference](../configuration-reference.md)), and its
functions are Java's methods (`send`, `subscribe`, `committed`,
`describeConfigs`...). What changes is the shape: there is no `poll()`
loop, and one module plays `KafkaProducer`, `KafkaConsumer` and `Admin`.

## One client module

```java
Properties props = new Properties();
props.put("bootstrap.servers", "kafka1:9092,kafka2:9092");
props.put("acks", "all");
props.put("linger.ms", 10);
KafkaProducer<String, String> producer = new KafkaProducer<>(props, new StringSerializer(), new StringSerializer());
```

```elixir
defmodule MyClient do
  use Grada
end

# in the application's children
{MyClient, bootstrap_servers: ["kafka1:9092", "kafka2:9092"], acks: :all, linger_ms: 10}
```

The module is the producer, the consumers and the admin client of one
cluster, under your supervision tree; it lives as long as the application.
Keys and values are binaries: serialize them yourself (`JSON.encode!/1`
on Elixir 1.18+, `Jason.encode!/1`, Protobuf, `:erlang.term_to_binary/1`).

Every option is in the [Configuration Reference](../configuration-reference.md),
with its Java name. Defaults that differ from Java's: `metadata_max_age_ms`
(30 s, Java 5 min), `connections_max_idle_ms` (60 s, Java 9 min),
`socket_connection_setup_timeout_ms` (30 s, Java 10 s),
`session_timeout_ms` (30 s, Java 45 s), `isolation_level`
(`:read_committed`) and `group_id` (`"grada"`).

## Producing

| Java | Grada |
|---|---|
| `producer.send(new ProducerRecord<>(topic, key, value))` | `MyClient.send(topic, value, key: key)` |
| `producer.send(record, callback)` | `MyClient.send(topic, value, key: key, callback: {pid, tag})`: `pid` gets `{tag, {:ok, metadata} \| {:error, reason}}` |
| `producer.send(record).get()` | `MyClient.send_sync(topic, value, key: key)` |
| `new ProducerRecord<>(topic, partition, timestamp, key, value, headers)` | `MyClient.send(topic, value, partition: p, timestamp: ts, key: key, headers: [{k, v}])` |
| `RecordMetadata` | `%Grada.RecordMetadata{topic, partition, offset, timestamp}` |
| `producer.partitionsFor(topic)` | `MyClient.partitions_for(topic)` |
| `producer.flush()` | no equivalent: `send_sync/4`, or callbacks |
| `producer.close()` | `Grada.Producer.stop_all(MyClient)` (pauses the producers, sends what is queued and stops them) |
| `BufferExhaustedException`, `max.block.ms` | `send/4` waits for room in `buffer_memory`, up to `delivery_timeout_ms` + 5 s, then returns `{:error, :timeout}` (the record is already queued) |
| Transactions | not supported |

Keys go to the same partitions as with Java's default partitioner
(murmur2), so both clients can produce to one topic and keep a key's
records together.

## Consuming

Java's consumer is a loop that calls `poll()`. Grada's consumers are
processes that call your module:

```java
consumer.subscribe(List.of("orders"));
while (running) {
  ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
  for (ConsumerRecord<String, String> record : records) {
    process(record);
  }
  consumer.commitSync();
}
```

```elixir
defmodule MyClient do
  use Grada

  @impl true
  def handle_record(%Grada.ConsumerRecord{} = record), do: process(record)

  # after the records of each fetch, as the end of a poll() loop
  @impl true
  def after_poll(_topic, _partition, _next_offset), do: :commit
end

{:ok, member} = MyClient.subscribe(["orders"], group_id: "billing")
```

Each partition has its own consumer process, so partitions are processed
in parallel; within one, records arrive in order.

| Java | Grada |
|---|---|
| `consumer.subscribe(topics)` | `MyClient.subscribe(topics, group_id: g)` → `{:ok, member}` |
| `consumer.unsubscribe()`, `close()` | `MyClient.unsubscribe(member)`, or stop its supervisor |
| `consumer.assign(partitions)` | the `assign` config, or `Grada.Consumer.start(MyClient, topic, partition, opts)` |
| `consumer.poll()` | the callbacks: `handle_record/1` per record, or `handle_records/3` per record batch |
| `ConsumerRecord` | `%Grada.ConsumerRecord{topic, partition, offset, timestamp, key, value, headers}` |
| `consumer.commitSync()` | return `:commit` from `after_poll/3` (or `handle_record/1`) |
| `commitAsync(callback)` / `OffsetCommitCallback` | `on_commit/4` |
| `enable.auto.commit`, `auto.commit.interval.ms` | `enable_auto_commit` (default `true`) and `auto_commit_interval_ms` options of `subscribe/3`: each partition commits its position every interval and when it stops |
| `consumer.seek(tp, offset)` | `MyClient.seek(topic, partition, offset)`, or `{:seek, n}` from `after_poll/3` |
| `seekToBeginning` / `seekToEnd` | `seek/4` with an offset from `beginning_offsets/3` / `end_offsets/3`, or `start_at: :earliest` / `:latest` when starting |
| `consumer.pause(tps)` / `resume(tps)` | `MyClient.pause(topic, partition, true \| false)` |
| `consumer.committed(tps)` | `MyClient.committed(topic, group)` |
| `beginningOffsets` / `endOffsets` / `offsetsForTimes` | `beginning_offsets/3`, `end_offsets/3`, `offsets_for_times/4` |
| `ConsumerRebalanceListener` | `rebalance_listener: pid` → `{:grada_rebalance, member, :partitions_assigned \| :partitions_revoked, tps}` |
| `group.instance.id` | `group_instance_id:` option of `subscribe/3` |
| `max.poll.interval.ms` | `max_poll_interval_ms:` option of `subscribe/3` |
| `group.protocol=consumer` (KIP-848) | not supported: the classic protocol |
| `isolation.level` | `isolation_level` (default `:read_committed`; Java's is `read_uncommitted`) |

A Java and a Grada consumer can be members of the same group: they speak
the same protocol and assignors (`range`, `roundrobin`,
`cooperative-sticky`).

## Admin

`Admin` methods are functions of `Grada.Admin`, with the same names in
snake case, and of `Grada` for topics and metadata:

| Java `Admin` | Grada |
|---|---|
| `createTopics` / `deleteTopics` | `Grada.create_topic/3`, `delete_topic/3` |
| `listTopics` / `describeTopics` / `describeCluster` | `Grada.list_topics/2`, `describe_topic/3`, `describe_cluster/2` |
| `describeConfigs` / `incrementalAlterConfigs` | `Grada.Admin.describe_configs/3`, `incremental_alter_configs/3` |
| `createPartitions` / `deleteRecords` | `Grada.Admin.create_partitions/3`, `delete_records/3` |
| `listConsumerGroups` / `describeConsumerGroups` / `deleteConsumerGroups` | `Grada.Admin.list_consumer_groups/2`, `describe_consumer_groups/2`, `delete_consumer_groups/2` |
| `listConsumerGroupOffsets` / `alterConsumerGroupOffsets` / `deleteConsumerGroupOffsets` | `Grada.Admin.list_consumer_group_offsets/2`, `alter_consumer_group_offsets/3`, `delete_consumer_group_offsets/3` |
| `removeMembersFromConsumerGroup` | `Grada.Admin.remove_members_from_consumer_group/3` |
| `describeAcls` / `createAcls` / `deleteAcls` | `Grada.Admin.describe_acls/2`, `create_acls/2`, `delete_acls/2` |
| `describeClientQuotas` / `alterClientQuotas` | `Grada.Admin.describe_client_quotas/3`, `alter_client_quotas/2` |
| `electLeaders`, `alterPartitionReassignments`, `listPartitionReassignments`, `describeLogDirs` | the same in `Grada.Admin` |

Java returns futures; Grada's functions return `{:ok, result}` or
`{:error, reason}` when the brokers answer.

## Errors and metrics

Java throws exceptions; Grada returns `{:error, reason}`, the Kafka error
in snake case (`:not_leader_for_partition`, `:topic_authorization_failed`).
What Java retries, Grada retries too, within the same `delivery_timeout_ms`
([Errors](../errors.md)).

Java's metrics (JMX) are telemetry events and `Telemetry.Metrics`
definitions here, with the same meanings where Java has one: `records-lag`,
`request-latency`, `buffer-available-bytes` (`buffer_memory` minus
`producer_buffered_bytes`)... ([Telemetry Reference](../telemetry.md)).

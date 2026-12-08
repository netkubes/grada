# Offsets & Consumer Groups

A group's committed offsets are where its members continue. Grada uses
them in two ways:

1. **Assigned partitions with `start_at: :committed`**: you choose the
   partitions (Java `assign()`) and the group only stores the offsets.
2. **Group membership** (`Grada.subscribe/3`, Java `subscribe()`): members
   join the group, Kafka spreads the partitions over them and moves them
   when members come and go (a rebalance), with Java's range, round-robin
   and cooperative-sticky assignors and static membership.

To inspect or change a group from outside (lag, offsets, members), see
[Administration](administration.md).

## Log offsets vs committed offsets

| Kind | API | Java | Meaning |
|---|---|---|---|
| Beginning | `beginning_offsets/3` | `beginningOffsets` | First offset of each partition |
| End | `end_offsets/3` | `endOffsets` | Offset the next record will get |
| Committed | `committed/4` | `committed` | The group's committed (next-to-consume) offset |
| By time | `offsets_for_times/4` | `offsetsForTimes` | First offset with a timestamp at or after a time, or `nil` |

```elixir
{:ok, %{0 => first}} = MyClient.beginning_offsets("events")
{:ok, %{0 => next}}  = MyClient.end_offsets("events")

{:ok, %{0 => committed}} = MyClient.committed("events", "my-group")
# committed is nil when the group never committed partition 0
```

### Offset semantics

- On a new, empty topic, the beginning and end offsets are both `0`
- After writing offset `0`, the beginning stays `0` and the end becomes `1`
- You can fetch from the beginning up to the end (fetching the end yields `[]`)

Kafka commits store the **next** offset to consume (last processed + 1).
Grada's `:commit` follows that convention.

## Coordinator routing

Committed offsets live in the group's *coordinator* broker, not in the
partition leader. Grada finds it with `FindCoordinator`, caches it, and
uses a connection of its own to it (`{:coordinator, group}` in
`status/1`). When the coordinator moves (`:not_coordinator_for_group`,
`:group_coordinator_not_available`), it finds it again.

## Assigned partitions + `start_at: :committed`

Use when **you** assign partitions (one process owns fixed partitions):

```elixir
assign: [
  [topic: "events", partitions: [0, 1], start_at: :committed]
],
group_id: "my-app"
```

Resolution order in the partition consumer:

1. OffsetFetch for `(group, topic, partition)`
2. If no offset → `auto_offset_reset` (`:latest`, the default, or `:earliest`)
3. If stored offset is outside `[first, next]` → clamp to the beginning or
   end offset
4. Begin fetching from the resolved position

These consumers do not auto-commit. Commit from `after_poll/3` with
`:commit` so restarts resume cleanly:

```elixir
def after_poll(_topic, _partition, _next_offset), do: :commit
```

Within a consumer, commits are **monotonic**: a commit that does not
advance past the last one it made (or the committed offset it started
from, with `start_at: :committed`) is skipped. A consumer started at
another position can move the group's offset backwards with its first
commit.

## Inspecting and changing groups

`Grada.Admin` reads and changes groups as Java's `Admin` does:

| Function | Java |
|---|---|
| `Grada.Admin.list_consumer_groups/2` | `listConsumerGroups` |
| `Grada.Admin.describe_consumer_groups/2` | `describeConsumerGroups` |
| `Grada.Admin.list_consumer_group_offsets/2` | `listConsumerGroupOffsets` |
| `Grada.Admin.list_consumer_group_lag/2` | `kafka-consumer-groups --describe` |
| `Grada.Admin.alter_consumer_group_offsets/3` | `alterConsumerGroupOffsets` |
| `Grada.Admin.delete_consumer_group_offsets/3` | `deleteConsumerGroupOffsets` |
| `Grada.Admin.remove_members_from_consumer_group/3` | `removeMembersFromConsumerGroup` |
| `Grada.Admin.delete_consumer_groups/2` | `deleteConsumerGroups` |

## Group membership

Membership with rebalances, similar to brod's `brod_group_subscriber_v2`:

| Module | Role |
|---|---|
| `Grada.Group.Coordinator` | Join / Sync / Heartbeat / Leave (it commits nothing) |
| `Grada.Group.Member` | Behaviour for assignment callbacks |
| `Grada.Group.Consumer` | High-level member: one `Grada.Consumer` per assigned TP |
| `Grada.Group.Assignor` | Range, round-robin and cooperative-sticky assignment, as Java's (leader only) |

```mermaid
flowchart TB
    App[MyClient.subscribe] --> GS[Group.Consumer]
    GS --> GC[Group.Coordinator]
    GC -->|Join/Sync/HB| Broker[(Group coordinator broker)]
    GC -->|assignments_received| GS
    GS --> S0[Consumer topic p0]
    GS --> S1[Consumer topic p1]
    S0 -->|Fetch + callbacks| Kafka[(Partition leaders)]
    S1 -->|Fetch + callbacks| Kafka
    S0 -->|OffsetCommit| Broker
    S1 -->|OffsetCommit| Broker
```

### Start a group consumer

```elixir
{:ok, pid} =
  MyClient.subscribe(["orders", "payments"],
    group_id: "orders-cg",
    auto_offset_reset: :earliest,
    session_timeout_ms: 30_000,
    heartbeat_interval_ms: 3_000,
    # the defaults, as Java enable.auto.commit
    enable_auto_commit: true,
    auto_commit_interval_ms: 5_000
  )

# later
MyClient.unsubscribe(pid)
```

The options (`group_id`, `auto_offset_reset`, `rebalance_listener`,
session and heartbeat timeouts, `enable_auto_commit`,
`auto_commit_interval_ms`, `partition_assignment_strategy`,
`group_instance_id`, `max_poll_interval_ms`...) are in the
[Configuration Reference](configuration-reference.md#options-of-subscribe).

What happens:

1. Coordinator discovers the group coordinator broker
2. JoinGroup with every strategy of `partition_assignment_strategy` and your
   topic list; the coordinator picks the first one all members support, so
   Grada and Java consumers can share a group
3. **Leader** runs that assignor (`Grada.Group.Assignor`)
4. SyncGroup → each member receives its topic-partitions
5. For each assignment, a `Grada.Consumer` starts with
   `start_at: :committed` and `group_id: group_id`
6. Heartbeats keep membership alive; errors trigger rebalance. A member
   that cannot join (`:inconsistent_group_protocol`, another assignor or
   session timeout than the group's; `:group_authorization_failed`;
   `:group_max_size_reached`) stops with `{:shutdown, reason}`, as Java's
   exceptions; other join errors are retried
7. Each worker commits its own offsets, straight to the coordinator broker:
   at once for `:commit`, and with `enable_auto_commit` (default) its
   position at most `auto_commit_interval_ms` after a delivery
8. In an eager rebalance (range, roundrobin) every worker commits its
   position and stops first; with cooperative-sticky only those of
   partitions given up do, and the kept ones commit with the new generation
9. A worker that stops by itself (a crash, `Grada.Consumer.stop/2`) is
   started again while its partition is assigned to the member; the
   workers go down with their member, even when it is killed
10. The leader checks the metadata every `metadata_max_age_ms`: a
    subscribed topic that gains partitions, or is created later, starts a
    rebalance, as in Java

A client consumes each partition once: a topic is either assigned
(`assign`) or subscribed, and subscribed by one group, in a client. A
worker that would take a partition another consumer of the client already
has fails with `{:error, {:already_consumed, pid}}` (logged, retried).

Run the **same** `subscribe` on multiple BEAM nodes/instances
with the same `group_id` and topics — Kafka rebalances partitions across
them.

### Message callbacks

Same as assigned partitions — implement on your `use Grada` module:

```elixir
def handle_record(%Grada.ConsumerRecord{} = record) do
  handle(record)
  :ok
end
```

With auto-commit, `:ok` is enough: delivery is at least once, and records
processed since the last commit are delivered again after a crash or to
the new owner. Return `:commit` (from `after_poll/3` or a record) to
commit at once, synchronously.

### Custom members

Implement `Grada.Group.Member` if you need something other than
`Grada.Group.Consumer` (e.g. custom worker pool):

* `assignments_received/4` — start workers for the new assignment
* `assignments_revoked/1` — stop all workers before rebalance
* Commits are yours: the coordinator commits nothing

### Limitations

* The classic group protocol (Join/Sync/Heartbeat), not KIP-848's
* Range, round-robin and cooperative-sticky (incremental rebalance,
  KIP-429: members keep consuming what they keep); no eager sticky
* A static member does not leave the group when it stops; another member
  with its `group_instance_id` replaces it (FENCED_INSTANCE_ID for the old one)
* No transactional offset commits

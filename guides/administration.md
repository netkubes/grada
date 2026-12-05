# Administration

`Grada.Admin` covers the operations of the Java `Admin` client that a Kafka
application or its operators need. Every function takes the client module
first:

```elixir
alias Grada.Admin
{:ok, groups} = Admin.list_consumer_groups(MyClient)
```

Topics are created, deleted and described with the client itself
(`MyClient.create_topic/2`, `MyClient.delete_topic/2`,
`MyClient.describe_topic/2`, `MyClient.describe_cluster/1`), and their
offsets read with `beginning_offsets/2`, `end_offsets/2` and
`offsets_for_times/3`.

| Area | Functions |
|---|---|
| Configs | `describe_configs/3`, `incremental_alter_configs/3` (topics and brokers) |
| Partitions and replicas | `create_partitions/3`, `elect_leaders/3`, `alter_partition_reassignments/2`, `list_partition_reassignments/2`, `describe_log_dirs/2` |
| Records | `delete_records/3` |
| Consumer groups | `list_consumer_groups/2`, `describe_consumer_groups/2`, `delete_consumer_groups/2`, `remove_members_from_consumer_group/3` |
| Group offsets | `list_consumer_group_offsets/2`, `alter_consumer_group_offsets/3`, `delete_consumer_group_offsets/3`, `list_consumer_group_lag/2` |
| ACLs | `describe_acls/2`, `create_acls/2`, `delete_acls/2` |
| Client quotas | `describe_client_quotas/3`, `alter_client_quotas/2` |

## Consumer groups

```elixir
{:ok, [%{group_id: "billing", state: "Stable", protocol_type: "consumer"}]} =
  Admin.list_consumer_groups(MyClient, states: ["Stable"])

{:ok, %{"billing" => %{state: "Stable", partition_assignor: "range", members: members}}} =
  Admin.describe_consumer_groups(MyClient, ["billing"])

# as kafka-consumer-groups --describe
{:ok, %{{"orders", 0} => %{committed: 990, end_offset: 1042, lag: 52}}} =
  Admin.list_consumer_group_lag(MyClient, "billing")
```

Resetting a group's offsets needs the group without active members, as in
Java: stop its consumers (or `remove_members_from_consumer_group/3` its
static members), then `alter_consumer_group_offsets/3` or
`delete_consumer_group_offsets/3`.

## ACLs

A binding is a map with the fields of Java's `AclBinding`; a filter is the
same map with the fields to match (missing ones match anything):

```elixir
:ok =
  Admin.create_acls(MyClient, [
    %{resource_type: :topic, name: "orders", pattern_type: :literal,
      principal: "User:billing", host: "*", operation: :read, permission_type: :allow}
  ])

{:ok, bindings} = Admin.describe_acls(MyClient, %{principal: "User:billing"})
{:ok, deleted} = Admin.delete_acls(MyClient, [%{principal: "User:billing", operation: :read}])
```

Without an authorizer, `describe_acls/2` answers
`{:error, {:security_disabled, message}}`, and `create_acls/2` names the
first binding that failed (`{:error, {binding, error}}`).

## Quotas

An entity is a map of entity types (`"user"`, `"client-id"`, `"ip"`) to
names, `nil` being the default entity:

```elixir
:ok = Admin.alter_client_quotas(MyClient, %{%{"user" => "billing"} => %{"producer_byte_rate" => 1_048_576}})
{:ok, %{%{"user" => "billing"} => %{"producer_byte_rate" => 1048576.0}}} =
  Admin.describe_client_quotas(MyClient, [{"user", "billing"}])

# nil removes a quota
:ok = Admin.alter_client_quotas(MyClient, %{%{"user" => "billing"} => %{"producer_byte_rate" => nil}})
```

## Replicas

```elixir
# leaders back to their preferred replicas (after a broker restart)
{:ok, results} = Admin.elect_leaders(MyClient, :preferred, nil)

# move a partition, then follow it
:ok = Admin.alter_partition_reassignments(MyClient, %{{"orders", 0} => [2, 3, 4]})
{:ok, %{{"orders", 0} => %{adding_replicas: [4], removing_replicas: [1]}}} =
  Admin.list_partition_reassignments(MyClient)

# disk use per broker, directory and partition
{:ok, %{1 => dirs}} = Admin.describe_log_dirs(MyClient, [1])
```

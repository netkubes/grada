# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Admin do
  @moduledoc """
  Cluster administration, named as the Java `Admin` client: configs,
  partitions and replicas, records, consumer groups, ACLs and client
  quotas. Topics are created and deleted with `Grada.create_topic/3` and
  `Grada.delete_topic/3`, and described with `Grada.describe_cluster/2` and
  `Grada.describe_topic/3`.

  A resource is `{:topic, name}` or `{:broker, broker_id}`. Requests go
  where Java sends them: a broker's configs and log dirs to that broker,
  record deletions to each partition's leader, group listings to every
  broker, group operations to the group's coordinator, the rest to any
  broker (which forwards to the controller).

  An ACL binding is a map (Java `AclBinding`, see `t:acl_binding/0`):

      %{resource_type: :topic, name: "events", pattern_type: :literal,
        principal: "User:alice", host: "*", operation: :read, permission_type: :allow}

  and a filter (Java `AclBindingFilter`) the same map with any key left
  out (or `:any`) to match every value.

  Group operations retry while the group coordinator is not ready (a new
  `__consumer_offsets` topic, a coordinator that moved), as Java's.

  See the [Administration](administration.html) guide.

  ## Examples

      iex> Grada.Admin.describe_configs(MyClient, {:topic, "events"}, ["retention.ms"])
      {:ok, %{"retention.ms" => %{value: "604800000", source: :default_config, read_only: false, sensitive: false}}}

      iex> Grada.Admin.list_consumer_group_lag(MyClient, "billing")
      {:ok, %{{"events", 2} => %{committed: 1, end_offset: 4, lag: 3}}}
  """
  import Grada.Requests

  import Grada.Groups, only: [retry_coordinator: 1]

  @typedoc "A topic or a broker, whose configs `describe_configs/3` reads."
  @type resource :: {:topic, Grada.topic()} | {:broker, Grada.broker_id()}

  @typedoc "A partition of a topic."
  @type topic_partition :: {Grada.topic(), Grada.partition()}

  @typedoc """
  A config change of `incremental_alter_configs/3`; `:append` and
  `:subtract` are for list configs.
  """
  @type config_op ::
          {name :: String.t(), :set, String.t()}
          | {name :: String.t(), :delete}
          | {name :: String.t(), :append | :subtract, String.t()}

  @typedoc """
  An ACL (Java `AclBinding`). `pattern_type` defaults to `:literal` and
  `host` to `"*"` when creating. In a filter (Java `AclBindingFilter`),
  every key is optional and `:any` (or leaving it out) matches every value;
  `pattern_type: :match` also matches the wildcard and prefixed ACLs that
  apply to `name`.
  """
  @type acl_binding :: %{
          optional(:resource_type) =>
            :any | :topic | :group | :cluster | :transactional_id | :delegation_token | :user,
          optional(:name) => String.t() | :any,
          optional(:pattern_type) => :any | :match | :literal | :prefixed,
          optional(:principal) => String.t() | :any,
          optional(:host) => String.t() | :any,
          optional(:operation) =>
            :any
            | :all
            | :read
            | :write
            | :create
            | :delete
            | :alter
            | :describe
            | :cluster_action
            | :describe_configs
            | :alter_configs
            | :idempotent_write
            | :create_tokens
            | :describe_tokens,
          optional(:permission_type) => :any | :deny | :allow
        }

  @typedoc """
  A client quota entity, by entity type: `"user"`, `"client-id"` or `"ip"`;
  a `nil` name is the default entity of that type.
  """
  @type quota_entity :: %{String.t() => String.t() | nil}

  @typedoc "A config's value and where it comes from."
  @type config_entry :: %{
          value: String.t() | nil,
          source: atom,
          read_only: boolean,
          sensitive: boolean
        }

  @doc group: "Configs"
  @doc """
  The configuration of a topic or broker: `%{name => entry}`, every entry
  or only those named in `names` (Java `describeConfigs`). `source` says
  where the value comes from: `:topic_config`, `:dynamic_broker_config`,
  `:static_broker_config`, `:default_config`...; sensitive values are `nil`.

  ## Examples

      iex> Grada.Admin.describe_configs(MyClient, {:topic, "events"}, ["cleanup.policy"])
      {:ok, %{"cleanup.policy" => %{value: "delete", source: :default_config, read_only: false, sensitive: false}}}

      iex> Grada.Admin.describe_configs(MyClient, {:broker, 1}, ["log.retention.hours"])
      {:ok, %{"log.retention.hours" => %{value: "168", source: :default_config, read_only: true, sensitive: false}}}
  """
  @spec describe_configs(Grada.service_id(), resource, [String.t()] | nil) ::
          {:ok, %{String.t() => config_entry}} | {:error, term}
  def describe_configs(service_id, resource, names \\ nil) do
    {type, name} = resource_key(resource)
    req = req_describe_configs(resources: [{type, name, names}])

    case request(service_id, resource, req) do
      {:ok, %{{^type, ^name} => %{configs: configs}}} -> {:ok, configs}
      {:ok, %{{^type, ^name} => %{error: error}}} -> {:error, error}
      {:error, error} -> {:error, error}
    end
  end

  @doc group: "Configs"
  @doc """
  Changes some configs of a topic or broker (Java
  `incrementalAlterConfigs`): `{name, :set, value}`, `{name, :delete}`
  (back to the default), `{name, :append, value}` or `{name, :subtract,
  value}` (the last two for list configs). The others are left as they are.

  ## Examples

      iex> Grada.Admin.incremental_alter_configs(MyClient, {:topic, "events"}, [
      ...>   {"retention.ms", :set, "86400000"},
      ...>   {"cleanup.policy", :delete}
      ...> ])
      :ok
  """
  @spec incremental_alter_configs(Grada.service_id(), resource, [config_op]) ::
          :ok | {:error, term}
  def incremental_alter_configs(service_id, resource, ops) do
    {type, name} = resource_key(resource)
    configs = for op <- ops, do: alter_op(op)
    req = req_incremental_alter_configs(resources: [{type, name, configs}])

    case request(service_id, resource, req) do
      {:ok, %{{^type, ^name} => :ok}} -> :ok
      {:ok, %{{^type, ^name} => {error, message}}} -> {:error, {error, message}}
      {:error, error} -> {:error, error}
    end
  end

  @doc group: "Topics and partitions"
  @doc """
  Grows a topic to `total` partitions (Java `createPartitions`), and
  refreshes the metadata. Partitions cannot be removed; records with a key
  may go to another partition after this.

  ## Examples

      iex> Grada.Admin.create_partitions(MyClient, "events", 6)
      :ok
  """
  @spec create_partitions(Grada.service_id(), Grada.topic(), pos_integer) :: :ok | {:error, term}
  def create_partitions(service_id, topic, total) do
    case request(service_id, nil, req_create_partitions(topics: [{topic, total}])) do
      {:ok, %{^topic => :ok}} ->
        Grada.update_metadata(service_id)
        :ok

      {:ok, %{^topic => {error, message}}} ->
        {:error, {error, message}}

      {:error, error} ->
        {:error, error}
    end
  end

  @doc group: "Topics and partitions"
  @doc """
  Deletes the records of each partition before its offset (`-1`: all of
  them), as Java `deleteRecords`: `{:ok, %{partition => low_watermark}}`,
  the new first offset of each.

  ## Examples

      iex> Grada.Admin.delete_records(MyClient, "events", %{0 => 100, 1 => -1})
      {:ok, %{0 => 100, 1 => 37}}
  """
  @spec delete_records(Grada.service_id(), Grada.topic(), %{Grada.partition() => integer}) ::
          {:ok, %{Grada.partition() => integer}} | {:error, term}
  def delete_records(service_id, topic, offsets) do
    with {:ok, %{partitions: partitions}} <- Grada.describe_topic(service_id, topic) do
      offsets
      |> Enum.group_by(fn {p, _} -> get_in(partitions, [p, :leader]) end)
      |> Enum.reduce_while({:ok, %{}}, fn {leader, by_leader}, {:ok, acc} ->
        req = req_delete_records(topics: [{topic, by_leader}])

        case request(service_id, {:broker, leader}, req) do
          {:ok, %{^topic => results}} ->
            case Enum.find(results, fn {_p, r} -> Map.has_key?(r, :error) end) do
              {p, %{error: error}} ->
                {:halt, {:error, {p, error}}}

              nil ->
                {:cont,
                 {:ok, Map.merge(acc, Map.new(results, fn {p, r} -> {p, r.low_watermark} end))}}
            end

          {:error, error} ->
            {:halt, {:error, error}}
        end
      end)
    end
  end

  @doc group: "Consumer groups"
  @doc """
  Deletes consumer groups without members, with their committed offsets
  (Java `deleteConsumerGroups`): `%{group => :ok | error}`, a result per
  group.

  ## Examples

      iex> Grada.Admin.delete_consumer_groups(MyClient, ["billing", "missing"])
      %{"billing" => :ok, "missing" => :group_id_not_found}
  """
  @spec delete_consumer_groups(Grada.service_id(), [Grada.group()]) ::
          %{Grada.group() => :ok | term}
  def delete_consumer_groups(service_id, groups) do
    Map.new(groups, fn group ->
      req = req_delete_groups(groups: [group])

      result =
        retry_coordinator(fn ->
          case Grada.Groups.send_to_coordinator(service_id, group, req) do
            {:ok, %{^group => :ok}} ->
              Grada.Groups.invalidate_coordinator(service_id, group)
              :ok

            {:ok, %{^group => error}} ->
              {:error, error}

            {:error, error} ->
              {:error, error}
          end
        end)

      {group, with({:error, error} <- result, do: error)}
    end)
  end

  @doc group: "Consumer groups"
  @doc """
  The committed offsets of a group, for every topic (Java
  `listConsumerGroupOffsets`): `%{{topic, partition} => offset}`. For one
  topic, `Grada.committed/4` also lists the partitions without one.

  ## Examples

      iex> Grada.Admin.list_consumer_group_offsets(MyClient, "billing")
      {:ok, %{{"events", 0} => 17, {"events", 2} => 1}}
  """
  @spec list_consumer_group_offsets(Grada.service_id(), Grada.group()) ::
          {:ok, %{topic_partition => Grada.offset()}} | {:error, term}
  def list_consumer_group_offsets(service_id, group),
    do: retry_coordinator(fn -> list_offsets(service_id, group) end)

  defp list_offsets(service_id, group) do
    req = req_offset_fetch(group: group, topics: nil)

    case Grada.Groups.send_to_coordinator(service_id, group, req) do
      {:ok, %{error: error}} ->
        {:error, error}

      {:ok, %{topics: topics}} ->
        offsets =
          for %{name: topic, partitions: partitions} <- topics,
              %{id: p, offset: offset} = part <- partitions,
              not Map.has_key?(part, :error) and offset >= 0,
              into: %{},
              do: {{topic, p}, offset}

        {:ok, offsets}

      {:error, error} ->
        {:error, error}
    end
  end

  @doc group: "Consumer groups"
  @doc """
  Sets the committed offsets of a group without active members (Java
  `alterConsumerGroupOffsets`), creating the group if it does not exist.
  Its members will start there. Stops at the first partition that fails:
  `{:error, {{topic, partition}, error}}`.

  ## Examples

  Rewinds a group to the beginning of a partition:

      iex> {:ok, %{0 => first}} = Grada.beginning_offsets(MyClient, "events")
      iex> Grada.Admin.alter_consumer_group_offsets(MyClient, "billing", %{{"events", 0} => first})
      :ok
  """
  @spec alter_consumer_group_offsets(Grada.service_id(), Grada.group(), %{
          topic_partition => Grada.offset()
        }) :: :ok | {:error, term}
  def alter_consumer_group_offsets(service_id, group, offsets) do
    Enum.reduce_while(offsets, :ok, fn {{topic, partition}, offset}, :ok ->
      commit = fn ->
        Grada.Groups.offset_commit(service_id, group, topic, partition, offset, "")
      end

      case retry_coordinator(commit) do
        :ok -> {:cont, :ok}
        {:error, error} -> {:halt, {:error, {{topic, partition}, error}}}
      end
    end)
  end

  @doc group: "Consumer groups"
  @doc """
  The consumer groups of the cluster, from every broker (Java
  `listConsumerGroups`), sorted by id: groups of the classic protocol and
  groups with only committed offsets (`protocol_type: ""`). `states:
  ["Stable", "Empty"]` lists only the groups in those states (Kafka 2.6+;
  `state` is `nil` before).

  ## Examples

      iex> Grada.Admin.list_consumer_groups(MyClient)
      {:ok,
       [
         %{group_id: "billing", protocol_type: "consumer", state: "Stable"},
         %{group_id: "reports", protocol_type: "", state: "Empty"}
       ]}

      iex> Grada.Admin.list_consumer_groups(MyClient, states: ["Empty"])
      {:ok, [%{group_id: "reports", protocol_type: "", state: "Empty"}]}
  """
  @spec list_consumer_groups(Grada.service_id(), states: [String.t()]) ::
          {:ok, [%{group_id: Grada.group(), protocol_type: String.t(), state: String.t() | nil}]}
          | {:error, term}
  def list_consumer_groups(service_id, opts \\ []) do
    req = req_list_groups(states: Keyword.get(opts, :states, []))

    with {:ok, brokers} <- Grada.describe_cluster(service_id) do
      brokers
      |> Map.keys()
      |> Task.async_stream(&request(service_id, {:broker, &1}, req), timeout: :infinity)
      |> Enum.reduce_while({:ok, %{}}, fn
        {:ok, {:ok, %{error: error}}}, _ -> {:halt, {:error, error}}
        {:ok, {:ok, %{groups: groups}}}, {:ok, acc} -> {:cont, {:ok, Map.merge(acc, groups)}}
        {:ok, {:error, error}}, _ -> {:halt, {:error, error}}
      end)
      |> case do
        {:ok, groups} ->
          listed =
            for {id, %{protocol_type: type} = group} <- Enum.sort(groups),
                type in ["consumer", ""],
                do: Map.put(group, :group_id, id)

          {:ok, listed}

        error ->
          error
      end
    end
  end

  @doc group: "Consumer groups"
  @doc """
  Describes consumer groups (Java `describeConsumerGroups`): state,
  partition assignor, coordinator and members with their assigned
  partitions. A group that does not exist is `"Dead"`, as in Java.

  ## Examples

      iex> Grada.Admin.describe_consumer_groups(MyClient, ["billing"])
      {:ok,
       %{
         "billing" => %{
           group_id: "billing",
           state: "Stable",
           protocol_type: "consumer",
           partition_assignor: "range",
           coordinator: 1,
           members: [
             %{
               member_id: "grada-5d0fc0ae-62db-4015-8136-03ca0241987e",
               group_instance_id: nil,
               client_id: "grada",
               host: "/172.18.0.1",
               assignment: [{"events", 0}, {"events", 1}]
             }
           ]
         }
       }}
  """
  @spec describe_consumer_groups(Grada.service_id(), [Grada.group()]) ::
          {:ok, %{Grada.group() => map}} | {:error, {Grada.group(), term}}
  def describe_consumer_groups(service_id, groups) do
    Enum.reduce_while(groups, {:ok, %{}}, fn group, {:ok, acc} ->
      case retry_coordinator(fn -> describe_group(service_id, group) end) do
        {:ok, description} -> {:cont, {:ok, Map.put(acc, group, description)}}
        {:error, error} -> {:halt, {:error, {group, error}}}
      end
    end)
  end

  defp describe_group(service_id, group) do
    req = req_describe_groups(groups: [group])

    with {:ok, %{^group => data}} <- Grada.Groups.send_to_coordinator(service_id, group, req),
         {:ok, %{id: coordinator}} <- Grada.Groups.get_cached_coordinator(service_id, group) do
      case data do
        # DescribeGroups v6 (Kafka 4.1) instead of a "Dead" group
        %{error: :group_id_not_found} ->
          {:ok,
           %{
             group_id: group,
             state: "Dead",
             protocol_type: "",
             partition_assignor: "",
             coordinator: coordinator,
             members: []
           }}

        %{error: error} ->
          {:error, error}

        %{} ->
          members =
            for {id, m} <- Enum.sort(data.members) do
              assignment =
                case Grada.Group.Protocol.decode_assignment(m.assignment) do
                  {:ok, %{topic_partitions: tps}} -> for {t, ps} <- tps, p <- ps, do: {t, p}
                  {:error, _} -> []
                end

              %{
                member_id: id,
                group_instance_id: m.group_instance_id,
                client_id: m.client,
                host: m.host,
                assignment: assignment
              }
            end

          {:ok,
           %{
             group_id: group,
             state: data.state,
             protocol_type: data.proto_type,
             partition_assignor: data.protocol,
             coordinator: coordinator,
             members: members
           }}
      end
    end
  end

  @doc group: "Consumer groups"
  @doc """
  How far each partition of a group is behind (not a Java Admin call, as
  `kafka-consumer-groups --describe`): `%{{topic, partition} => %{committed,
  end_offset, lag}}` for every partition the group committed. The consumers
  of this client report their own lag in `Grada.status/1`.

  ## Examples

      iex> Grada.Admin.list_consumer_group_lag(MyClient, "billing")
      {:ok, %{{"events", 2} => %{committed: 1, end_offset: 4, lag: 3}}}
  """
  @spec list_consumer_group_lag(Grada.service_id(), Grada.group()) ::
          {:ok,
           %{
             topic_partition => %{
               committed: Grada.offset(),
               end_offset: Grada.offset(),
               lag: non_neg_integer
             }
           }}
          | {:error, term}
  def list_consumer_group_lag(service_id, group) do
    with {:ok, offsets} <- list_consumer_group_offsets(service_id, group) do
      offsets
      |> Enum.group_by(fn {{topic, _}, _} -> topic end)
      |> Enum.reduce_while({:ok, %{}}, fn {topic, committed}, {:ok, acc} ->
        case Grada.end_offsets(service_id, topic) do
          {:ok, ends} ->
            lags =
              for {{^topic, p} = tp, offset} <- committed, into: acc do
                end_offset = Map.get(ends, p, offset)

                {tp,
                 %{committed: offset, end_offset: end_offset, lag: max(end_offset - offset, 0)}}
              end

            {:cont, {:ok, lags}}

          {:error, :topic_not_found} ->
            {:cont, {:ok, acc}}

          {:error, error} ->
            {:halt, {:error, {topic, error}}}
        end
      end)
    end
  end

  @doc group: "Consumer groups"
  @doc """
  Deletes the committed offsets of some partitions of a group (Java
  `deleteConsumerGroupOffsets`); the group must not be subscribed to their
  topics. Its members will start there as `auto_offset_reset` says.

  ## Examples

      iex> Grada.Admin.delete_consumer_group_offsets(MyClient, "billing", [{"events", 0}])
      :ok
  """
  @spec delete_consumer_group_offsets(Grada.service_id(), Grada.group(), [topic_partition]) ::
          :ok | {:error, term}
  def delete_consumer_group_offsets(service_id, group, partitions) do
    topics = for {t, tps} <- Enum.group_by(partitions, &elem(&1, 0), &elem(&1, 1)), do: {t, tps}
    req = req_offset_delete(group: group, topics: topics)

    retry_coordinator(fn ->
      case Grada.Groups.send_to_coordinator(service_id, group, req) do
        {:ok, %{error: error}} ->
          {:error, error}

        {:ok, %{partitions: results}} ->
          case Enum.find(Enum.sort(results), fn {_, r} -> r != :ok end) do
            nil -> :ok
            {tp, error} -> {:error, {tp, error}}
          end

        {:error, error} ->
          {:error, error}
      end
    end)
  end

  @doc group: "Consumer groups"
  @doc """
  Removes members from a group (Java `removeMembersFromConsumerGroup`):
  static members by their `group_instance_id`, or `:all` the members. The
  group rebalances; a removed member that is still running joins again.

  ## Examples

      iex> Grada.Admin.remove_members_from_consumer_group(MyClient, "billing", ["billing-1"])
      :ok
  """
  @spec remove_members_from_consumer_group(Grada.service_id(), Grada.group(), [String.t()] | :all) ::
          :ok | {:error, term}
  def remove_members_from_consumer_group(service_id, group, :all) do
    with {:ok, %{^group => %{members: members}}} <-
           describe_consumer_groups(service_id, [group]) do
      remove_members(service_id, group, for(m <- members, do: {m.member_id, m.group_instance_id}))
    end
  end

  def remove_members_from_consumer_group(service_id, group, instance_ids),
    do: remove_members(service_id, group, for(id <- instance_ids, do: {"", id}))

  defp remove_members(_service_id, _group, []), do: :ok

  defp remove_members(service_id, group, members) do
    req = req_leave_group(group: group, members: members, reason: "removed by admin")

    retry_coordinator(fn ->
      case Grada.Groups.send_to_coordinator(service_id, group, req) do
        {:ok, %{error: error}} -> {:error, error}
        {:ok, %{}} -> :ok
        {:error, error} -> {:error, error}
      end
    end)
  end

  @doc group: "Brokers and replicas"
  @doc """
  The log directories of brokers (Java `describeLogDirs`): `%{broker_id =>
  %{dir => %{total_bytes, usable_bytes, replicas: %{{topic, partition} =>
  %{size, offset_lag, future}}}}}`. Volume sizes need Kafka 3.3+ (else -1).

  ## Examples

      iex> Grada.Admin.describe_log_dirs(MyClient, [1])
      {:ok,
       %{
         1 => %{
           "/var/lib/kafka/data" => %{
             total_bytes: 84331524096,
             usable_bytes: 55388409856,
             replicas: %{{"events", 0} => %{size: 89, offset_lag: 0, future: false}}
           }
         }
       }}
  """
  @spec describe_log_dirs(Grada.service_id(), [Grada.broker_id()]) ::
          {:ok, %{Grada.broker_id() => map}} | {:error, term}
  def describe_log_dirs(service_id, broker_ids) do
    broker_ids
    |> Task.async_stream(&{&1, request(service_id, {:broker, &1}, req_describe_log_dirs())},
      timeout: :infinity
    )
    |> Enum.reduce_while({:ok, %{}}, fn
      {:ok, {id, {:ok, %{error: error}}}}, _ -> {:halt, {:error, {id, error}}}
      {:ok, {id, {:ok, %{dirs: dirs}}}}, {:ok, acc} -> {:cont, {:ok, Map.put(acc, id, dirs)}}
      {:ok, {id, {:error, error}}}, _ -> {:halt, {:error, {id, error}}}
    end)
  end

  @doc group: "Brokers and replicas"
  @doc """
  Elects partition leaders (Java `electLeaders`): `:preferred` (the first
  replica) or `:unclean` (any live replica, if none is in sync), for
  `[{topic, partition}]` or `nil` (every partition). `:election_not_needed`
  is when the leader is already the preferred one.

  ## Examples

      iex> Grada.Admin.elect_leaders(MyClient, :preferred, [{"events", 0}])
      {:ok,
       %{{"events", 0} => {:election_not_needed, "Leader election not needed for topic partition."}}}
  """
  @spec elect_leaders(
          Grada.service_id(),
          :preferred | :unclean,
          [
            {Grada.topic(), Grada.partition()}
          ]
          | nil
        ) ::
          {:ok, %{{Grada.topic(), Grada.partition()} => :ok | {atom, String.t()}}}
          | {:error, term}
  def elect_leaders(service_id, election_type \\ :preferred, partitions \\ nil) do
    type =
      case election_type do
        :preferred -> 0
        :unclean -> 1
        other -> raise ArgumentError, "invalid election_type: #{inspect(other)}"
      end

    req = req_elect_leaders(election_type: type, topics: by_topic(partitions))

    case request(service_id, nil, req) do
      {:ok, %{error: error}} -> {:error, error}
      {:ok, %{partitions: results}} -> {:ok, results}
      {:error, error} -> {:error, error}
    end
  end

  @doc group: "Brokers and replicas"
  @doc """
  Moves partitions to other replicas (Java `alterPartitionReassignments`):
  `%{{topic, partition} => [broker_id] | nil}`, `nil` cancelling a
  reassignment in progress. It returns once the controller accepts it; the
  replicas copy the data afterwards (`list_partition_reassignments/2`).

  ## Examples

      iex> Grada.Admin.alter_partition_reassignments(MyClient, %{{"events", 0} => [2, 3, 1]})
      :ok
  """
  @spec alter_partition_reassignments(Grada.service_id(), %{
          topic_partition => [Grada.broker_id()] | nil
        }) :: :ok | {:error, term}
  def alter_partition_reassignments(service_id, reassignments) do
    topics =
      for {t, tps} <- Enum.group_by(reassignments, fn {{t, _}, _} -> t end),
          do: {t, for({{_, p}, replicas} <- tps, do: {p, replicas})}

    case request(service_id, nil, req_alter_partition_reassignments(topics: topics)) do
      {:ok, %{error: error, error_message: message}} ->
        {:error, {error, message}}

      {:ok, %{partitions: results}} ->
        case Enum.find(Enum.sort(results), fn {_, r} -> r != :ok end) do
          nil -> :ok
          {tp, error} -> {:error, {tp, error}}
        end

      {:error, error} ->
        {:error, error}
    end
  end

  @doc group: "Brokers and replicas"
  @doc """
  The reassignments in progress (Java `listPartitionReassignments`), of
  `[{topic, partition}]` or `nil` (all): `%{{topic, partition} =>
  %{replicas, adding_replicas, removing_replicas}}`.

  ## Examples

      iex> Grada.Admin.list_partition_reassignments(MyClient)
      {:ok, %{{"events", 0} => %{replicas: [2, 3, 1], adding_replicas: [3], removing_replicas: []}}}
  """
  @spec list_partition_reassignments(Grada.service_id(), [topic_partition] | nil) ::
          {:ok, %{topic_partition => map}} | {:error, term}
  def list_partition_reassignments(service_id, partitions \\ nil) do
    req = req_list_partition_reassignments(topics: by_topic(partitions))

    case request(service_id, nil, req) do
      {:ok, %{error: error, error_message: message}} -> {:error, {error, message}}
      {:ok, %{partitions: partitions}} -> {:ok, partitions}
      {:error, error} -> {:error, error}
    end
  end

  @doc group: "ACLs"
  @doc """
  The ACLs matching a filter (Java `describeAcls`), every ACL by default.
  Brokers without an authorizer answer `{:error, {:security_disabled,
  message}}`.

  ## Examples

      iex> Grada.Admin.describe_acls(MyClient, %{resource_type: :topic, principal: "User:alice"})
      {:ok,
       [
         %{resource_type: :topic, name: "events", pattern_type: :literal, principal: "User:alice",
           host: "*", operation: :read, permission_type: :allow}
       ]}
  """
  @spec describe_acls(Grada.service_id(), acl_binding) :: {:ok, [acl_binding]} | {:error, term}
  def describe_acls(service_id, filter \\ %{}) do
    case request(service_id, nil, req_describe_acls(filter: acl_filter(filter))) do
      {:ok, %{error: error, error_message: message}} -> {:error, {error, message}}
      {:ok, %{resources: bindings}} -> {:ok, Enum.map(bindings, &acl_binding/1)}
      {:error, error} -> {:error, error}
    end
  end

  @doc group: "ACLs"
  @doc """
  Creates ACLs (Java `createAcls`). On an error, `{:error, {binding,
  error}}` names the first binding that failed.

  ## Examples

      iex> Grada.Admin.create_acls(MyClient, [
      ...>   %{resource_type: :topic, name: "events", principal: "User:alice",
      ...>     operation: :read, permission_type: :allow},
      ...>   %{resource_type: :group, name: "billing-", pattern_type: :prefixed,
      ...>     principal: "User:alice", operation: :read, permission_type: :allow}
      ...> ])
      :ok
  """
  @spec create_acls(Grada.service_id(), [acl_binding]) :: :ok | {:error, term}
  def create_acls(service_id, bindings) do
    req = req_create_acls(creations: Enum.map(bindings, &acl_tuple/1))

    case request(service_id, nil, req) do
      {:ok, results} ->
        case Enum.find(Enum.zip(bindings, results), fn {_, r} -> r != :ok end) do
          nil -> :ok
          {binding, error} -> {:error, {binding, error}}
        end

      {:error, error} ->
        {:error, error}
    end
  end

  @doc group: "ACLs"
  @doc """
  Deletes the ACLs matching each filter (Java `deleteAcls`), returning them.

  ## Examples

      iex> Grada.Admin.delete_acls(MyClient, [%{principal: "User:alice"}])
      {:ok,
       [
         %{resource_type: :topic, name: "events", pattern_type: :literal, principal: "User:alice",
           host: "*", operation: :read, permission_type: :allow}
       ]}
  """
  @spec delete_acls(Grada.service_id(), [acl_binding]) :: {:ok, [acl_binding]} | {:error, term}
  def delete_acls(service_id, filters) do
    req = req_delete_acls(filters: Enum.map(filters, &acl_filter/1))

    case request(service_id, nil, req) do
      {:ok, results} ->
        Enum.reduce_while(results, {:ok, []}, fn
          %{error: error, error_message: message}, _ ->
            {:halt, {:error, {error, message}}}

          %{matching: matching}, {:ok, acc} ->
            case Enum.find(matching, fn {_, r} -> r != :ok end) do
              nil -> {:cont, {:ok, acc ++ for({b, :ok} <- matching, do: acl_binding(b))}}
              {binding, error} -> {:halt, {:error, {acl_binding(binding), error}}}
            end
        end)

      {:error, error} ->
        {:error, error}
    end
  end

  @doc group: "Quotas"
  @doc """
  Client quotas (Java `describeClientQuotas`): `%{entity => %{key =>
  value}}`, an entity being `%{"user" => name, "client-id" => name}` (`nil`
  is the default entity). `components` filter them: `{entity_type, name}`,
  `{entity_type, :default}` or `{entity_type, :any}`; `strict: true` leaves
  out entities with other types.

  ## Examples

      iex> Grada.Admin.describe_client_quotas(MyClient, [{"client-id", "reports"}])
      {:ok, %{%{"client-id" => "reports"} => %{"producer_byte_rate" => 1048576.0}}}
  """
  @spec describe_client_quotas(
          Grada.service_id(),
          [{String.t(), String.t() | :default | :any}],
          strict: boolean
        ) ::
          {:ok, %{quota_entity => %{String.t() => float}}} | {:error, term}
  def describe_client_quotas(service_id, components \\ [], opts \\ []) do
    components =
      for {type, match} <- components do
        case match do
          :default -> {type, 1, nil}
          :any -> {type, 2, nil}
          name -> {type, 0, name}
        end
      end

    req =
      req_describe_client_quotas(
        components: components,
        strict: Keyword.get(opts, :strict, false)
      )

    case request(service_id, nil, req) do
      {:ok, %{error: error, error_message: message}} ->
        {:error, {error, message}}

      {:ok, %{entries: entries}} ->
        {:ok, Map.new(entries, fn {e, values} -> {Map.new(e), values} end)}

      {:error, error} ->
        {:error, error}
    end
  end

  @doc group: "Quotas"
  @doc """
  Sets or removes client quotas (Java `alterClientQuotas`): `%{entity =>
  %{key => value | nil}}`, `nil` removing that quota. Keys are the broker's
  quota names: `"producer_byte_rate"`, `"consumer_byte_rate"`,
  `"request_percentage"`...

  ## Examples

      iex> Grada.Admin.alter_client_quotas(MyClient, %{
      ...>   %{"client-id" => "reports"} => %{"producer_byte_rate" => 1_048_576},
      ...>   %{"user" => nil} => %{"consumer_byte_rate" => nil}
      ...> })
      :ok
  """
  @spec alter_client_quotas(Grada.service_id(), %{quota_entity => %{String.t() => number | nil}}) ::
          :ok | {:error, term}
  def alter_client_quotas(service_id, quotas) do
    entries =
      for {entity, ops} <- quotas do
        {Enum.to_list(entity),
         for({key, value} <- ops, do: {key, (value || 0) * 1.0, value == nil})}
      end

    case request(service_id, nil, req_alter_client_quotas(entries: entries)) do
      {:ok, results} ->
        case Enum.find(results, fn {_, r} -> r != :ok end) do
          nil -> :ok
          {entity, error} -> {:error, {Map.new(entity), error}}
        end

      {:error, error} ->
        {:error, error}
    end
  end

  defp by_topic(nil), do: nil

  defp by_topic(partitions),
    do: for({t, tps} <- Enum.group_by(partitions, &elem(&1, 0), &elem(&1, 1)), do: {t, tps})

  # ResourceType, PatternType, AclOperation and AclPermissionType
  @resource_types [
    any: 1,
    topic: 2,
    group: 3,
    cluster: 4,
    transactional_id: 5,
    delegation_token: 6,
    user: 7
  ]
  @pattern_types [any: 1, match: 2, literal: 3, prefixed: 4]
  @operations [
    any: 1,
    all: 2,
    read: 3,
    write: 4,
    create: 5,
    delete: 6,
    alter: 7,
    describe: 8,
    cluster_action: 9,
    describe_configs: 10,
    alter_configs: 11,
    idempotent_write: 12,
    create_tokens: 13,
    describe_tokens: 14
  ]
  @permission_types [any: 1, deny: 2, allow: 3]

  defp acl_tuple(binding) do
    {Keyword.fetch!(@resource_types, binding.resource_type), binding.name,
     Keyword.fetch!(@pattern_types, Map.get(binding, :pattern_type, :literal)), binding.principal,
     Map.get(binding, :host, "*"), Keyword.fetch!(@operations, binding.operation),
     Keyword.fetch!(@permission_types, binding.permission_type)}
  end

  defp acl_filter(filter) do
    any = fn key, codes -> Keyword.fetch!(codes, Map.get(filter, key, :any)) end
    name = fn key -> with(:any <- Map.get(filter, key), do: nil) end

    {any.(:resource_type, @resource_types), name.(:name), any.(:pattern_type, @pattern_types),
     name.(:principal), name.(:host), any.(:operation, @operations),
     any.(:permission_type, @permission_types)}
  end

  defp acl_binding({type, name, pattern, principal, host, operation, permission}) do
    %{
      resource_type: code_name(@resource_types, type),
      name: name,
      pattern_type: code_name(@pattern_types, pattern),
      principal: principal,
      host: host,
      operation: code_name(@operations, operation),
      permission_type: code_name(@permission_types, permission)
    }
  end

  defp code_name(codes, code) do
    case List.keyfind(codes, code, 1) do
      {name, ^code} -> name
      nil -> :unknown
    end
  end

  # ConfigResource.Type
  defp resource_key({:topic, name}), do: {2, name}
  defp resource_key({:broker, id}), do: {4, to_string(id)}

  # AlterConfigOp.OpType
  defp alter_op({name, :set, value}), do: {name, 0, value}
  defp alter_op({name, :delete}), do: {name, 1, nil}
  defp alter_op({name, :append, value}), do: {name, 2, value}
  defp alter_op({name, :subtract, value}), do: {name, 3, value}

  defp request(service_id, {:broker, id}, req),
    do:
      Grada.Connection.send_request(%{service_id: service_id, group: :shared, broker_id: id}, req)

  defp request(service_id, _resource, req),
    do: Grada.Connection.send_request(%{service_id: service_id, group: :shared}, req)
end

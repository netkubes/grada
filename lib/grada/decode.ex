# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Decode do
  @moduledoc """
  Parses Kafka responses and maps numeric error codes to atoms.

  Entry point: `response/3` (also as `decode/3`). Handles Produce, Fetch
  (legacy message sets and v2 batches), Metadata, group APIs, offsets, and
  topic admin responses implemented by Grada.

  CRC mismatches on decoded batches raise — the fetch fails rather than
  returning corrupt data.

  See [Kafka Protocol](protocol.html).
  """
  import Bitwise
  require Logger

  import Grada.Requests

  @produce api_key(:PRODUCE)
  @fetch api_key(:FETCH)
  @list_offsets api_key(:LIST_OFFSETS)
  @metadata api_key(:METADATA)
  @offset_commit api_key(:OFFSET_COMMIT)
  @offset_fetch api_key(:OFFSET_FETCH)
  @find_coordinator api_key(:FIND_COORDINATOR)
  @join_group api_key(:JOIN_GROUP)
  @heartbeat api_key(:HEARTBEAT)
  @leave_group api_key(:LEAVE_GROUP)
  @sync_group api_key(:SYNC_GROUP)
  @describe_groups api_key(:DESCRIBE_GROUPS)
  @list_groups api_key(:LIST_GROUPS)
  @api_versions api_key(:API_VERSIONS)
  @create_topics api_key(:CREATE_TOPICS)
  @delete_topics api_key(:DELETE_TOPICS)
  @init_producer_id api_key(:INIT_PRODUCER_ID)
  @sasl_handshake api_key(:SASL_HANDSHAKE)
  @describe_configs api_key(:DESCRIBE_CONFIGS)
  @incremental_alter_configs api_key(:INCREMENTAL_ALTER_CONFIGS)
  @create_partitions api_key(:CREATE_PARTITIONS)
  @delete_records api_key(:DELETE_RECORDS)
  @delete_groups api_key(:DELETE_GROUPS)
  @sasl_authenticate api_key(:SASL_AUTHENTICATE)
  @offset_delete api_key(:OFFSET_DELETE)
  @describe_acls api_key(:DESCRIBE_ACLS)
  @create_acls api_key(:CREATE_ACLS)
  @delete_acls api_key(:DELETE_ACLS)
  @describe_log_dirs api_key(:DESCRIBE_LOG_DIRS)
  @elect_leaders api_key(:ELECT_LEADERS)
  @alter_partition_reassignments api_key(:ALTER_PARTITION_REASSIGNMENTS)
  @list_partition_reassignments api_key(:LIST_PARTITION_REASSIGNMENTS)
  @describe_client_quotas api_key(:DESCRIBE_CLIENT_QUOTAS)
  @alter_client_quotas api_key(:ALTER_CLIENT_QUOTAS)

  @doc false
  def response(api_key, api_vsn, data), do: decode(api_key, api_vsn, data)

  # Each response follows the schema of its API (clients/src/main/resources/
  # common/message in Kafka): `f` is true for flexible versions, and fields
  # added in later versions are guarded by `vsn`. Trailing fields nobody
  # reads (throttle time, tagged fields) are left undecoded.

  defp decode(@produce, vsn, data), do: elem(produce_response(vsn, data), 0)

  defp decode(@fetch, vsn, data) do
    {topics, _rest} = fetch_topics(vsn, data, &fetch_partition_value/4)
    topics
  end

  defp decode(@init_producer_id, _vsn, data) do
    <<
      _throttle_time::signed-integer-32,
      error::signed-integer-16,
      producer_id::signed-integer-64,
      producer_epoch::signed-integer-16,
      _::binary
    >> = data

    add_error(error, %{producer_id: producer_id, producer_epoch: producer_epoch})
  end

  # One offset and its timestamp per partition (offsets kept as a list as in v0)
  defp decode(@list_offsets, vsn, data) do
    f = vsn >= 6
    {num_topics, r} = data |> skip(vsn >= 2, 4) |> array(f)

    {topics, _} =
      each(num_topics, r, %{}, fn bin, acc ->
        {name, r} = str(bin, f)
        {num_partitions, r} = array(r, f)

        {partitions, r} =
          each(num_partitions, r, %{}, fn bin, acc ->
            <<id::signed-integer-32, error::signed-integer-16, ts::signed-integer-64,
              offset::signed-integer-64, r::binary>> = bin

            {epoch, r} = int32(r, vsn >= 4)
            rec = %{offsets: [offset], timestamp: ts, leader_epoch: epoch}
            {Map.put(acc, id, add_error(error, rec)), tags(r, f)}
          end)

        {Map.put(acc, name, partitions), tags(r, f)}
      end)

    topics
  end

  # {%{broker_id => %{host, port}}, %{topic => %{partitions: %{id => ...}}}}
  defp decode(@metadata, vsn, data) do
    f = vsn >= 9
    {num_brokers, r} = data |> skip(vsn >= 3, 4) |> array(f)

    {brokers, r} =
      each(num_brokers, r, %{}, fn <<id::signed-integer-32, r::binary>>, acc ->
        {host, <<port::signed-integer-32, r::binary>>} = str(r, f)
        # rack
        {_, r} = if vsn >= 1, do: str(r, f), else: {nil, r}
        {Map.put(acc, id, %{host: host, port: port}), tags(r, f)}
      end)

    # cluster_id, controller_id
    {_, r} = if vsn >= 2, do: str(r, f), else: {nil, r}
    {num_topics, r} = r |> skip(vsn >= 1, 4) |> array(f)
    {topics, _} = each(num_topics, r, %{}, &metadata_topic(&1, &2, vsn, f))
    {brokers, topics}
  end

  defp decode(@offset_commit, vsn, data) do
    f = vsn >= 8
    {num_topics, r} = data |> skip(vsn >= 3, 4) |> array(f)

    {topics, _} =
      each(num_topics, r, [], fn bin, acc ->
        {name, r} = str(bin, f)
        {num_partitions, r} = array(r, f)

        {partitions, r} =
          each(num_partitions, r, [], fn <<id::signed-integer-32, error::signed-integer-16,
                                           r::binary>>,
                                         acc ->
            {[add_error(error, %{id: id}) | acc], tags(r, f)}
          end)

        {[%{name: name, partitions: partitions} | acc], tags(r, f)}
      end)

    topics
  end

  defp decode(@offset_fetch, vsn, data) do
    f = vsn >= 6
    {num_topics, r} = data |> skip(vsn >= 3, 4) |> array(f)

    {topics, r} =
      each(num_topics, r, [], fn bin, acc ->
        {name, r} = str(bin, f)
        {num_partitions, r} = array(r, f)

        {partitions, r} =
          each(num_partitions, r, [], fn <<id::signed-integer-32, offset::signed-integer-64,
                                           r::binary>>,
                                         acc ->
            # committed_leader_epoch
            {meta, <<error::signed-integer-16, r::binary>>} = r |> skip(vsn >= 5, 4) |> str(f)
            rec = add_error(error, %{id: id, offset: offset, metadata: meta})
            {[rec | acc], tags(r, f)}
          end)

        {[%{name: name, partitions: partitions} | acc], tags(r, f)}
      end)

    case {vsn >= 2, r} do
      {true, <<error::signed-integer-16, _::binary>>} -> add_error(error, %{topics: topics})
      _ -> %{topics: topics}
    end
  end

  defp decode(@find_coordinator, 0, data) do
    <<error::signed-integer-16, id::signed-integer-32, tail::binary>> = data
    {host, <<port::signed-integer-32>>} = string(tail)
    add_error(error, %{id: id, host: host, port: port})
  end

  defp decode(@find_coordinator, vsn, data) when vsn in 1..3 do
    f = vsn >= 3
    <<_throttle::signed-integer-32, error::signed-integer-16, r::binary>> = data
    {_message, <<id::signed-integer-32, r::binary>>} = str(r, f)
    {host, <<port::signed-integer-32, _::binary>>} = str(r, f)
    add_error(error, %{id: id, host: host, port: port})
  end

  # v4+: one coordinator per key (one key here)
  defp decode(@find_coordinator, _vsn, data) do
    <<_throttle::signed-integer-32, r::binary>> = data
    {1, r} = array(r, true)
    {_key, <<id::signed-integer-32, r::binary>>} = cstring(r)
    {host, <<port::signed-integer-32, error::signed-integer-16, _::binary>>} = cstring(r)
    add_error(error, %{id: id, host: host, port: port})
  end

  # MEMBER_ID_REQUIRED (v4+) comes with the member id to join with
  defp decode(@join_group, vsn, data) do
    f = vsn >= 6
    <<error::signed-integer-16, gen::signed-integer-32, r::binary>> = skip(data, vsn >= 2, 4)
    {_protocol_type, r} = if vsn >= 7, do: str(r, f), else: {nil, r}
    {protocol, r} = str(r, f)
    {leader, r} = str(r, f)
    # v9+: a static leader that rejoined keeps the current assignment (KIP-814)
    {skip_assignment, r} =
      case {vsn >= 9, r} do
        {true, <<skip, r::binary>>} -> {skip == 1, r}
        _ -> {false, r}
      end

    {member_id, r} = str(r, f)
    {num_members, r} = array(r, f)

    {members, _} =
      each(num_members, r, %{}, fn bin, acc ->
        {member, r} = str(bin, f)
        # group_instance_id
        {_, r} = if vsn >= 5, do: str(r, f), else: {nil, r}
        {meta, r} = bytes(r, f)
        {Map.put(acc, member, meta), tags(r, f)}
      end)

    rec = %{
      generation: gen,
      protocol: protocol,
      leader: leader,
      id: member_id,
      members_metadata: members,
      skip_assignment: skip_assignment
    }

    add_error(error, rec)
  end

  defp decode(@heartbeat, vsn, data) do
    <<error::signed-integer-16, _::binary>> = skip(data, vsn >= 1, 4)
    add_error(error, %{})
  end

  # v3+ also has an error per leaving member
  defp decode(@leave_group, vsn, data) do
    f = vsn >= 4
    <<error::signed-integer-16, r::binary>> = skip(data, vsn >= 1, 4)

    member_error =
      case vsn >= 3 and error == 0 do
        true ->
          {num_members, r} = array(r, f)

          {errors, _} =
            each(num_members, r, [], fn bin, acc ->
              {_member, r} = str(bin, f)
              {_instance_id, <<error::signed-integer-16, r::binary>>} = str(r, f)
              {[error | acc], tags(r, f)}
            end)

          Enum.find(errors, 0, &(&1 != 0))

        false ->
          error
      end

    add_error(member_error, %{})
  end

  defp decode(@sync_group, vsn, data) do
    f = vsn >= 4
    <<error::signed-integer-16, r::binary>> = skip(data, vsn >= 1, 4)

    # protocol_type, protocol_name
    r =
      if vsn >= 5 do
        {_, r} = str(r, f)
        {_, r} = str(r, f)
        r
      else
        r
      end

    # MemberAssignment is a length-prefixed bytes field containing
    # ConsumerProtocolAssignment (or empty / null).
    {assignment_bin, _} = bytes(r, f)

    assignment =
      case assignment_bin do
        bin when is_binary(bin) and byte_size(bin) > 0 ->
          case Grada.Group.Protocol.decode_assignment(bin) do
            {:ok, decoded} -> decoded
            _ -> %{version: 0, topic_partitions: [], user_data: <<>>}
          end

        _ ->
          %{version: 0, topic_partitions: [], user_data: <<>>}
      end

    add_error(error, %{assignment: assignment})
  end

  defp decode(@describe_groups, vsn, data) do
    f = vsn >= 5
    {num_groups, r} = data |> skip(vsn >= 1, 4) |> array(f)
    {groups, _} = each(num_groups, r, %{}, &describe_groups_group(&1, &2, vsn, f))
    groups
  end

  defp decode(@list_groups, vsn, data) do
    f = vsn >= 3
    <<error::signed-integer-16, r::binary>> = skip(data, vsn >= 1, 4)
    {num_groups, r} = array(r, f)

    {groups, _} =
      each(num_groups, r, %{}, fn bin, acc ->
        {id, r} = str(bin, f)
        {proto_type, r} = str(r, f)
        {state, r} = if vsn >= 4, do: str(r, f), else: {nil, r}
        {Map.put(acc, id, %{protocol_type: proto_type, state: state}), tags(r, f)}
      end)

    add_error(error, %{groups: groups})
  end

  defp decode(@api_versions, 0, data) do
    <<error::signed-integer-16, r1::binary>> = data

    case error do
      0 ->
        {num_apis, apis} = array(r1)
        list_apis(num_apis, apis, [])

      _ ->
        {:error, kafka_error(error)}
    end
  end

  # %{{resource_type, name} => %{configs: %{name => %{value, source,
  # read_only, sensitive}}} | %{error, error_message}}
  defp decode(@describe_configs, vsn, data) do
    f = vsn >= 4
    {num, r} = data |> skip(true, 4) |> array(f)

    {results, _} =
      each(num, r, %{}, fn <<error::signed-integer-16, r::binary>>, acc ->
        {message, <<type::signed-integer-8, r::binary>>} = str(r, f)
        {name, r} = str(r, f)
        {num_configs, r} = array(r, f)
        {configs, r} = each(num_configs, r, %{}, &describe_config(&1, &2, vsn, f))

        rec =
          if error == 0,
            do: %{configs: configs},
            else: %{error: kafka_error(error), error_message: message}

        {Map.put(acc, {type, name}, rec), tags(r, f)}
      end)

    results
  end

  # %{{resource_type, name} => :ok | {error, message}}
  defp decode(@incremental_alter_configs, vsn, data) do
    f = vsn >= 1
    {num, r} = data |> skip(true, 4) |> array(f)

    {results, _} =
      each(num, r, %{}, fn <<error::signed-integer-16, r::binary>>, acc ->
        {message, <<type::signed-integer-8, r::binary>>} = str(r, f)
        {name, r} = str(r, f)
        result = if error == 0, do: :ok, else: {kafka_error(error), message}
        {Map.put(acc, {type, name}, result), tags(r, f)}
      end)

    results
  end

  # %{topic => :ok | {error, message}}
  defp decode(@create_partitions, vsn, data) do
    f = vsn >= 2
    {num, r} = data |> skip(true, 4) |> array(f)

    {results, _} =
      each(num, r, %{}, fn bin, acc ->
        {name, <<error::signed-integer-16, r::binary>>} = str(bin, f)
        {message, r} = str(r, f)
        result = if error == 0, do: :ok, else: {kafka_error(error), message}
        {Map.put(acc, name, result), tags(r, f)}
      end)

    results
  end

  # %{topic => %{partition => %{low_watermark} | %{error}}}
  defp decode(@delete_records, vsn, data) do
    f = vsn >= 2
    {num, r} = data |> skip(true, 4) |> array(f)

    {results, _} =
      each(num, r, %{}, fn bin, acc ->
        {name, r} = str(bin, f)
        {num_partitions, r} = array(r, f)

        {partitions, r} =
          each(num_partitions, r, %{}, fn <<p::signed-integer-32, low::signed-integer-64,
                                            error::signed-integer-16, r::binary>>,
                                          acc ->
            {Map.put(acc, p, add_error(error, %{low_watermark: low})), tags(r, f)}
          end)

        {Map.put(acc, name, partitions), tags(r, f)}
      end)

    results
  end

  # %{group => :ok | error}
  defp decode(@delete_groups, vsn, data) do
    f = vsn >= 2
    {num, r} = data |> skip(true, 4) |> array(f)

    {results, _} =
      each(num, r, %{}, fn bin, acc ->
        {group, <<error::signed-integer-16, r::binary>>} = str(bin, f)
        {Map.put(acc, group, topic_result(error)), tags(r, f)}
      end)

    results
  end

  # %{partitions: %{{topic, partition} => :ok | error}}
  defp decode(@offset_delete, 0, <<error::signed-integer-16, _throttle::32, r::binary>>) do
    {num, r} = array(r)

    {partitions, _} =
      each(num, r, %{}, fn bin, acc ->
        {name, r} = string(bin)
        {num, r} = array(r)

        each(num, r, acc, fn <<p::signed-integer-32, error::signed-integer-16, r::binary>>, acc ->
          {Map.put(acc, {name, p}, topic_result(error)), r}
        end)
      end)

    add_error(error, %{partitions: partitions})
  end

  # %{resources: [binding]}, each binding as Grada.Requests.req_create_acls/1
  defp decode(@describe_acls, vsn, data) do
    f = vsn >= 2
    <<error::signed-integer-16, r::binary>> = skip(data, true, 4)
    {message, r} = str(r, f)
    {num, r} = array(r, f)

    {resources, _} =
      each(num, r, [], fn <<type::signed-integer-8, r::binary>>, acc ->
        {name, <<pattern::signed-integer-8, r::binary>>} = str(r, f)
        {num, r} = array(r, f)

        {acc, r} =
          each(num, r, acc, fn bin, acc ->
            {principal, r} = str(bin, f)
            {host, <<op::signed-integer-8, perm::signed-integer-8, r::binary>>} = str(r, f)
            {[{type, name, pattern, principal, host, op, perm} | acc], tags(r, f)}
          end)

        {acc, tags(r, f)}
      end)

    error_message(error, message, %{resources: Enum.reverse(resources)})
  end

  # [:ok | {error, message}], one per creation
  defp decode(@create_acls, vsn, data) do
    f = vsn >= 2
    {num, r} = data |> skip(true, 4) |> array(f)

    {results, _} =
      each(num, r, [], fn <<error::signed-integer-16, r::binary>>, acc ->
        {message, r} = str(r, f)
        {[result(error, message) | acc], tags(r, f)}
      end)

    Enum.reverse(results)
  end

  # [%{matching: [{binding, :ok | {error, message}}]}], one per filter
  defp decode(@delete_acls, vsn, data) do
    f = vsn >= 2
    {num, r} = data |> skip(true, 4) |> array(f)

    {results, _} =
      each(num, r, [], fn <<error::signed-integer-16, r::binary>>, acc ->
        {message, r} = str(r, f)
        {num, r} = array(r, f)

        {matching, r} =
          each(num, r, [], fn <<error::signed-integer-16, r::binary>>, acc ->
            {message, <<type::signed-integer-8, r::binary>>} = str(r, f)
            {name, <<pattern::signed-integer-8, r::binary>>} = str(r, f)
            {principal, r} = str(r, f)
            {host, <<op::signed-integer-8, perm::signed-integer-8, r::binary>>} = str(r, f)
            binding = {type, name, pattern, principal, host, op, perm}
            {[{binding, result(error, message)} | acc], tags(r, f)}
          end)

        rec = error_message(error, message, %{matching: Enum.reverse(matching)})
        {[rec | acc], tags(r, f)}
      end)

    Enum.reverse(results)
  end

  # %{dirs: %{dir => %{total_bytes, usable_bytes, replicas: %{{topic,
  # partition} => %{size, offset_lag, future}}}}}
  defp decode(@describe_log_dirs, vsn, data) do
    f = vsn >= 2
    r = skip(data, true, 4)
    {error, r} = if vsn >= 3, do: int16(r), else: {0, r}
    {num, r} = array(r, f)

    {dirs, _} =
      each(num, r, %{}, fn <<error::signed-integer-16, r::binary>>, acc ->
        {dir, r} = str(r, f)
        {num, r} = array(r, f)

        {replicas, r} =
          each(num, r, %{}, fn bin, acc ->
            {name, r} = str(bin, f)
            {num, r} = array(r, f)

            {acc, r} =
              each(num, r, acc, fn <<p::signed-integer-32, size::signed-integer-64,
                                     lag::signed-integer-64, future, r::binary>>,
                                   acc ->
                rec = %{size: size, offset_lag: lag, future: future == 1}
                {Map.put(acc, {name, p}, rec), tags(r, f)}
              end)

            {acc, tags(r, f)}
          end)

        {total, usable, r} =
          case {vsn >= 4, r} do
            {true, <<total::signed-integer-64, usable::signed-integer-64, r::binary>>} ->
              {total, usable, r}

            {false, r} ->
              {-1, -1, r}
          end

        rec = %{total_bytes: total, usable_bytes: usable, replicas: replicas}
        {Map.put(acc, dir, add_error(error, rec)), tags(r, f)}
      end)

    add_error(error, %{dirs: dirs})
  end

  # %{partitions: %{{topic, partition} => :ok | {error, message}}}
  defp decode(@elect_leaders, vsn, data) do
    f = vsn >= 2
    <<error::signed-integer-16, r::binary>> = skip(data, true, 4)
    {num, r} = array(r, f)

    {partitions, _} =
      each(num, r, %{}, fn bin, acc ->
        {name, r} = str(bin, f)
        {num, r} = array(r, f)

        {acc, r} =
          each(num, r, acc, fn <<p::signed-integer-32, error::signed-integer-16, r::binary>>,
                               acc ->
            {message, r} = str(r, f)
            {Map.put(acc, {name, p}, result(error, message)), tags(r, f)}
          end)

        {acc, tags(r, f)}
      end)

    add_error(error, %{partitions: partitions})
  end

  defp decode(@alter_partition_reassignments, 0, data) do
    <<error::signed-integer-16, r::binary>> = skip(data, true, 4)
    {message, r} = cstring(r)
    {num, r} = array(r, true)

    {partitions, _} =
      each(num, r, %{}, fn bin, acc ->
        {name, r} = cstring(bin)
        {num, r} = array(r, true)

        {acc, r} =
          each(num, r, acc, fn <<p::signed-integer-32, error::signed-integer-16, r::binary>>,
                               acc ->
            {message, r} = cstring(r)
            {Map.put(acc, {name, p}, result(error, message)), tags(r, true)}
          end)

        {acc, tags(r, true)}
      end)

    error_message(error, message, %{partitions: partitions})
  end

  # %{partitions: %{{topic, partition} => %{replicas, adding_replicas,
  # removing_replicas}}}
  defp decode(@list_partition_reassignments, 0, data) do
    <<error::signed-integer-16, r::binary>> = skip(data, true, 4)
    {message, r} = cstring(r)
    {num, r} = array(r, true)

    {partitions, _} =
      each(num, r, %{}, fn bin, acc ->
        {name, r} = cstring(bin)
        {num, r} = array(r, true)

        {acc, r} =
          each(num, r, acc, fn <<p::signed-integer-32, r::binary>>, acc ->
            {replicas, r} = int32_array(r, true)
            {adding, r} = int32_array(r, true)
            {removing, r} = int32_array(r, true)
            rec = %{replicas: replicas, adding_replicas: adding, removing_replicas: removing}
            {Map.put(acc, {name, p}, rec), tags(r, true)}
          end)

        {acc, tags(r, true)}
      end)

    error_message(error, message, %{partitions: partitions})
  end

  # %{entries: [{[{entity_type, name}], %{key => value}}]}
  defp decode(@describe_client_quotas, vsn, data) do
    f = vsn >= 1
    <<error::signed-integer-16, r::binary>> = skip(data, true, 4)
    {message, r} = str(r, f)
    {num, r} = array(r, f)

    {entries, _} =
      each(num, r, [], fn bin, acc ->
        {entity, r} = quota_entity(bin, f)
        {num, r} = array(r, f)

        {values, r} =
          each(num, r, %{}, fn bin, acc ->
            {key, <<value::float-64, r::binary>>} = str(bin, f)
            {Map.put(acc, key, value), tags(r, f)}
          end)

        {[{entity, values} | acc], tags(r, f)}
      end)

    error_message(error, message, %{entries: Enum.reverse(entries)})
  end

  # [{[{entity_type, name}], :ok | {error, message}}]
  defp decode(@alter_client_quotas, vsn, data) do
    f = vsn >= 1
    {num, r} = data |> skip(true, 4) |> array(f)

    {entries, _} =
      each(num, r, [], fn <<error::signed-integer-16, r::binary>>, acc ->
        {message, r} = str(r, f)
        {entity, r} = quota_entity(r, f)
        {[{entity, result(error, message)} | acc], tags(r, f)}
      end)

    Enum.reverse(entries)
  end

  # The broker's mechanisms
  defp decode(@sasl_handshake, _vsn, <<error::signed-integer-16, r::binary>>) do
    {num, r} = array(r)

    {mechanisms, _} =
      each(num, r, [], fn bin, acc ->
        {name, r} = string(bin)
        {[name | acc], r}
      end)

    add_error(error, %{mechanisms: Enum.reverse(mechanisms)})
  end

  # session_lifetime_ms (v1+): 0 when the session does not expire
  defp decode(@sasl_authenticate, vsn, <<error::signed-integer-16, r::binary>>) do
    f = vsn >= 2
    {message, r} = str(r, f)
    {auth_bytes, r} = bytes(r, f)

    lifetime =
      case {vsn >= 1, r} do
        {true, <<ms::signed-integer-64, _::binary>>} -> ms
        _ -> 0
      end

    rec = %{auth_bytes: auth_bytes, session_lifetime_ms: lifetime}
    if error == 0, do: rec, else: Map.merge(add_error(error, rec), %{error_message: message})
  end

  # %{topic => :ok | error}
  defp decode(@create_topics, vsn, data) do
    f = vsn >= 5
    {num_topics, r} = data |> skip(vsn >= 2, 4) |> array(f)

    {topics, _} =
      each(num_topics, r, %{}, fn bin, acc ->
        {name, r} = str(bin, f)
        <<error::signed-integer-16, r::binary>> = skip(r, vsn >= 7, 16)
        {_message, r} = if vsn >= 1, do: str(r, f), else: {nil, r}
        r = if vsn >= 5, do: create_topic_configs(skip(r, true, 6)), else: r
        {Map.put(acc, name, topic_result(error)), tags(r, f)}
      end)

    topics
  end

  defp decode(@delete_topics, vsn, data) do
    f = vsn >= 4
    {num_topics, r} = data |> skip(vsn >= 1, 4) |> array(f)

    {topics, _} =
      each(num_topics, r, %{}, fn bin, acc ->
        {name, r} = str(bin, f)
        <<error::signed-integer-16, r::binary>> = skip(r, vsn >= 6, 16)
        {_message, r} = if vsn >= 5, do: str(r, f), else: {nil, r}
        {Map.put(acc, name, topic_result(error)), tags(r, f)}
      end)

    topics
  end

  ## ===================================================================
  ## Response parts
  ## ===================================================================

  @doc false
  # Hot path (Grada.Sender): {%{topic => %{partition => result}},
  # throttle_time_ms}
  def produce_response(vsn, data) do
    f = vsn >= 9
    {num_topics, r} = array(data, f)
    {topics, r} = produce_topics(num_topics, r, vsn, f, %{})
    <<throttle::signed-integer-32, _::binary>> = r
    {topics, throttle}
  end

  @doc false
  # The broker's throttle_time_ms of a Fetch response (its first field)
  def fetch_throttle(<<throttle::signed-integer-32, _::binary>>), do: throttle

  defp produce_topics(num, data, vsn, f, acc) when num > 0 do
    {name, r} = str(data, f)
    {num_partitions, r} = array(r, f)
    {partitions, r} = produce_partitions(num_partitions, r, vsn, f, %{})
    produce_topics(num - 1, tags(r, f), vsn, f, Map.put(acc, name, partitions))
  end

  defp produce_topics(_num, data, _vsn, _f, acc), do: {acc, data}

  defp produce_partitions(num, data, vsn, f, acc) when num > 0 do
    <<
      partition::signed-integer-32,
      error::signed-integer-16,
      offset::signed-integer-64,
      _log_append_time::signed-integer-64,
      r::binary
    >> = data

    # log_start_offset; record_errors and error_message
    r = skip(r, vsn >= 5, 8)
    r = if vsn >= 8, do: produce_record_errors(r, f), else: r
    acc = Map.put(acc, partition, add_error(error, %{offset: offset}))
    produce_partitions(num - 1, tags(r, f), vsn, f, acc)
  end

  defp produce_partitions(_num, data, _vsn, _f, acc), do: {acc, data}

  defp produce_record_errors(data, f) do
    {num, r} = array(data, f)

    {_, r} =
      each(num, r, nil, fn <<_index::signed-integer-32, r::binary>>, acc ->
        {_message, r} = str(r, f)
        {acc, tags(r, f)}
      end)

    {_message, r} = str(r, f)
    r
  end

  # Fetch response as %{topic => %{partition => value.(error, high_watermark,
  # records, aborted)}}
  defp fetch_topics(vsn, data, value) do
    f = vsn >= 12
    # throttle_time_ms; error_code and session_id
    {num_topics, r} = data |> skip(true, 4) |> skip(vsn >= 7, 6) |> array(f)
    fetch_topics(num_topics, r, vsn, f, value, %{})
  end

  defp fetch_topics(num, data, vsn, f, value, acc) when num > 0 do
    {topic, r} = str(data, f)
    {num_partitions, r} = array(r, f)
    {partitions, r} = fetch_partitions(num_partitions, r, vsn, f, value, %{})
    fetch_topics(num - 1, tags(r, f), vsn, f, value, Map.put(acc, topic, partitions))
  end

  defp fetch_topics(_num, data, _vsn, _f, _value, acc), do: {acc, data}

  defp fetch_partitions(num, data, vsn, f, value, acc) when num > 0 do
    <<
      partition::signed-integer-32,
      error::signed-integer-16,
      high_watermark::signed-integer-64,
      _last_stable_offset::signed-integer-64,
      r::binary
    >> = data

    # log_start_offset; preferred_read_replica
    {aborted, r} = r |> skip(vsn >= 5, 8) |> aborted_transactions(f)
    {records, r} = r |> skip(vsn >= 11, 4) |> bytes(f)
    acc = Map.put(acc, partition, value.(error, high_watermark, records || <<>>, aborted))
    fetch_partitions(num - 1, tags(r, f), vsn, f, value, acc)
  end

  defp fetch_partitions(_num, data, _vsn, _f, _value, acc), do: {acc, data}

  # [{producer_id, first_offset}] sorted by first_offset; null is none
  defp aborted_transactions(data, f) do
    case array(data, f) do
      {num, r} when num > 0 ->
        {list, r} =
          each(num, r, [], fn <<pid::signed-integer-64, first::signed-integer-64, r::binary>>,
                              acc ->
            {[{pid, first} | acc], tags(r, f)}
          end)

        {Enum.sort_by(list, &elem(&1, 1)), r}

      {_, r} ->
        {[], r}
    end
  end

  @doc false
  # Fetch response with each partition's records left undecoded:
  # %{topic => %{partition => %{high_watermark, records, aborted} | %{error}}},
  # for fold_records/4 (Grada.Consumer)
  def fetch_raw(vsn, data) do
    {topics, _rest} = fetch_topics(vsn, data, &raw_partition_value/4)
    topics
  end

  @doc false
  # Hot path (Grada.Fetcher): {throttle_time_ms, error, session_id, topics}
  # with topics as in fetch_raw/2; error and session_id are from v7 (else
  # :no_error and 0)
  def fetch_response(vsn, data) do
    <<throttle::signed-integer-32, rest::binary>> = data

    {error, session_id} =
      case rest do
        <<error::signed-integer-16, session_id::signed-integer-32, _::binary>> when vsn >= 7 ->
          {if(error == 0, do: :no_error, else: kafka_error(error)), session_id}

        _ ->
          {:no_error, 0}
      end

    {topics, _rest} = fetch_topics(vsn, data, &raw_partition_value/4)
    {throttle, error, session_id, topics}
  end

  defp raw_partition_value(error, high_watermark, records, aborted),
    do: add_error(error, %{high_watermark: high_watermark, records: records, aborted: aborted})

  defp metadata_topic(<<error::signed-integer-16, r::binary>>, acc, vsn, f) do
    {name, r} = str(r, f)
    # topic_id, is_internal
    {num_partitions, r} = r |> skip(vsn >= 10, 16) |> skip(vsn >= 1, 1) |> array(f)
    {partitions, r} = each(num_partitions, r, %{}, &metadata_partition(&1, &2, vsn, f))
    # topic_authorized_operations
    r = skip(r, vsn >= 8, 4)
    {Map.put(acc, name, add_error(error, %{partitions: partitions})), tags(r, f)}
  end

  defp metadata_partition(data, acc, vsn, f) do
    <<error::signed-integer-16, id::signed-integer-32, leader::signed-integer-32, r::binary>> =
      data

    {leader_epoch, r} = int32(r, vsn >= 7)
    {replicas, r} = int32_array(r, f)
    {isr, r} = int32_array(r, f)
    # offline_replicas
    {_, r} = if vsn >= 5, do: int32_array(r, f), else: {[], r}
    rec = %{leader: leader, leader_epoch: leader_epoch, replicas: replicas, isr: isr}
    {Map.put(acc, id, add_error(error, rec)), tags(r, f)}
  end

  defp describe_groups_group(<<error::signed-integer-16, r::binary>>, acc, vsn, f) do
    {_message, r} = if vsn >= 6, do: str(r, f), else: {nil, r}
    {id, r} = str(r, f)
    {state, r} = str(r, f)
    {proto_type, r} = str(r, f)
    {protocol, r} = str(r, f)
    {num_members, r} = array(r, f)

    {members, r} =
      each(num_members, r, %{}, fn bin, acc ->
        {member, r} = str(bin, f)
        {instance_id, r} = if vsn >= 4, do: str(r, f), else: {nil, r}
        {client, r} = str(r, f)
        {host, r} = str(r, f)
        {meta, r} = bytes(r, f)
        {assignment, r} = bytes(r, f)

        rec = %{
          group_instance_id: instance_id,
          client: client,
          host: host,
          metadata: meta,
          assignment: assignment
        }

        {Map.put(acc, member, rec), tags(r, f)}
      end)

    rec = %{state: state, proto_type: proto_type, protocol: protocol, members: members}
    # authorized_operations
    r = skip(r, vsn >= 3, 4)
    {Map.put(acc, id, add_error(error, rec)), tags(r, f)}
  end

  defp quota_entity(bin, f) do
    {num, r} = array(bin, f)

    {entity, r} =
      each(num, r, [], fn bin, acc ->
        {type, r} = str(bin, f)
        {name, r} = str(r, f)
        {[{type, name} | acc], tags(r, f)}
      end)

    {Enum.reverse(entity), r}
  end

  defp result(0, _message), do: :ok
  defp result(error, message), do: {kafka_error(error), message}

  # A top-level error and its message
  defp error_message(0, _message, data), do: data

  defp error_message(error, message, data),
    do: Map.merge(data, %{error: kafka_error(error), error_message: message})

  defp int16(<<i::signed-integer-16, r::binary>>), do: {i, r}

  # CreateTopics v5+: the topic's configs (nullable)
  defp create_topic_configs(data) do
    {num, r} = array(data, true)

    {_, r} =
      each(num, r, nil, fn bin, acc ->
        {_name, r} = cstring(bin)
        {_value, r} = cstring(r)
        # read_only, config_source, is_sensitive
        {acc, tags(skip(r, true, 3), true)}
      end)

    r
  end

  defp describe_config(bin, acc, vsn, f) do
    {name, r} = str(bin, f)
    {value, <<read_only, r::binary>>} = str(r, f)
    # is_default (v0); config_source (v1+)
    {source, <<sensitive, r::binary>>} =
      case {vsn >= 1, r} do
        {true, <<source::signed-integer-8, r::binary>>} ->
          {config_source(source), r}

        {false, <<is_default, r::binary>>} ->
          {if(is_default == 1, do: :default_config, else: :unknown), r}
      end

    r = if vsn >= 1, do: skip_synonyms(r, f), else: r
    # config_type, documentation
    r =
      if vsn >= 3 do
        {_, r} = r |> skip(true, 1) |> str(f)
        r
      else
        r
      end

    rec = %{value: value, source: source, read_only: read_only == 1, sensitive: sensitive == 1}
    {Map.put(acc, name, rec), tags(r, f)}
  end

  defp skip_synonyms(bin, f) do
    {num, r} = array(bin, f)

    {_, r} =
      each(num, r, nil, fn bin, acc ->
        {_name, r} = str(bin, f)
        {_value, r} = str(r, f)
        {acc, tags(skip(r, true, 1), f)}
      end)

    r
  end

  # Java's ConfigEntry.ConfigSource
  defp config_source(1), do: :dynamic_topic_config
  defp config_source(2), do: :dynamic_broker_config
  defp config_source(3), do: :dynamic_default_broker_config
  defp config_source(4), do: :static_broker_config
  defp config_source(5), do: :default_config
  defp config_source(6), do: :dynamic_broker_logger_config
  defp config_source(7), do: :client_metrics_config
  defp config_source(8), do: :group_config
  defp config_source(_), do: :unknown

  defp topic_result(0), do: :ok
  defp topic_result(error), do: kafka_error(error)

  defp list_apis(pos, data, acc) when pos > 0 do
    <<
      api_key::signed-integer-16,
      min_version::signed-integer-16,
      max_version::signed-integer-16,
      r1::binary
    >> = data

    acc = [{api_key, {api_name(api_key), min_version, max_version}} | acc]
    list_apis(pos - 1, r1, acc)
  end

  defp list_apis(_pos, _data, acc), do: Enum.reverse(acc)

  @doc false
  # The offset after the last complete entry (record batch or legacy
  # message), reading only entry headers; nil when there is none
  def next_offset(records), do: next_offset(records, nil)

  defp next_offset(
         <<offset::signed-integer-64, size::signed-integer-32, body::binary-size(size),
           rest::binary>>,
         _next
       ) do
    case body do
      <<_epoch::32, 2::signed-integer-8, _crc::32, _attrs::16, last_delta::signed-integer-32,
        _::binary>> ->
        next_offset(rest, offset + last_delta + 1)

      _legacy ->
        next_offset(rest, offset + 1)
    end
  end

  defp next_offset(_partial, next), do: next

  @doc false
  # Calls `fun.(messages, acc)` for each entry of a partition's records, in
  # offset order, with that entry's messages, as %Grada.ConsumerRecord{}
  # when `as` is {topic, partition} (none for control batches and
  # aborted transactions); `fun` returns {:cont, acc} or {:halt, acc}. Only
  # one entry is decoded at a time, so a large fetch keeps little alive.
  # Returns {:ok | :halted | {:error, reason}, acc, next_offset}:
  # `next_offset` is the offset after the last entry read, so callers can
  # skip entries that yield no messages; :halted when `fun` stopped it, so
  # the entry it stopped at is not skipped. A batch that cannot be
  # decompressed stops the fold.
  def fold_records(records, aborted, acc, fun, as \\ nil) do
    st = %{acc: acc, fun: fun, next: nil, aborted: aborted, aborted_pids: MapSet.new(), as: as}

    case fetch_entries(records, st) do
      {:ok, st} ->
        {:ok, st.acc, st.next}

      {:halt, st} ->
        {:halted, st.acc, st.next}

      {:error, reason, st} ->
        Logger.error("Grada could not decode fetched batch: #{inspect(reason)}")
        {{:error, decode_error_reason(reason)}, st.acc, st.next}
    end
  end

  # A batch that cannot be decompressed stops decoding; if nothing was
  # decoded before it, the partition gets an error.
  defp fetch_partition_value(error, high_watermark, messages, aborted) do
    {msgs, next, decode_error} = fetch_records(messages, aborted)

    rec = %{high_watermark: high_watermark, messages: msgs}
    rec = if next != nil, do: Map.put(rec, :next_offset, next), else: rec

    case {error, decode_error, msgs} do
      {0, {:error, reason}, []} -> Map.put(rec, :error, reason)
      _ -> add_error(error, rec)
    end
  end

  defp fetch_records(bin, aborted) do
    {status, acc, next} =
      fold_records(bin, aborted, [], fn msgs, acc -> {:cont, Enum.reverse(msgs, acc)} end)

    {Enum.reverse(acc), next, status}
  end

  defp decode_error_reason({:codec_unavailable, _}), do: :unsupported_compression_type
  defp decode_error_reason({:unknown_codec, _}), do: :unsupported_compression_type
  defp decode_error_reason({:unsupported, _}), do: :unsupported_compression_type
  defp decode_error_reason(_), do: :invalid_message

  # Format is chosen per entry by its magic byte (offset 16): a v4+ fetch can
  # still return legacy message sets stored in the log.
  defp fetch_entries(
         <<offset::signed-integer-64, size::signed-integer-32, body::binary-size(size),
           rest::binary>>,
         st
       ) do
    result =
      case body do
        <<_::32, 2::signed-integer-8, _::binary>> -> record_batch(offset, body, st)
        <<_::32, magic::signed-integer-8, _::binary>> -> legacy_entry(magic, offset, body, st)
      end

    case result do
      {:ok, st} -> fetch_entries(rest, st)
      {:halt, st} -> {:halt, st}
      {:error, reason} -> {:error, reason, st}
    end
  end

  # Kafka may return a partial entry at the end of the response
  defp fetch_entries(_partial, st), do: {:ok, st}

  # Hands an entry's messages to the fold function
  defp emit(msgs, %{fun: fun, acc: acc} = st) do
    case fun.(msgs, acc) do
      {:cont, acc} -> {:ok, %{st | acc: acc}}
      {:halt, acc} -> {:halt, %{st | acc: acc}}
    end
  end

  ## Legacy message sets (magic 0 and 1)

  defp legacy_entry(magic, offset, body, st) do
    {attrs, ts, key, value} = legacy_message(magic, body)

    case band(attrs, 7) do
      0 ->
        msg = legacy_req_message(attrs, offset, key, value, ts)
        emit(as_records([msg], st.as), %{st | next: offset + 1})

      3 when magic == 0 ->
        # Pre-0.10 LZ4 framing has a broken header checksum (KAFKA-3160)
        {:error, {:unsupported, :lz4_magic0}}

      codec ->
        with {:ok, inner_bin} <- Grada.Compression.decompress(codec, value || <<>>),
             {:ok, inner} <- legacy_inner(inner_bin, []) do
          msgs = legacy_wrapped(magic, offset, attrs, ts, inner)
          emit(as_records(msgs, st.as), %{st | next: offset + 1})
        end
    end
  end

  defp legacy_message(magic, <<crc::signed-integer-32, r::binary>>) do
    case :erlang.crc32(r) do
      v when v == band(crc, 0xFFFFFFFF) ->
        {attrs, ts, r2} =
          case {magic, r} do
            {0, <<0, attrs::8, r2::binary>>} -> {attrs, nil, r2}
            {1, <<1, attrs::8, ts::signed-integer-64, r2::binary>>} -> {attrs, ts, r2}
          end

        {key, r3} = bytes(r2)
        {value, <<>>} = bytes(r3)
        {attrs, ts, key, value}

      v ->
        Logger.error(
          "Grada invalid message crc32, #{inspect(v)}:#{inspect(band(crc, 0xFFFFFFFF))}"
        )

        raise "Grada invalid message crc32"
    end
  end

  # Inner messages of a compressed wrapper: [{magic, offset, attrs, ts, key, value}]
  defp legacy_inner(<<>>, acc), do: {:ok, Enum.reverse(acc)}

  defp legacy_inner(
         <<offset::signed-integer-64, size::signed-integer-32, body::binary-size(size),
           rest::binary>>,
         acc
       ) do
    <<_crc::32, magic::signed-integer-8, _::binary>> = body
    {attrs, ts, key, value} = legacy_message(magic, body)
    legacy_inner(rest, [{magic, offset, attrs, ts, key, value} | acc])
  end

  defp legacy_inner(_partial, _acc), do: {:error, :truncated_inner_message_set}

  defp legacy_wrapped(_magic, _offset, _attrs, _ts, []), do: []

  # magic 0: inner offsets are absolute
  defp legacy_wrapped(0, _offset, _attrs, _ts, inner) do
    for {_m, off, attrs, ts, key, value} <- inner,
        do: legacy_req_message(attrs, off, key, value, ts)
  end

  # magic 1: inner offsets are relative and the wrapper carries the last
  # absolute offset; with LogAppendTime the wrapper timestamp applies to all
  defp legacy_wrapped(1, offset, wrapper_attrs, wrapper_ts, inner) do
    {_, last_rel, _, _, _, _} = List.last(inner)
    base = offset - last_rel
    log_append_time? = band(wrapper_attrs, 8) != 0

    for {_m, rel, attrs, ts, key, value} <- inner do
      ts = if log_append_time?, do: wrapper_ts, else: ts
      legacy_req_message(attrs, base + rel, key, value, ts)
    end
  end

  defp legacy_req_message(attrs, offset, key, value, ts) do
    req_message(attributes: attrs, offset: offset, key: key, value: value, timestamp: ts)
  end

  ## v2 record batches (magic 2)

  defp record_batch(offset, body, st) do
    <<
      _epoch::signed-integer-32,
      2::signed-integer-8,
      crc::unsigned-integer-32,
      crc_body::binary
    >> = body

    case crc32cer(crc_body) do
      ^crc ->
        :ok

      v ->
        Logger.error("Grada invalid batch crc32c, #{inspect(v)}:#{inspect(crc)}")
        raise "Grada invalid batch crc32c"
    end

    <<
      attrs::unsigned-integer-16,
      last_offset_delta::signed-integer-32,
      first_timestamp::signed-integer-64,
      max_timestamp::signed-integer-64,
      producer_id::signed-integer-64,
      _producer_epoch::signed-integer-16,
      _base_sequence::signed-integer-32,
      _count::signed-integer-32,
      records::binary
    >> = crc_body

    codec = band(attrs, 7)
    log_append_time? = band(attrs, 8) != 0
    transactional? = band(attrs, 16) != 0
    control? = band(attrs, 32) != 0
    last_offset = offset + last_offset_delta

    with {:ok, records} <- Grada.Compression.decompress(codec, records) do
      st = consume_aborted_up_to(st, producer_id, last_offset)
      st = %{st | next: last_offset + 1}

      cond do
        control? ->
          {:ok, control_batch(records, producer_id, st)}

        transactional? and MapSet.member?(st.aborted_pids, producer_id) ->
          {:ok, st}

        true ->
          ts = if log_append_time?, do: {:log_append, max_timestamp}, else: first_timestamp
          emit(:lists.reverse(decode_messages(records, attrs, offset, ts, st.as, [])), st)
      end
    end
  end

  # Producers whose aborted transactions start at or before this batch
  defp consume_aborted_up_to(st, -1, _last_offset), do: st

  defp consume_aborted_up_to(%{aborted: aborted, aborted_pids: pids} = st, _pid, last_offset) do
    {started, pending} = Enum.split_while(aborted, fn {_pid, first} -> first <= last_offset end)
    pids = Enum.reduce(started, pids, fn {pid, _}, acc -> MapSet.put(acc, pid) end)
    %{st | aborted: pending, aborted_pids: pids}
  end

  # Control record key: version::16, type::16 (0 = abort, 1 = commit)
  defp control_batch(records, producer_id, st) do
    case decode_messages(records, 0, 0, 0, nil, []) do
      [req_message(key: <<_version::16, 0::16, _::binary>>) | _] ->
        %{st | aborted_pids: MapSet.delete(st.aborted_pids, producer_id)}

      _ ->
        st
    end
  end

  # One record per pass through rec_len .. rec_headers: each step matches its
  # field at the head of the binary and tail-calls the next, so the match
  # context is kept and no {value, rest} tuple or sub-binary is built per
  # field (only key, value and header binaries). One- and two-byte varints,
  # which record fields almost always are, are matched in the head.
  defp decode_messages(<<>>, _attrs, _offset, _ts, _as, acc), do: acc

  defp decode_messages(bin, attrs, offset, ts, as, acc),
    do: rec_len(bin, attrs, offset, ts, as, acc)

  # the record length (unused) and its attributes byte (unused)
  defp rec_len(<<0::1, _::7, _::8, r::bits>>, a, o, t, as, acc), do: rec_ts(r, a, o, t, as, acc)

  defp rec_len(<<1::1, _::7, 0::1, _::7, _::8, r::bits>>, a, o, t, as, acc),
    do: rec_ts(r, a, o, t, as, acc)

  defp rec_len(bin, a, o, t, as, acc) do
    {_len, <<_::8, r::bits>>} = varint(bin)
    rec_ts(r, a, o, t, as, acc)
  end

  defp rec_ts(<<0::1, b0::7, r::bits>>, a, o, t, as, acc),
    do: rec_off(r, a, o, t, as, acc, zigzag(b0))

  defp rec_ts(<<1::1, b0::7, 0::1, b1::7, r::bits>>, a, o, t, as, acc),
    do: rec_off(r, a, o, t, as, acc, zigzag(bor(bsl(b1, 7), b0)))

  defp rec_ts(bin, a, o, t, as, acc) do
    {td, r} = varint(bin)
    rec_off(r, a, o, t, as, acc, td)
  end

  defp rec_off(<<0::1, b0::7, r::bits>>, a, o, t, as, acc, td),
    do: rec_key(r, a, o, t, as, acc, td, zigzag(b0))

  defp rec_off(<<1::1, b0::7, 0::1, b1::7, r::bits>>, a, o, t, as, acc, td),
    do: rec_key(r, a, o, t, as, acc, td, zigzag(bor(bsl(b1, 7), b0)))

  defp rec_off(bin, a, o, t, as, acc, td) do
    {od, r} = varint(bin)
    rec_key(r, a, o, t, as, acc, td, od)
  end

  # a null key is the varint -1, one byte 1
  defp rec_key(<<1, r::bits>>, a, o, t, as, acc, td, od),
    do: rec_value(r, a, o, t, as, acc, td, od, nil)

  defp rec_key(<<0::1, b0::7, r::bits>>, a, o, t, as, acc, td, od) when band(b0, 1) == 0 do
    len = bsr(b0, 1)
    <<key::binary-size(^len), r::bits>> = r
    rec_value(r, a, o, t, as, acc, td, od, key)
  end

  defp rec_key(bin, a, o, t, as, acc, td, od) do
    {key, r} = varint_bytes(bin)
    rec_value(r, a, o, t, as, acc, td, od, key)
  end

  defp rec_value(<<0::1, b0::7, r::bits>>, a, o, t, as, acc, td, od, key)
       when band(b0, 1) == 0 do
    len = bsr(b0, 1)
    <<value::binary-size(^len), r::bits>> = r
    rec_headers(r, a, o, t, as, acc, td, od, key, value)
  end

  defp rec_value(<<1::1, b0::7, 0::1, b1::7, r::bits>>, a, o, t, as, acc, td, od, key)
       when band(b0, 1) == 0 do
    len = bsr(bor(bsl(b1, 7), b0), 1)
    <<value::binary-size(^len), r::bits>> = r
    rec_headers(r, a, o, t, as, acc, td, od, key, value)
  end

  defp rec_value(bin, a, o, t, as, acc, td, od, key) do
    {value, r} = varint_bytes(bin)
    rec_headers(r, a, o, t, as, acc, td, od, key, value)
  end

  # no headers: the varint 0
  defp rec_headers(<<0, r::bits>>, a, o, t, as, acc, td, od, key, value),
    do: decode_messages(r, a, o, t, as, [message(a, o, t, as, td, od, key, value, []) | acc])

  defp rec_headers(bin, a, o, t, as, acc, td, od, key, value) do
    {count, r} = varint(bin)
    {headers, r} = decode_headers(count, r, [])
    decode_messages(r, a, o, t, as, [message(a, o, t, as, td, od, key, value, headers) | acc])
  end

  # A consumer gets its records as they are handed to it; other callers get
  # req_message records
  defp message(attrs, offset, ts, as, timestamp_delta, offset_delta, key, value, headers) do
    timestamp =
      case ts do
        {:log_append, max_ts} -> max_ts
        first_ts -> first_ts + timestamp_delta
      end

    case as do
      nil ->
        req_message(
          attributes: attrs,
          offset: offset + offset_delta,
          key: key,
          value: value,
          timestamp: timestamp,
          headers: headers
        )

      {topic, partition} ->
        %Grada.ConsumerRecord{
          topic: topic,
          partition: partition,
          offset: offset + offset_delta,
          key: key,
          value: value,
          attributes: attrs,
          timestamp: timestamp,
          headers: headers
        }
    end
  end

  # Legacy messages (magic 0 and 1) for a consumer
  defp as_records(msgs, nil), do: msgs

  defp as_records(msgs, {topic, partition}) do
    for req_message(attributes: a, offset: o, key: k, value: v, timestamp: ts, headers: h) <- msgs,
        do: %Grada.ConsumerRecord{
          topic: topic,
          partition: partition,
          offset: o,
          key: k,
          value: v,
          attributes: a,
          timestamp: ts,
          headers: h
        }
  end

  # Length -1 is a null key/value/header value
  defp varint_bytes(bin) do
    case varint(bin) do
      {len, r} when len < 0 ->
        {nil, r}

      {len, r} ->
        <<data::binary-size(^len), r::binary>> = r
        {data, r}
    end
  end

  defp decode_headers(pos, data, acc) when pos > 0 do
    {key_len, r} = varint(data)
    <<key::binary-size(^key_len), r::binary>> = r
    {val, r} = varint_bytes(r)
    decode_headers(pos - 1, r, [{key, val} | acc])
  end

  defp decode_headers(_pos, data, acc), do: {:lists.reverse(acc), data}

  @max_bits 63

  # Zigzag varint (signed 64-bit) -> {integer, rest}. Record fields mostly
  # take one or two bytes, matched directly; longer ones loop.
  @doc false
  def varint(<<0::1, b0::7, rest::binary>>), do: {zigzag(b0), rest}

  def varint(<<1::1, b0::7, 0::1, b1::7, rest::binary>>),
    do: {zigzag(bor(bsl(b1, 7), b0)), rest}

  def varint(<<1::1, b0::7, 1::1, b1::7, 0::1, b2::7, rest::binary>>),
    do: {zigzag(bor(bor(bsl(b2, 14), bsl(b1, 7)), b0)), rest}

  def varint(bin) do
    {int, rest} = dec_varint(bin, 0, 0)
    {zigzag(int), rest}
  end

  @compile {:inline, zigzag: 1}
  defp zigzag(int), do: bxor(bsr(int, 1), -band(int, 1))

  defp dec_varint(bin, acc, acc_bits) do
    true = acc_bits <= @max_bits
    <<tag::1, value::7, tail::binary>> = bin
    new_acc = bor(bsl(value, acc_bits), acc)

    case tag == 0 do
      true -> {new_acc, tail}
      false -> dec_varint(tail, new_acc, acc_bits + 7)
    end
  end

  ## ===================================================================
  ## Low level
  ## ===================================================================

  # Classic (f = false) and compact (f = true, KIP-482) encodings

  defp str(bin, false), do: string(bin)
  defp str(bin, true), do: cstring(bin)

  defp bytes(bin, false), do: bytes(bin)
  defp bytes(bin, true), do: cstring(bin)

  # {length, rest}; a null array has length -1
  defp array(<<len::signed-integer-32, data::binary>>, false), do: {len, data}

  defp array(bin, true) do
    {len, rest} = uvarint(bin)
    {len - 1, rest}
  end

  defp array(<<len::signed-integer-32, data::binary>>), do: {len, data}

  defp int32_array(bin, f) do
    {num, r} = array(bin, f)
    bytes = max(num, 0) * 4
    <<ints::binary-size(^bytes), r::binary>> = r
    {for(<<i::signed-integer-32 <- ints>>, do: i), r}
  end

  # A field present only from some version on (-1 before)
  defp int32(<<i::signed-integer-32, r::binary>>, true), do: {i, r}
  defp int32(bin, false), do: {-1, bin}

  # Skips a fixed-size field present only from some version on
  defp skip(bin, true, size), do: binary_part(bin, size, byte_size(bin) - size)
  defp skip(bin, false, _size), do: bin

  # Skips the tagged fields of a flexible structure
  defp tags(bin, false), do: bin
  defp tags(<<0, rest::binary>>, true), do: rest

  defp tags(bin, true) do
    {num, rest} = uvarint(bin)
    skip_tags(num, rest)
  end

  defp skip_tags(0, bin), do: bin

  defp skip_tags(num, bin) do
    {_tag, r} = uvarint(bin)
    {size, r} = uvarint(r)
    <<_::binary-size(^size), r::binary>> = r
    skip_tags(num - 1, r)
  end

  @doc false
  # Tagged fields of a flexible response header (v1), before the body
  def skip_header_tags(bin), do: tags(bin, true)

  # `num` entries, each read by `fun.(bin, acc) -> {acc, rest}`; lists come
  # out reversed
  defp each(num, bin, acc, fun) when num > 0 do
    {acc, r} = fun.(bin, acc)
    each(num - 1, r, acc, fun)
  end

  defp each(_num, bin, acc, _fun), do: {acc, bin}

  defp string(<<len::signed-integer-16, data::binary>>) do
    case len do
      -1 ->
        {nil, data}

      _ ->
        <<str::binary-size(^len), tail::binary>> = data
        {str, tail}
    end
  end

  defp bytes(<<len::signed-integer-32, data::binary>>) do
    case len do
      -1 ->
        {nil, data}

      _ ->
        <<bytes::binary-size(^len), tail::binary>> = data
        {bytes, tail}
    end
  end

  # Compact strings and bytes: unsigned varint of length + 1 (0 is null)
  defp cstring(bin) do
    case uvarint(bin) do
      {0, rest} ->
        {nil, rest}

      {len, rest} ->
        len = len - 1
        <<str::binary-size(^len), tail::binary>> = rest
        {str, tail}
    end
  end

  @doc false
  # Unsigned varint -> {integer, rest}
  def uvarint(<<0::1, b0::7, rest::binary>>), do: {b0, rest}
  def uvarint(<<1::1, b0::7, 0::1, b1::7, rest::binary>>), do: {bor(bsl(b1, 7), b0), rest}
  def uvarint(bin), do: dec_varint(bin, 0, 0)

  defp add_error(0, data), do: data
  defp add_error(error, data), do: Map.put(data, :error, kafka_error(error))

  # defp kafka_error(0), do: :no_error
  defp kafka_error(1), do: :offset_out_of_range
  defp kafka_error(2), do: :invalid_message
  defp kafka_error(3), do: :unknown_topic_or_partition
  defp kafka_error(4), do: :invalid_message_size
  defp kafka_error(5), do: :leader_not_available
  defp kafka_error(6), do: :not_leader_for_partition
  defp kafka_error(7), do: :request_timed_out
  defp kafka_error(8), do: :broker_not_available
  defp kafka_error(9), do: :replica_not_available
  defp kafka_error(10), do: :message_size_too_large
  defp kafka_error(11), do: :stale_controller_epoch
  defp kafka_error(12), do: :offset_metadata_too_large
  defp kafka_error(13), do: :network_exception
  defp kafka_error(14), do: :group_load_in_progress
  defp kafka_error(15), do: :group_coordinator_not_available
  defp kafka_error(16), do: :not_coordinator_for_group
  defp kafka_error(17), do: :invalid_topic
  defp kafka_error(18), do: :record_list_too_large
  defp kafka_error(19), do: :not_enough_replicas
  defp kafka_error(20), do: :not_enough_replicas_after_append
  defp kafka_error(21), do: :invalid_required_acks
  defp kafka_error(22), do: :illegal_generation
  defp kafka_error(23), do: :inconsistent_group_protocol
  defp kafka_error(24), do: :invalid_group_id
  defp kafka_error(25), do: :unknown_member_id
  defp kafka_error(26), do: :invalid_session_timeout
  defp kafka_error(27), do: :rebalance_in_progress
  defp kafka_error(28), do: :invalid_commit_offset_size
  defp kafka_error(29), do: :topic_authorization_failed
  defp kafka_error(30), do: :group_authorization_failed
  defp kafka_error(31), do: :cluster_authorization_failed
  defp kafka_error(32), do: :invalid_timestamp
  defp kafka_error(33), do: :unsupported_sasl_mechanism
  defp kafka_error(34), do: :illegal_sasl_state
  defp kafka_error(35), do: :unsupported_version
  defp kafka_error(36), do: :topic_already_exists
  defp kafka_error(37), do: :invalid_partitions
  defp kafka_error(38), do: :invalid_replication_factor
  defp kafka_error(39), do: :invalid_replica_assignment
  defp kafka_error(40), do: :invalid_config
  defp kafka_error(41), do: :not_controller
  defp kafka_error(42), do: :invalid_request
  defp kafka_error(43), do: :unsupported_for_message_format
  defp kafka_error(44), do: :policy_violation
  defp kafka_error(45), do: :out_of_order_sequence_number
  defp kafka_error(46), do: :duplicate_sequence_number
  defp kafka_error(47), do: :invalid_producer_epoch
  defp kafka_error(48), do: :invalid_txn_state
  defp kafka_error(49), do: :invalid_producer_id_mapping
  defp kafka_error(50), do: :invalid_transaction_timeout
  defp kafka_error(51), do: :concurrent_transactions
  defp kafka_error(52), do: :transaction_coordinator_fenced
  defp kafka_error(53), do: :transactional_id_authorization_failed
  defp kafka_error(54), do: :security_disabled
  defp kafka_error(55), do: :operation_not_attempted
  defp kafka_error(56), do: :kafka_storage_error
  defp kafka_error(57), do: :log_dir_not_found
  defp kafka_error(58), do: :sasl_authentication_failed
  defp kafka_error(59), do: :unknown_producer_id
  defp kafka_error(60), do: :reassignment_in_progress
  defp kafka_error(61), do: :delegation_token_auth_disabled
  defp kafka_error(62), do: :delegation_token_not_found
  defp kafka_error(63), do: :delegation_token_owner_mismatch
  defp kafka_error(64), do: :delegation_token_request_not_allowed
  defp kafka_error(65), do: :delegation_token_authorization_failed
  defp kafka_error(66), do: :delegation_token_expired
  defp kafka_error(67), do: :invalid_principal_type
  defp kafka_error(68), do: :non_empty_group
  defp kafka_error(69), do: :group_id_not_found
  defp kafka_error(70), do: :fetch_session_id_not_found
  defp kafka_error(71), do: :invalid_fetch_session_epoch
  defp kafka_error(72), do: :listener_not_found
  defp kafka_error(73), do: :topic_deletion_disabled
  defp kafka_error(74), do: :fenced_leader_epoch
  defp kafka_error(75), do: :unknown_leader_epoch
  defp kafka_error(76), do: :unsupported_compression_type
  defp kafka_error(-1), do: :unknown_server_error
  defp kafka_error(77), do: :stale_broker_epoch
  defp kafka_error(78), do: :offset_not_available
  defp kafka_error(79), do: :member_id_required
  defp kafka_error(80), do: :preferred_leader_not_available
  defp kafka_error(81), do: :group_max_size_reached
  defp kafka_error(82), do: :fenced_instance_id
  defp kafka_error(83), do: :eligible_leaders_not_available
  defp kafka_error(84), do: :election_not_needed
  defp kafka_error(85), do: :no_reassignment_in_progress
  defp kafka_error(86), do: :group_subscribed_to_topic
  defp kafka_error(87), do: :invalid_record
  defp kafka_error(88), do: :unstable_offset_commit
  defp kafka_error(89), do: :throttling_quota_exceeded
  defp kafka_error(90), do: :producer_fenced
  defp kafka_error(91), do: :resource_not_found
  defp kafka_error(92), do: :duplicate_resource
  defp kafka_error(93), do: :unacceptable_credential
  defp kafka_error(94), do: :inconsistent_voter_set
  defp kafka_error(95), do: :invalid_update_version
  defp kafka_error(96), do: :feature_update_failed
  defp kafka_error(97), do: :principal_deserialization_failure
  defp kafka_error(98), do: :snapshot_not_found
  defp kafka_error(99), do: :position_out_of_range
  defp kafka_error(100), do: :unknown_topic_id
  defp kafka_error(101), do: :duplicate_broker_registration
  defp kafka_error(102), do: :broker_id_not_registered
  defp kafka_error(103), do: :inconsistent_topic_id
  defp kafka_error(104), do: :inconsistent_cluster_id
  defp kafka_error(105), do: :transactional_id_not_found
  defp kafka_error(106), do: :fetch_session_topic_id_error
  defp kafka_error(107), do: :ineligible_replica
  defp kafka_error(108), do: :new_leader_elected
  defp kafka_error(109), do: :offset_moved_to_tiered_storage
  defp kafka_error(110), do: :fenced_member_epoch
  defp kafka_error(111), do: :unreleased_instance_id
  defp kafka_error(112), do: :unsupported_assignor
  defp kafka_error(113), do: :stale_member_epoch
  defp kafka_error(114), do: :mismatched_endpoint_type
  defp kafka_error(115), do: :unsupported_endpoint_type
  defp kafka_error(116), do: :unknown_controller_id
  defp kafka_error(117), do: :unknown_subscription_id
  defp kafka_error(118), do: :telemetry_too_large
  defp kafka_error(119), do: :invalid_registration
  defp kafka_error(120), do: :transaction_abortable
  defp kafka_error(121), do: :invalid_record_state
  defp kafka_error(122), do: :share_session_not_found
  defp kafka_error(123), do: :invalid_share_session_epoch
  defp kafka_error(124), do: :fenced_state_epoch
  defp kafka_error(125), do: :invalid_voter_key
  defp kafka_error(126), do: :duplicate_voter
  defp kafka_error(127), do: :voter_not_found
  defp kafka_error(128), do: :invalid_regular_expression
  defp kafka_error(129), do: :rebootstrap_required
  defp kafka_error(130), do: :streams_invalid_topology
  defp kafka_error(131), do: :streams_invalid_topology_epoch
  defp kafka_error(132), do: :streams_topology_fenced
  defp kafka_error(133), do: :share_session_limit_reached
  defp kafka_error(code), do: {:unknown, code}
end

# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

# https://kafka.apache.org/protocol#The_messages_Fetch
# https://kafka.apache.org/documentation/#messageset
# https://github.com/klarna/kafka_protocol/blob/master/priv/kafka.bnf

defmodule Grada.Encode do
  @moduledoc """
  Serializes Kafka requests (and message sets / v2 record batches) to iodata.

  Entry point: `request/3`. Version-specific clauses cover the APIs listed in
  `lib/grada/requests.ex`. Also implements varint / zigzag helpers used by the v2
  record format.

  See [Kafka Protocol](protocol.html).
  """
  import Grada.Requests
  import Bitwise

  ## ===================================================================
  ## Encode
  ## ===================================================================

  # Request header (v1, or v2 with empty tagged fields for flexible versions)
  # and body, as iodata. Bodies built by the caller (`{:encoded, api_key,
  # vsn, body}`, as Produce) are not copied again here.
  @doc false
  def request(service_id, trace_id, {:encoded, api_key, api_vsn, body}),
    do: {api_key, api_vsn, [header(api_key, api_vsn, trace_id, client_id(service_id)), body]}

  def request(service_id, trace_id, request) do
    api_key = api(request)
    api_vsn = api_vsn(service_id, api_key)
    header = header(api_key, api_vsn, trace_id, client_id(service_id))
    {api_key, api_vsn, [header, encode(request, api_vsn)]}
  end

  defp client_id(service_id), do: Grada.Config.get_config(service_id).client_id

  @doc false
  # Version negotiated with the brokers for an API (the oldest supported
  # before ApiVersions)
  def api_vsn(service_id, api_key) do
    api_name = api_name(api_key)

    case Map.get(Grada.Service.get_api_versions(service_id), api_key) do
      {^api_name, vsn} -> vsn
      nil -> elem(supported_api_vsns(api_name), 0)
    end
  end

  defp header(api_key, api_vsn, trace_id, client_id) do
    tags = if flexible?(api_key, api_vsn), do: <<0>>, else: <<>>

    <<
      api_key::signed-integer-16,
      api_vsn::signed-integer-16,
      trace_id::signed-integer-32,
      string(client_id)::binary,
      tags::binary
    >>
  end

  # Request body for an explicit API version (SASL, which runs before
  # ApiVersions, and tests)
  @doc false
  def body(request, api_vsn), do: encode(request, api_vsn)

  @doc false
  # Header and body for an explicit API version: {api_key, iodata}
  def request_vsn(trace_id, request, api_vsn, client_id) do
    api_key = api(request)
    {api_key, [header(api_key, api_vsn, trace_id, client_id), encode(request, api_vsn)]}
  end

  defp api(req_metadata()), do: api_key(:METADATA)
  defp api(req_init_producer_id()), do: api_key(:INIT_PRODUCER_ID)
  defp api(req_fetch()), do: api_key(:FETCH)
  defp api(req_offset()), do: api_key(:LIST_OFFSETS)
  defp api(req_group_coordinator()), do: api_key(:FIND_COORDINATOR)
  defp api(req_offset_commit()), do: api_key(:OFFSET_COMMIT)
  defp api(req_offset_fetch()), do: api_key(:OFFSET_FETCH)
  defp api(req_join_group()), do: api_key(:JOIN_GROUP)
  defp api(req_sync_group()), do: api_key(:SYNC_GROUP)
  defp api(req_heartbeat()), do: api_key(:HEARTBEAT)
  defp api(req_leave_group()), do: api_key(:LEAVE_GROUP)
  defp api(req_list_groups()), do: api_key(:LIST_GROUPS)
  defp api(req_describe_groups()), do: api_key(:DESCRIBE_GROUPS)
  defp api(req_api_versions()), do: api_key(:API_VERSIONS)
  defp api(req_sasl_handshake()), do: api_key(:SASL_HANDSHAKE)
  defp api(req_describe_configs()), do: api_key(:DESCRIBE_CONFIGS)
  defp api(req_incremental_alter_configs()), do: api_key(:INCREMENTAL_ALTER_CONFIGS)
  defp api(req_create_partitions()), do: api_key(:CREATE_PARTITIONS)
  defp api(req_delete_records()), do: api_key(:DELETE_RECORDS)
  defp api(req_delete_groups()), do: api_key(:DELETE_GROUPS)
  defp api(req_offset_delete()), do: api_key(:OFFSET_DELETE)
  defp api(req_describe_acls()), do: api_key(:DESCRIBE_ACLS)
  defp api(req_create_acls()), do: api_key(:CREATE_ACLS)
  defp api(req_delete_acls()), do: api_key(:DELETE_ACLS)
  defp api(req_describe_log_dirs()), do: api_key(:DESCRIBE_LOG_DIRS)
  defp api(req_elect_leaders()), do: api_key(:ELECT_LEADERS)
  defp api(req_alter_partition_reassignments()), do: api_key(:ALTER_PARTITION_REASSIGNMENTS)
  defp api(req_list_partition_reassignments()), do: api_key(:LIST_PARTITION_REASSIGNMENTS)
  defp api(req_describe_client_quotas()), do: api_key(:DESCRIBE_CLIENT_QUOTAS)
  defp api(req_alter_client_quotas()), do: api_key(:ALTER_CLIENT_QUOTAS)
  defp api(req_sasl_authenticate()), do: api_key(:SASL_AUTHENTICATE)
  defp api(req_create_topics()), do: api_key(:CREATE_TOPICS)
  defp api(req_delete_topics()), do: api_key(:DELETE_TOPICS)

  # Each body follows the schema of its API (clients/src/main/resources/
  # common/message in Kafka): `f` is true for flexible versions, and fields
  # added in later versions are guarded by `vsn`.

  # No topics asks for all of them (v0: an empty array, v1+: a null one).
  # If "auto.create.topics.enable" is set in the broker configuration, asking
  # for a topic creates it.
  defp encode(req_metadata(topics: topics), 0), do: array(for t <- topics, do: string(t))

  defp encode(req_metadata(topics: topics), vsn) do
    f = vsn >= 9

    topics_bin =
      case topics do
        [] ->
          null_array(f)

        _ ->
          array(
            for(t <- topics, do: <<uuid(vsn >= 10)::binary, str(t, f)::binary, tags(f)::binary>>),
            f
          )
      end

    <<
      topics_bin::binary,
      # allow_auto_topic_creation
      opt(vsn >= 4, <<1>>)::binary,
      # include_cluster_authorized_operations
      opt(vsn in 8..10, <<0>>)::binary,
      # include_topic_authorized_operations
      opt(vsn >= 8, <<0>>)::binary,
      tags(f)::binary
    >>
  end

  # Hot path (Grada.Fetcher). With a fetch session (v7+) an incremental
  # request lists only the partitions that changed, and the ones to forget.
  defp encode(req_fetch() = req, vsn) do
    req_fetch(
      max_wait_time: max_wait,
      min_bytes: min_bytes,
      max_bytes: max_bytes,
      topics: topics,
      isolation_level: isolation,
      session_id: session_id,
      session_epoch: session_epoch,
      forgotten: forgotten
    ) = req

    f = vsn >= 12
    topics_bin = array(for(topic <- topics, do: fetch_topic(topic, vsn, f)), f)
    forgotten_bin = array(for(t <- forgotten, do: forgotten_topic(t, f)), f)

    <<
      # replica_id
      -1::signed-integer-32,
      max_wait::signed-integer-32,
      min_bytes::signed-integer-32,
      max_bytes::signed-integer-32,
      isolation::signed-integer-8,
      opt(vsn >= 7, <<session_id::signed-integer-32, session_epoch::signed-integer-32>>)::binary,
      topics_bin::binary,
      opt(vsn >= 7, forgotten_bin)::binary,
      # rack_id
      opt(vsn >= 11, str("", f))::binary,
      tags(f)::binary
    >>
  end

  defp encode(req_offset(topics: topics, isolation_level: isolation), vsn) do
    f = vsn >= 6

    <<
      # replica_id
      -1::signed-integer-32,
      opt(vsn >= 2, <<isolation>>)::binary,
      array(for(topic <- topics, do: offset_topic(topic, vsn, f)), f)::binary,
      tags(f)::binary
    >>
  end

  defp encode(req_group_coordinator(group: group_id), 0), do: string(group_id)

  # key_type 0 is a group
  defp encode(req_group_coordinator(group: group_id), vsn) when vsn in 1..3,
    do: <<str(group_id, vsn >= 3)::binary, 0, tags(vsn >= 3)::binary>>

  defp encode(req_group_coordinator(group: group_id), _vsn),
    do: <<0, array([cstring(group_id)], true)::binary, 0>>

  defp encode(req_offset_commit() = req, vsn) do
    req_offset_commit(
      group: group_id,
      generation: generation,
      member: member,
      group_instance_id: instance_id,
      topics: topics
    ) = req

    f = vsn >= 8

    <<
      str(group_id, f)::binary,
      generation::signed-integer-32,
      str(member, f)::binary,
      opt(vsn >= 7, str(instance_id, f))::binary,
      # retention_time_ms: broker default
      opt(vsn in 2..4, <<-1::signed-integer-64>>)::binary,
      array(for(topic <- topics, do: offset_commit_topic(topic, vsn, f)), f)::binary,
      tags(f)::binary
    >>
  end

  defp encode(req_offset_fetch(group: group_id, topics: topics), vsn) do
    f = vsn >= 6

    <<
      str(group_id, f)::binary,
      offset_fetch_topics(topics, f)::binary,
      # require_stable
      opt(vsn >= 7, <<0>>)::binary,
      tags(f)::binary
    >>
  end

  defp encode(req_join_group() = req, vsn) do
    req_join_group(
      group: group_id,
      timeout: timeout,
      rebalance_timeout: rebalance_timeout,
      member: member,
      group_instance_id: instance_id,
      proto_type: type,
      protocols: protocols,
      reason: reason
    ) = req

    f = vsn >= 6
    protocols_bin = array(for(p <- protocols, do: join_group_protocol(p, f)), f)

    <<
      str(group_id, f)::binary,
      timeout::signed-integer-32,
      opt(vsn >= 1, <<rebalance_timeout || timeout::signed-integer-32>>)::binary,
      str(member, f)::binary,
      opt(vsn >= 5, str(instance_id, f))::binary,
      str(type, f)::binary,
      protocols_bin::binary,
      opt(vsn >= 8, str(reason, f))::binary,
      tags(f)::binary
    >>
  end

  defp encode(req_sync_group() = req, vsn) do
    req_sync_group(
      group: group_id,
      generation: generation,
      member: member,
      group_instance_id: instance_id,
      proto_type: type,
      protocol: protocol,
      assignment: assignments
    ) = req

    f = vsn >= 4
    assignments_bin = array(for(a <- assignments, do: sync_group_assignment(a, f)), f)

    <<
      str(group_id, f)::binary,
      generation::signed-integer-32,
      str(member, f)::binary,
      opt(vsn >= 3, str(instance_id, f))::binary,
      opt(vsn >= 5, <<str(type, f)::binary, str(protocol, f)::binary>>)::binary,
      assignments_bin::binary,
      tags(f)::binary
    >>
  end

  defp encode(req_heartbeat() = req, vsn) do
    req_heartbeat(group: group_id, generation: generation, member: member, group_instance_id: id) =
      req

    f = vsn >= 4

    <<
      str(group_id, f)::binary,
      generation::signed-integer-32,
      str(member, f)::binary,
      opt(vsn >= 3, str(id, f))::binary,
      tags(f)::binary
    >>
  end

  defp encode(req_leave_group(group: group_id, member: member), vsn) when vsn < 3,
    do: <<string(group_id)::binary, string(member)::binary>>

  # v3+ leaves a list of members: the member itself, or those an admin removes
  defp encode(req_leave_group() = req, vsn) do
    req_leave_group(group: group_id, member: member, group_instance_id: id, reason: reason) = req
    f = vsn >= 4
    members = req_leave_group(req, :members) || [{member, id}]

    leaving =
      for {member, id} <- members,
          do:
            <<str(member, f)::binary, str(id, f)::binary, opt(vsn >= 5, str(reason, f))::binary,
              tags(f)::binary>>

    <<str(group_id, f)::binary, array(leaving, f)::binary, tags(f)::binary>>
  end

  # v4+: states_filter (empty: every group)
  defp encode(req_list_groups(states: states), vsn),
    do:
      <<opt(vsn >= 4, array(for(s <- states, do: cstring(s)), true))::binary,
        tags(vsn >= 3)::binary>>

  defp encode(req_describe_groups(groups: groups), vsn) do
    f = vsn >= 5

    <<
      array(for(g <- groups, do: str(g, f)), f)::binary,
      # include_authorized_operations
      opt(vsn >= 3, <<0>>)::binary,
      tags(f)::binary
    >>
  end

  defp encode(req_api_versions(), 0), do: <<>>

  defp encode(req_describe_configs(resources: resources), vsn) do
    f = vsn >= 4

    resources_bin =
      for {type, name, keys} <- resources do
        keys_bin =
          if keys == nil, do: null_array(f), else: array(for(k <- keys, do: str(k, f)), f)

        <<type::signed-integer-8, str(name, f)::binary, keys_bin::binary, tags(f)::binary>>
      end

    <<
      array(resources_bin, f)::binary,
      # include_synonyms, include_documentation
      opt(vsn >= 1, <<0>>)::binary,
      opt(vsn >= 3, <<0>>)::binary,
      tags(f)::binary
    >>
  end

  defp encode(req_incremental_alter_configs(resources: resources, validate_only: validate), vsn) do
    f = vsn >= 1

    resources_bin =
      for {type, name, configs} <- resources do
        configs_bin =
          for {config, op, value} <- configs,
              do:
                <<str(config, f)::binary, op::signed-integer-8, str(value, f)::binary,
                  tags(f)::binary>>

        <<type::signed-integer-8, str(name, f)::binary, array(configs_bin, f)::binary,
          tags(f)::binary>>
      end

    <<array(resources_bin, f)::binary, bool(validate)::binary, tags(f)::binary>>
  end

  defp encode(req_create_partitions() = req, vsn) do
    req_create_partitions(topics: topics, timeout: timeout, validate_only: validate) = req
    f = vsn >= 2

    # assignments: null, the controller places the new partitions
    topics_bin =
      for {name, count} <- topics,
          do:
            <<str(name, f)::binary, count::signed-integer-32, null_array(f)::binary,
              tags(f)::binary>>

    <<array(topics_bin, f)::binary, timeout::signed-integer-32, bool(validate)::binary,
      tags(f)::binary>>
  end

  defp encode(req_delete_records(topics: topics, timeout: timeout), vsn) do
    f = vsn >= 2

    topics_bin =
      for {name, partitions} <- topics do
        partitions_bin =
          for {p, offset} <- partitions,
              do: <<p::signed-integer-32, offset::signed-integer-64, tags(f)::binary>>

        <<str(name, f)::binary, array(partitions_bin, f)::binary, tags(f)::binary>>
      end

    <<array(topics_bin, f)::binary, timeout::signed-integer-32, tags(f)::binary>>
  end

  defp encode(req_delete_groups(groups: groups), vsn) do
    f = vsn >= 2
    <<array(for(g <- groups, do: str(g, f)), f)::binary, tags(f)::binary>>
  end

  defp encode(req_offset_delete(group: group, topics: topics), 0) do
    topics_bin =
      for {name, partitions} <- topics,
          do:
            <<string(name)::binary,
              array(for(p <- partitions, do: <<p::signed-integer-32>>))::binary>>

    <<string(group)::binary, array(topics_bin)::binary>>
  end

  defp encode(req_describe_acls(filter: filter), vsn),
    do: <<acl(filter, vsn >= 2)::binary, tags(vsn >= 2)::binary>>

  defp encode(req_create_acls(creations: creations), vsn) do
    f = vsn >= 2

    <<array(for(c <- creations, do: <<acl(c, f)::binary, tags(f)::binary>>), f)::binary,
      tags(f)::binary>>
  end

  defp encode(req_delete_acls(filters: filters), vsn) do
    f = vsn >= 2

    <<array(for(c <- filters, do: <<acl(c, f)::binary, tags(f)::binary>>), f)::binary,
      tags(f)::binary>>
  end

  defp encode(req_describe_log_dirs(topics: topics), vsn) do
    f = vsn >= 2
    <<topic_partitions(topics, f)::binary, tags(f)::binary>>
  end

  defp encode(req_elect_leaders(election_type: type, topics: topics, timeout: timeout), vsn) do
    f = vsn >= 2

    <<type::signed-integer-8, topic_partitions(topics, f)::binary, timeout::signed-integer-32,
      tags(f)::binary>>
  end

  defp encode(req_alter_partition_reassignments(topics: topics, timeout: timeout), 0) do
    topics_bin =
      for {name, partitions} <- topics do
        partitions_bin =
          for {p, replicas} <- partitions,
              do: <<p::signed-integer-32, int32_array(replicas, true)::binary, 0>>

        <<cstring(name)::binary, array(partitions_bin, true)::binary, 0>>
      end

    <<timeout::signed-integer-32, array(topics_bin, true)::binary, 0>>
  end

  defp encode(req_list_partition_reassignments(topics: topics, timeout: timeout), 0),
    do: <<timeout::signed-integer-32, topic_partitions(topics, true)::binary, 0>>

  defp encode(req_describe_client_quotas(components: components, strict: strict), vsn) do
    f = vsn >= 1

    components_bin =
      for {type, match_type, match} <- components,
          do:
            <<str(type, f)::binary, match_type::signed-integer-8, str(match, f)::binary,
              tags(f)::binary>>

    <<array(components_bin, f)::binary, bool(strict)::binary, tags(f)::binary>>
  end

  defp encode(req_alter_client_quotas(entries: entries, validate_only: validate), vsn) do
    f = vsn >= 1

    entries_bin =
      for {entity, ops} <- entries do
        entity_bin =
          for {type, name} <- entity,
              do: <<str(type, f)::binary, str(name, f)::binary, tags(f)::binary>>

        ops_bin =
          for {key, value, remove} <- ops,
              do: <<str(key, f)::binary, value::float-64, bool(remove)::binary, tags(f)::binary>>

        <<array(entity_bin, f)::binary, array(ops_bin, f)::binary, tags(f)::binary>>
      end

    <<array(entries_bin, f)::binary, bool(validate)::binary, tags(f)::binary>>
  end

  defp encode(req_sasl_handshake(mechanism: mechanism), _vsn), do: string(mechanism)

  defp encode(req_sasl_authenticate(auth_bytes: auth), vsn),
    do: <<bytes(auth, vsn >= 2)::binary, tags(vsn >= 2)::binary>>

  defp encode(req_init_producer_id() = req, vsn) do
    req_init_producer_id(
      transactional_id: transactional_id,
      transaction_timeout_ms: timeout,
      producer_id: producer_id,
      producer_epoch: producer_epoch
    ) = req

    f = vsn >= 2

    <<
      str(transactional_id, f)::binary,
      timeout::signed-integer-32,
      opt(vsn >= 3, <<producer_id::signed-integer-64, producer_epoch::signed-integer-16>>)::binary,
      tags(f)::binary
    >>
  end

  defp encode(req_create_topics(topics: topics, timeout: timeout), vsn) do
    f = vsn >= 5

    <<
      array(for(topic <- topics, do: create_topic(topic, f)), f)::binary,
      timeout::signed-integer-32,
      # validate_only
      0,
      tags(f)::binary
    >>
  end

  defp encode(req_delete_topics(topics: topics, timeout: timeout), vsn) when vsn < 6 do
    f = vsn >= 4

    <<array(for(t <- topics, do: str(t, f)), f)::binary, timeout::signed-integer-32,
      tags(f)::binary>>
  end

  # v6+: topics by name or id (always by name here)
  defp encode(req_delete_topics(topics: topics, timeout: timeout), _vsn) do
    topics_bin = array(for(t <- topics, do: <<cstring(t)::binary, uuid(true)::binary, 0>>), true)
    <<topics_bin::binary, timeout::signed-integer-32, 0>>
  end

  defp create_topic(req, f) do
    req_create_topic(
      topic: topic,
      num_partitions: num_partitions,
      replication_factor: replication_factor,
      configs: configs
    ) = req

    configs_bin =
      array(
        for({k, v} <- configs, do: <<str(k, f)::binary, str(v, f)::binary, tags(f)::binary>>),
        f
      )

    <<
      str(topic, f)::binary,
      num_partitions::signed-integer-32,
      replication_factor::signed-integer-16,
      # assignments
      array([], f)::binary,
      configs_bin::binary,
      tags(f)::binary
    >>
  end

  defp fetch_topic(req_fetch_topic(name: name, partitions: partitions), vsn, f) do
    partitions_bin = array(for(p <- partitions, do: fetch_partition(p, vsn, f)), f)
    <<str(name, f)::binary, partitions_bin::binary, tags(f)::binary>>
  end

  defp forgotten_topic({name, partitions}, f) do
    partitions_bin = array(for(p <- partitions, do: <<p::signed-integer-32>>), f)
    <<str(name, f)::binary, partitions_bin::binary, tags(f)::binary>>
  end

  defp fetch_partition(data, vsn, f) do
    req_fetch_partition(
      partition: partition,
      offset: offset,
      max_bytes: max_bytes,
      leader_epoch: epoch
    ) =
      data

    <<
      partition::signed-integer-32,
      opt(vsn >= 9, <<epoch::signed-integer-32>>)::binary,
      offset::signed-integer-64,
      # last_fetched_epoch: no truncation check
      opt(vsn >= 12, <<-1::signed-integer-32>>)::binary,
      # log_start_offset (only for followers)
      opt(vsn >= 5, <<-1::signed-integer-64>>)::binary,
      max_bytes::signed-integer-32,
      tags(f)::binary
    >>
  end

  defp offset_topic(req_offset_topic(name: name, partitions: partitions), vsn, f) do
    partitions_bin = array(for(p <- partitions, do: offset_partition(p, vsn, f)), f)
    <<str(name, f)::binary, partitions_bin::binary, tags(f)::binary>>
  end

  # time: :first (-2, earliest), :next (-1, latest) or a timestamp in ms
  defp offset_partition(
         req_offset_partition(partition: id, time: time, leader_epoch: epoch),
         vsn,
         f
       ) do
    time =
      case time do
        :first -> -2
        :next -> -1
        ts when is_integer(ts) -> ts
      end

    <<
      id::signed-integer-32,
      opt(vsn >= 4, <<epoch::signed-integer-32>>)::binary,
      time::signed-integer-64,
      tags(f)::binary
    >>
  end

  defp offset_commit_topic(req_offset_commit_topic(name: name, partitions: partitions), vsn, f) do
    partitions_bin = array(for(p <- partitions, do: offset_commit_partition(p, vsn, f)), f)
    <<str(name, f)::binary, partitions_bin::binary, tags(f)::binary>>
  end

  defp offset_commit_partition(req_offset_commit_partition() = req, vsn, f) do
    req_offset_commit_partition(partition: id, offset: offset, metadata: meta) = req

    <<
      id::signed-integer-32,
      offset::signed-integer-64,
      # committed_leader_epoch
      opt(vsn >= 6, <<-1::signed-integer-32>>)::binary,
      str(meta, f)::binary,
      tags(f)::binary
    >>
  end

  # nil: every partition the group committed (v2+)
  defp offset_fetch_topics(nil, f), do: null_array(f)

  defp offset_fetch_topics(topics, f),
    do: array(for(t <- topics, do: offset_fetch_topic(t, f)), f)

  defp offset_fetch_topic(req_offset_fetch_topic(name: name, partitions: partitions), f) do
    partitions_bin = array(for(p <- partitions, do: <<p::signed-integer-32>>), f)
    <<str(name, f)::binary, partitions_bin::binary, tags(f)::binary>>
  end

  defp join_group_protocol(req_join_group_protocol(name: name, metadata: meta), f),
    do: <<str(name, f)::binary, bytes(meta, f)::binary, tags(f)::binary>>

  # MemberAssignment is opaque bytes (ConsumerProtocolAssignment)
  defp sync_group_assignment(req_sync_group_assignment(member: id, assignment: assign), f)
       when is_binary(assign),
       do: <<str(id, f)::binary, bytes(assign, f)::binary, tags(f)::binary>>

  # Back-compat: structured assignment record
  defp sync_group_assignment(req_sync_group_assignment(member: id, assignment: assign), f),
    do:
      sync_group_assignment(
        req_sync_group_assignment(member: id, assignment: group_member_assignment(assign)),
        f
      )

  # An ACL binding or filter (v1+: pattern type)
  defp acl({type, name, pattern, principal, host, operation, permission}, f) do
    <<type::signed-integer-8, str(name, f)::binary, pattern::signed-integer-8,
      str(principal, f)::binary, str(host, f)::binary, operation::signed-integer-8,
      permission::signed-integer-8>>
  end

  # [{topic, [partition]}], or nil (null: every topic)
  defp topic_partitions(nil, f), do: null_array(f)

  defp topic_partitions(topics, f) do
    topics_bin =
      for {name, partitions} <- topics,
          do: <<str(name, f)::binary, int32_array(partitions, f)::binary, tags(f)::binary>>

    array(topics_bin, f)
  end

  defp int32_array(nil, f), do: null_array(f)
  defp int32_array(ints, f), do: array(for(i <- ints, do: <<i::signed-integer-32>>), f)

  ## ===================================================================
  ## Low level
  ## ===================================================================

  # Classic (f = false) and compact (f = true, KIP-482) encodings

  defp str(bin, false), do: string(bin)
  defp str(bin, true), do: cstring(bin)

  defp bytes(bin, false), do: bytes(bin)
  defp bytes(bin, true), do: cbytes(bin)

  defp array(list, false), do: array(list)

  defp array(list, true),
    do: <<uvarint(length(list) + 1)::binary, IO.iodata_to_binary(list)::binary>>

  defp null_array(false), do: <<-1::signed-integer-32>>
  defp null_array(true), do: <<0>>

  # Empty tagged fields
  defp tags(false), do: <<>>
  defp tags(true), do: <<0>>

  defp bool(true), do: <<1>>
  defp bool(false), do: <<0>>

  # A field present only from some version on
  defp opt(true, bin), do: bin
  defp opt(false, _bin), do: <<>>

  # Topic ids are not used yet: the zero uuid
  defp uuid(true), do: <<0::128>>
  defp uuid(false), do: <<>>

  defp string(nil), do: <<-1::signed-integer-16>>
  defp string(bin), do: <<byte_size(bin)::signed-integer-16, bin::binary>>

  defp bytes(nil), do: <<-1::signed-integer-32>>
  defp bytes(bin), do: <<byte_size(bin)::signed-integer-32, bin::binary>>

  # Compact lengths are unsigned varints of length + 1 (0 is null)
  defp cstring(nil), do: <<0>>
  defp cstring(bin), do: <<uvarint(byte_size(bin) + 1)::binary, bin::binary>>

  defp cbytes(nil), do: <<0>>
  defp cbytes(bin), do: <<uvarint(byte_size(bin) + 1)::binary, bin::binary>>

  defp array([]), do: <<0::signed-integer-32>>
  defp array(list), do: <<length(list)::signed-integer-32, IO.iodata_to_binary(list)::binary>>

  ## ===================================================================
  ## Produce (v3+, v2 record batches)
  ## ===================================================================

  # Grada.Producer encodes each record as it arrives, so a batch is a list of
  # encoded records and its bytes are only copied into the socket.

  @doc false
  # One v2 record as {iodata, byte size}. The common record (no key, no
  # headers, small timestamp delta, every varint in one or two bytes) gets
  # its header in one binary, each varint an integer of 8 or 16 bits.
  def record(offset_delta, timestamp_delta, nil, value, [])
      when is_binary(value) and timestamp_delta >= 0 and timestamp_delta < 64 and
             offset_delta < 0x2000 and byte_size(value) < 0x1FF0 do
    value_size = byte_size(value)
    size = 4 + zz_bytes(offset_delta) + zz_bytes(value_size) + value_size

    {[
       <<zz(size)::size(zz_bits(size)), 0, timestamp_delta * 2,
         zz(offset_delta)::size(zz_bits(offset_delta)), 1,
         zz(value_size)::size(zz_bits(value_size))>>,
       value,
       <<0>>
     ], zz_bytes(size) + size}
  end

  def record(offset_delta, timestamp_delta, nil, value, [])
      when is_binary(value) and timestamp_delta >= 0 and timestamp_delta < 64 do
    value_size = byte_size(value)
    value_varint = varint(value_size)
    # a batch of small records passes 64 (two varint bytes) early
    offset_varint = if offset_delta < 64, do: <<offset_delta * 2>>, else: varint(offset_delta)
    # attributes, deltas, null key (-1); value; no headers
    size = 4 + byte_size(offset_varint) + byte_size(value_varint) + value_size
    size_varint = varint(size)

    {[
       <<size_varint::binary, 0, timestamp_delta * 2, offset_varint::binary, 1,
         value_varint::binary>>,
       value,
       <<0>>
     ], byte_size(size_varint) + size}
  end

  def record(offset_delta, timestamp_delta, key, value, headers) do
    body = [
      <<0::signed-integer-8>>,
      varint(timestamp_delta),
      varint(offset_delta),
      varint_bytes(key),
      varint_bytes(value),
      varint(length(headers)) | record_headers(headers)
    ]

    size = :erlang.iolist_size(body)
    size_varint = varint(size)
    {[size_varint | body], byte_size(size_varint) + size}
  end

  defp record_headers([]), do: []

  defp record_headers([{key, value} | rest]),
    do: [varint(byte_size(key)), key, varint_bytes(value) | record_headers(rest)]

  @doc false
  # v2 record batch around encoded records (in offset order). Idempotent
  # producers pass their producer id, epoch and base sequence; others -1.
  def record_batch(records, count, first_ts, max_ts, codec, level, producer, base_sequence) do
    {producer_id, producer_epoch} = producer

    crc_body = [
      <<
        # attributes (bits 0-2: compression codec)
        Grada.Compression.codec_id(codec)::signed-integer-16,
        # last_offset_delta
        count - 1::signed-integer-32,
        first_ts::signed-integer-64,
        max_ts::signed-integer-64,
        producer_id::signed-integer-64,
        producer_epoch::signed-integer-16,
        base_sequence::signed-integer-32,
        count::signed-integer-32
      >>
      | compress!(codec, records, level)
    ]

    # partition_leader_epoch + magic + crc + crc_body
    size = 9 + :erlang.iolist_size(crc_body)

    header = <<
      # base_offset
      0::signed-integer-64,
      size::signed-integer-32,
      # partition_leader_epoch
      -1::signed-integer-32,
      # magic
      2::signed-integer-8,
      crc32cer(crc_body)::unsigned-integer-32
    >>

    [header | crc_body]
  end

  @doc false
  # Produce body for [{topic, [{partition, batch}]}] (Grada.Sender): v3-v8
  # share a layout, v9+ is flexible
  def produce_request(vsn, acks, timeout, topics) when vsn < 9 do
    [
      <<
        # transactional_id (null)
        -1::signed-integer-16,
        acks::signed-integer-16,
        timeout::signed-integer-32,
        length(topics)::signed-integer-32
      >>
      | for {topic, partitions} <- topics do
          [
            string(topic),
            <<length(partitions)::signed-integer-32>> | produce_partitions(partitions)
          ]
        end
    ]
  end

  def produce_request(_vsn, acks, timeout, topics) do
    [
      # transactional_id (null)
      <<0, acks::signed-integer-16, timeout::signed-integer-32>>,
      uvarint(length(topics) + 1),
      for {topic, partitions} <- topics do
        [
          cstring(topic),
          uvarint(length(partitions) + 1),
          for {partition, batch} <- partitions do
            # partition tagged fields
            [<<partition::signed-integer-32>>, uvarint(byte_size(batch) + 1), batch, <<0>>]
          end,
          # topic tagged fields
          <<0>>
        ]
      end,
      <<0>>
    ]
  end

  defp produce_partitions(partitions) do
    for {partition, batch} <- partitions,
        do: [<<partition::signed-integer-32, byte_size(batch)::signed-integer-32>>, batch]
  end

  # nil is a null key/value (length -1)
  defp varint_bytes(nil), do: varint(-1)
  defp varint_bytes(bin), do: [varint(byte_size(bin)), bin]

  # Compression is validated at service start (Grada.Config), so a failure
  # here is unexpected
  defp compress!(:none, data, _level), do: data

  defp compress!(codec, data, level) do
    case Grada.Compression.compress(codec, data, level: level) do
      {:ok, bin} -> bin
      {:error, reason} -> raise "Grada compression failed: #{inspect(reason)}"
    end
  end

  # A zigzag varint of 0 <= n < 0x2000 as an integer of zz_bits(n) bits
  @compile {:inline, zz: 1, zz_bits: 1, zz_bytes: 1}
  defp zz(n) when n < 64, do: n * 2
  defp zz(n), do: bor(bsl(bor(band(n * 2, 0x7F), 0x80), 8), bsr(n * 2, 7))
  defp zz_bits(n) when n < 64, do: 8
  defp zz_bits(_n), do: 16
  defp zz_bytes(n) when n < 64, do: 1
  defp zz_bytes(_n), do: 2

  @doc false
  # Zigzag varint (signed 64-bit): 2n for n >= 0, -2n - 1 for n < 0
  def varint(int) when int >= 0, do: uvarint(int * 2)
  def varint(int), do: uvarint(-int * 2 - 1)

  # 7 bits per byte, low first; record fields mostly fit in one or two bytes
  @doc false
  def uvarint(i) when i < 0x80, do: <<i>>
  def uvarint(i) when i < 0x4000, do: <<bor(band(i, 0x7F), 0x80), bsr(i, 7)>>

  def uvarint(i) when i < 0x200000,
    do: <<bor(band(i, 0x7F), 0x80), bor(band(bsr(i, 7), 0x7F), 0x80), bsr(i, 14)>>

  def uvarint(i), do: <<bor(band(i, 0x7F), 0x80), uvarint(bsr(i, 7))::binary>>

  defp topic(req_topic(name: name, partitions: partitions)) do
    name_bin = string(name)
    part_list = for part <- partitions, do: <<part::signed-integer-32>>
    parts_bin = array(part_list)
    <<name_bin::binary, parts_bin::binary>>
  end

  defp group_member_assignment(req_group_member_assignment() = req) do
    req_group_member_assignment(
      version: ver,
      partitions: partitions,
      user_data: user
    ) = req

    partitions_array = for part <- partitions, do: topic(part)
    partitions_bin = array(partitions_array)
    user_bin = bytes(user)
    <<ver::signed-integer-16, partitions_bin::binary, user_bin::binary>>
  end
end

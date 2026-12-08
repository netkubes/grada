# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Requests do
  # Kafka request records, API keys, supported version ranges, and CRC32-C,
  # for Grada's own modules (hidden from the docs: a record's two macros
  # cannot both be hidden one by one).
  #
  # Modules import this module to build typed request tuples such as
  # req_fetch/1 and req_metadata/1. supported_api_vsns/1 drives version
  # negotiation in Grada.Service.
  #
  # crc32c/1 uses the optional crc32cer NIF when available, otherwise a
  # pure-Elixir Castagnoli implementation for v2 record batches.
  #
  # See the Kafka Protocol guide.
  @moduledoc false
  require Record
  import Bitwise

  # Supported versions for APIs, negotiated with the broker's ApiVersions
  # (Grada.Service). Kafka 4.0 removed Produce v0-2, Fetch v0-3, ListOffsets
  # v0, OffsetCommit v0-1, OffsetFetch v0, CreateTopics v0-1 and DeleteTopics
  # v0 (KIP-896). Produce v12+ (KIP-890), Fetch v13+ (topic ids) and
  # ListOffsets v8+ are not used yet.
  def supported_api_vsns(:PRODUCE), do: {3, 11}
  def supported_api_vsns(:FETCH), do: {4, 12}
  def supported_api_vsns(:LIST_OFFSETS), do: {1, 7}
  def supported_api_vsns(:METADATA), do: {0, 12}
  # v0 commits/fetches offsets in ZooKeeper, which KRaft brokers reject with
  # UNSUPPORTED_VERSION: committed offsets need OffsetCommit v2+ / OffsetFetch v1+
  def supported_api_vsns(:OFFSET_COMMIT), do: {2, 8}
  def supported_api_vsns(:OFFSET_FETCH), do: {1, 7}
  def supported_api_vsns(:FIND_COORDINATOR), do: {0, 4}
  def supported_api_vsns(:JOIN_GROUP), do: {0, 9}
  def supported_api_vsns(:HEARTBEAT), do: {0, 4}
  def supported_api_vsns(:LEAVE_GROUP), do: {0, 5}
  def supported_api_vsns(:SYNC_GROUP), do: {0, 5}
  def supported_api_vsns(:DESCRIBE_GROUPS), do: {0, 6}
  def supported_api_vsns(:LIST_GROUPS), do: {0, 4}
  def supported_api_vsns(:CREATE_TOPICS), do: {2, 7}
  def supported_api_vsns(:DELETE_TOPICS), do: {1, 6}
  def supported_api_vsns(:INIT_PRODUCER_ID), do: {0, 4}
  # Admin (Grada.Admin); Kafka 4.0 removed DescribeConfigs v0
  def supported_api_vsns(:DESCRIBE_CONFIGS), do: {1, 4}
  def supported_api_vsns(:INCREMENTAL_ALTER_CONFIGS), do: {0, 1}
  def supported_api_vsns(:CREATE_PARTITIONS), do: {0, 3}
  def supported_api_vsns(:DELETE_RECORDS), do: {0, 2}
  def supported_api_vsns(:DELETE_GROUPS), do: {0, 2}
  def supported_api_vsns(:OFFSET_DELETE), do: {0, 0}
  # Kafka 4.0 removed v0 of the ACL APIs and DescribeLogDirs; ElectLeaders v0
  # has no election type
  def supported_api_vsns(:DESCRIBE_ACLS), do: {1, 3}
  def supported_api_vsns(:CREATE_ACLS), do: {1, 3}
  def supported_api_vsns(:DELETE_ACLS), do: {1, 3}
  def supported_api_vsns(:DESCRIBE_LOG_DIRS), do: {1, 4}
  def supported_api_vsns(:ELECT_LEADERS), do: {1, 2}
  def supported_api_vsns(:ALTER_PARTITION_REASSIGNMENTS), do: {0, 0}
  def supported_api_vsns(:LIST_PARTITION_REASSIGNMENTS), do: {0, 0}
  def supported_api_vsns(:DESCRIBE_CLIENT_QUOTAS), do: {0, 1}
  def supported_api_vsns(:ALTER_CLIENT_QUOTAS), do: {0, 1}
  # SASL runs before ApiVersions, on each new connection (Grada.Sasl)
  def supported_api_vsns(:SASL_HANDSHAKE), do: {0, 1}
  def supported_api_vsns(:SASL_AUTHENTICATE), do: {0, 2}
  def supported_api_vsns(_), do: {0, 0}

  # First flexible version of each API (KIP-482): compact strings, arrays and
  # bytes, tagged fields, request header v2 and response header v1
  @flexible %{
    0 => 9,
    1 => 12,
    2 => 6,
    3 => 9,
    8 => 8,
    9 => 6,
    10 => 3,
    11 => 6,
    12 => 4,
    13 => 4,
    14 => 4,
    15 => 5,
    16 => 3,
    18 => 3,
    19 => 5,
    20 => 4,
    21 => 2,
    22 => 2,
    29 => 2,
    30 => 2,
    31 => 2,
    32 => 4,
    35 => 2,
    36 => 2,
    37 => 2,
    42 => 2,
    43 => 2,
    44 => 1,
    45 => 0,
    46 => 0,
    48 => 1,
    49 => 1
  }

  for {api_key, vsn} <- @flexible do
    def flexible?(unquote(api_key), vsn), do: vsn >= unquote(vsn)
  end

  def flexible?(_api_key, _vsn), do: false

  @doc "isolation_level on the wire"
  def isolation_level(:read_committed), do: 1
  def isolation_level(:read_uncommitted), do: 0

  def api_key(:PRODUCE), do: 0
  def api_key(:FETCH), do: 1
  def api_key(:LIST_OFFSETS), do: 2
  def api_key(:METADATA), do: 3
  def api_key(:LEADER_AND_ISR), do: 4
  def api_key(:STOP_REPLICA), do: 5
  def api_key(:UPDATE_METADATA), do: 6
  def api_key(:CONTROLLED_SHUTDOWN), do: 7
  def api_key(:OFFSET_COMMIT), do: 8
  def api_key(:OFFSET_FETCH), do: 9
  def api_key(:FIND_COORDINATOR), do: 10
  def api_key(:JOIN_GROUP), do: 11
  def api_key(:HEARTBEAT), do: 12
  def api_key(:LEAVE_GROUP), do: 13
  def api_key(:SYNC_GROUP), do: 14
  def api_key(:DESCRIBE_GROUPS), do: 15
  def api_key(:LIST_GROUPS), do: 16
  def api_key(:SASL_HANDSHAKE), do: 17
  def api_key(:API_VERSIONS), do: 18
  def api_key(:CREATE_TOPICS), do: 19
  def api_key(:DELETE_TOPICS), do: 20
  def api_key(:DELETE_RECORDS), do: 21
  def api_key(:INIT_PRODUCER_ID), do: 22
  def api_key(:OFFSET_FOR_LEADER_EPOCH), do: 23
  def api_key(:ADD_PARTITIONS_TO_TXN), do: 24
  def api_key(:ADD_OFFSETS_TO_TXN), do: 25
  def api_key(:END_TXN), do: 26
  def api_key(:WRITE_TXN_MARKERS), do: 27
  def api_key(:TXN_OFFSET_COMMIT), do: 28
  def api_key(:DESCRIBE_ACLS), do: 29
  def api_key(:CREATE_ACLS), do: 30
  def api_key(:DELETE_ACLS), do: 31
  def api_key(:DESCRIBE_CONFIGS), do: 32
  def api_key(:ALTER_CONFIGS), do: 33
  def api_key(:ALTER_REPLICA_LOG_DIRS), do: 34
  def api_key(:DESCRIBE_LOG_DIRS), do: 35
  def api_key(:SASL_AUTHENTICATE), do: 36
  def api_key(:CREATE_PARTITIONS), do: 37
  def api_key(:CREATE_DELEGATION_TOKEN), do: 38
  def api_key(:RENEW_DELEGATION_TOKEN), do: 39
  def api_key(:EXPIRE_DELEGATION_TOKEN), do: 40
  def api_key(:DESCRIBE_DELEGATION_TOKEN), do: 41
  def api_key(:DELETE_GROUPS), do: 42
  def api_key(:ELECT_LEADERS), do: 43
  def api_key(:INCREMENTAL_ALTER_CONFIGS), do: 44
  def api_key(:ALTER_PARTITION_REASSIGNMENTS), do: 45
  def api_key(:LIST_PARTITION_REASSIGNMENTS), do: 46
  def api_key(:OFFSET_DELETE), do: 47
  def api_key(:DESCRIBE_CLIENT_QUOTAS), do: 48
  def api_key(:ALTER_CLIENT_QUOTAS), do: 49

  def api_name(0), do: :PRODUCE
  def api_name(1), do: :FETCH
  def api_name(2), do: :LIST_OFFSETS
  def api_name(3), do: :METADATA
  def api_name(4), do: :LEADER_AND_ISR
  def api_name(5), do: :STOP_REPLICA
  def api_name(6), do: :UPDATE_METADATA
  def api_name(7), do: :CONTROLLED_SHUTDOWN
  def api_name(8), do: :OFFSET_COMMIT
  def api_name(9), do: :OFFSET_FETCH
  def api_name(10), do: :FIND_COORDINATOR
  def api_name(11), do: :JOIN_GROUP
  def api_name(12), do: :HEARTBEAT
  def api_name(13), do: :LEAVE_GROUP
  def api_name(14), do: :SYNC_GROUP
  def api_name(15), do: :DESCRIBE_GROUPS
  def api_name(16), do: :LIST_GROUPS
  def api_name(17), do: :SASL_HANDSHAKE
  def api_name(18), do: :API_VERSIONS
  def api_name(19), do: :CREATE_TOPICS
  def api_name(20), do: :DELETE_TOPICS
  def api_name(21), do: :DELETE_RECORDS
  def api_name(22), do: :INIT_PRODUCER_ID
  def api_name(23), do: :OFFSET_FOR_LEADER_EPOCH
  def api_name(24), do: :ADD_PARTITIONS_TO_TXN
  def api_name(25), do: :ADD_OFFSETS_TO_TXN
  def api_name(26), do: :END_TXN
  def api_name(27), do: :WRITE_TXN_MARKERS
  def api_name(28), do: :TXN_OFFSET_COMMIT
  def api_name(29), do: :DESCRIBE_ACLS
  def api_name(30), do: :CREATE_ACLS
  def api_name(31), do: :DELETE_ACLS
  def api_name(32), do: :DESCRIBE_CONFIGS
  def api_name(33), do: :ALTER_CONFIGS
  def api_name(34), do: :ALTER_REPLICA_LOG_DIRS
  def api_name(35), do: :DESCRIBE_LOG_DIRS
  def api_name(36), do: :SASL_AUTHENTICATE
  def api_name(37), do: :CREATE_PARTITIONS
  def api_name(38), do: :CREATE_DELEGATION_TOKEN
  def api_name(39), do: :RENEW_DELEGATION_TOKEN
  def api_name(40), do: :EXPIRE_DELEGATION_TOKEN
  def api_name(41), do: :DESCRIBE_DELEGATION_TOKEN
  def api_name(42), do: :DELETE_GROUPS
  def api_name(43), do: :ELECT_LEADERS
  def api_name(44), do: :INCREMENTAL_ALTER_CONFIGS
  def api_name(45), do: :ALTER_PARTITION_REASSIGNMENTS
  def api_name(46), do: :LIST_PARTITION_REASSIGNMENTS
  def api_name(47), do: :OFFSET_DELETE
  def api_name(48), do: :DESCRIBE_CLIENT_QUOTAS
  def api_name(49), do: :ALTER_CLIENT_QUOTAS
  def api_name(_other), do: :UNKNOWN

  # Message attributes; compression is set per batch (see Grada.Compression)
  @no_compression 0

  Record.defrecord(
    :req_message,
    attributes: @no_compression,
    key: "",
    value: "",
    offset: 0,
    timestamp: -1,
    headers: []
  )

  Record.defrecord(:req_metadata, topics: [])

  ## Produce: request bodies are built by Grada.Producer (Grada.Encode.produce_request/4)

  Record.defrecord(:req_topic, name: "", partitions: [])

  # producer_id / producer_epoch (v3+) bump the epoch of an existing producer
  # id (KIP-360); -1 asks for a new one
  Record.defrecord(:req_init_producer_id,
    transactional_id: nil,
    transaction_timeout_ms: -1,
    producer_id: -1,
    producer_epoch: -1
  )

  ## Fetch

  # leader_epoch (v9+) lets the broker reject a fetch based on stale metadata
  # (KIP-320); -1 skips the check
  Record.defrecord(:req_fetch_partition, partition: 0, offset: 0, max_bytes: 0, leader_epoch: -1)

  Record.defrecord(:req_fetch_topic, name: "", partitions: [])

  # isolation_level: 0 read_uncommitted, 1 read_committed
  Record.defrecord(
    :req_fetch,
    # msecs
    max_wait_time: 100,
    min_bytes: 32768,
    topics: [],

    # from v3
    max_bytes: 1 * 1024 * 1024,
    isolation_level: 1,
    # from v7 (KIP-227): session 0 and epoch -1 is a full fetch with no
    # session; forgotten is [{topic, [partition]}] leaving the session
    session_id: 0,
    session_epoch: -1,
    forgotten: []
  )

  ## Offset

  Record.defrecord(
    :req_offset_partition,
    partition: 0,
    #  first | last,
    time: :first,
    max_num: 1,
    leader_epoch: -1
  )

  Record.defrecord(:req_offset_topic, name: "", partitions: [])

  Record.defrecord(:req_offset, topics: [], isolation_level: 1)

  ## Coordinator request

  Record.defrecord(:req_group_coordinator, group: "")

  ## Offset Commit

  Record.defrecord(:req_offset_commit_partition, partition: 0, offset: 0, metadata: "")

  Record.defrecord(:req_offset_commit_topic, name: "", partitions: [])

  # generation -1 / member "" commit outside an active generation (assigned
  # partitions); group members pass their generation and member id
  Record.defrecord(:req_offset_commit,
    group: "",
    generation: -1,
    member: "",
    group_instance_id: nil,
    topics: []
  )

  ## Offset Fetch

  Record.defrecord(:req_offset_fetch_topic, name: "", partitions: [])

  Record.defrecord(:req_offset_fetch, group: "", topics: [])

  ## ListGroups Request
  # states (v4+): only the groups in these states (empty: every group)
  Record.defrecord(:req_list_groups, states: [])

  ## Describe Groups Request
  Record.defrecord(:req_describe_groups, groups: [])

  ## Join group

  Record.defrecord(:req_join_group_protocol, name: "", metadata: "")

  # timeout is the session timeout; rebalance_timeout (v1+) defaults to it
  Record.defrecord(
    :req_join_group,
    group: "",
    timeout: 0,
    rebalance_timeout: nil,
    member: "",
    group_instance_id: nil,
    proto_type: "",
    protocols: [],
    reason: nil
  )

  Record.defrecord(
    :req_group_member_assignment,
    version: 0,
    partitions: [],
    user_data: ""
  )

  Record.defrecord(:req_sync_group_assignment, member: "", assignment: [])

  Record.defrecord(
    :req_sync_group,
    group: "",
    generation: 0,
    member: "",
    group_instance_id: nil,
    proto_type: nil,
    protocol: nil,
    assignment: []
  )

  ## Heartbeat Request

  Record.defrecord(:req_heartbeat, group: "", generation: 0, member: "", group_instance_id: nil)

  ## Leave Group Request
  # members (v3+): [{member_id, group_instance_id}] leaving, when an admin
  # removes them; nil for the member itself
  Record.defrecord(:req_leave_group,
    group: "",
    member: "",
    group_instance_id: nil,
    reason: nil,
    members: nil
  )

  ## API Versions
  Record.defrecord(:req_api_versions, [])

  ## Admin (Grada.Admin)

  # resources: [{resource_type, name, config names | nil}]
  Record.defrecord(:req_describe_configs, resources: [])

  # resources: [{resource_type, name, [{config, operation, value}]}]
  Record.defrecord(:req_incremental_alter_configs, resources: [], validate_only: false)

  # topics: [{name, total partition count}]
  Record.defrecord(:req_create_partitions, topics: [], timeout: 30_000, validate_only: false)

  # topics: [{name, [{partition, offset}]}]
  Record.defrecord(:req_delete_records, topics: [], timeout: 30_000)

  Record.defrecord(:req_delete_groups, groups: [])

  # topics: [{name, [partition]}]
  Record.defrecord(:req_offset_delete, group: "", topics: [])

  # filter: {resource_type, name, pattern_type, principal, host, operation,
  # permission_type}, as integers (Grada.Admin), nil strings matching any
  Record.defrecord(:req_describe_acls, filter: nil)
  # creations: [binding], the same tuple
  Record.defrecord(:req_create_acls, creations: [])
  Record.defrecord(:req_delete_acls, filters: [])

  # topics: [{name, [partition]}], or nil for every partition
  Record.defrecord(:req_describe_log_dirs, topics: nil)

  # election_type: 0 preferred, 1 unclean; topics as above
  Record.defrecord(:req_elect_leaders, election_type: 0, topics: nil, timeout: 60_000)

  # topics: [{name, [{partition, [replica] | nil}]}] (nil cancels)
  Record.defrecord(:req_alter_partition_reassignments, topics: [], timeout: 60_000)

  # topics: [{name, [partition]}], or nil for every reassignment
  Record.defrecord(:req_list_partition_reassignments, topics: nil, timeout: 60_000)

  # components: [{entity_type, match_type, match}]
  Record.defrecord(:req_describe_client_quotas, components: [], strict: false)

  # entries: [{[{entity_type, name}], [{key, value, remove?}]}]
  Record.defrecord(:req_alter_client_quotas, entries: [], validate_only: false)

  ## SASL
  Record.defrecord(:req_sasl_handshake, mechanism: "")
  Record.defrecord(:req_sasl_authenticate, auth_bytes: "")

  ## Create topics
  Record.defrecord(:req_create_topics, topics: [], timeout: 5000)

  # configs: [{name, value}]
  Record.defrecord(
    :req_create_topic,
    topic: "",
    num_partitions: -1,
    replication_factor: -1,
    configs: []
  )

  ## Delete topics
  Record.defrecord(:req_delete_topics, topics: [], timeout: 5000)

  def crc32cer(data) do
    case Grada.Application.has_crc32cer() do
      true ->
        apply(:crc32cer, :nif, [data])

      false ->
        crc32c(IO.iodata_to_binary(data))
    end
  end

  # CRC calculation from https://gist.github.com/tomciopp/2d174f3960b6386e86167268b1a9875d
  # but 200x faster

  def crc32c(data), do: crc32c(data, 0xFFFFFFFF)
  defp crc32c(<<>>, acc), do: bxor(acc, 0xFFFFFFFF)

  defp crc32c(<<current::size(8), data::binary>>, acc) do
    index =
      acc
      |> bxor(current)
      |> band(0xFF)

    crc32c(data, bxor(bsr(acc, 8), crc32c_lookup(index)))
  end

  defp crc32c_lookup(0), do: 0x00000000
  defp crc32c_lookup(1), do: 0xF26B8303
  defp crc32c_lookup(2), do: 0xE13B70F7
  defp crc32c_lookup(3), do: 0x1350F3F4
  defp crc32c_lookup(4), do: 0xC79A971F
  defp crc32c_lookup(5), do: 0x35F1141C
  defp crc32c_lookup(6), do: 0x26A1E7E8
  defp crc32c_lookup(7), do: 0xD4CA64EB
  defp crc32c_lookup(8), do: 0x8AD958CF
  defp crc32c_lookup(9), do: 0x78B2DBCC
  defp crc32c_lookup(10), do: 0x6BE22838
  defp crc32c_lookup(11), do: 0x9989AB3B
  defp crc32c_lookup(12), do: 0x4D43CFD0
  defp crc32c_lookup(13), do: 0xBF284CD3
  defp crc32c_lookup(14), do: 0xAC78BF27
  defp crc32c_lookup(15), do: 0x5E133C24
  defp crc32c_lookup(16), do: 0x105EC76F
  defp crc32c_lookup(17), do: 0xE235446C
  defp crc32c_lookup(18), do: 0xF165B798
  defp crc32c_lookup(19), do: 0x030E349B
  defp crc32c_lookup(20), do: 0xD7C45070
  defp crc32c_lookup(21), do: 0x25AFD373
  defp crc32c_lookup(22), do: 0x36FF2087
  defp crc32c_lookup(23), do: 0xC494A384
  defp crc32c_lookup(24), do: 0x9A879FA0
  defp crc32c_lookup(25), do: 0x68EC1CA3
  defp crc32c_lookup(26), do: 0x7BBCEF57
  defp crc32c_lookup(27), do: 0x89D76C54
  defp crc32c_lookup(28), do: 0x5D1D08BF
  defp crc32c_lookup(29), do: 0xAF768BBC
  defp crc32c_lookup(30), do: 0xBC267848
  defp crc32c_lookup(31), do: 0x4E4DFB4B
  defp crc32c_lookup(32), do: 0x20BD8EDE
  defp crc32c_lookup(33), do: 0xD2D60DDD
  defp crc32c_lookup(34), do: 0xC186FE29
  defp crc32c_lookup(35), do: 0x33ED7D2A
  defp crc32c_lookup(36), do: 0xE72719C1
  defp crc32c_lookup(37), do: 0x154C9AC2
  defp crc32c_lookup(38), do: 0x061C6936
  defp crc32c_lookup(39), do: 0xF477EA35
  defp crc32c_lookup(40), do: 0xAA64D611
  defp crc32c_lookup(41), do: 0x580F5512
  defp crc32c_lookup(42), do: 0x4B5FA6E6
  defp crc32c_lookup(43), do: 0xB93425E5
  defp crc32c_lookup(44), do: 0x6DFE410E
  defp crc32c_lookup(45), do: 0x9F95C20D
  defp crc32c_lookup(46), do: 0x8CC531F9
  defp crc32c_lookup(47), do: 0x7EAEB2FA
  defp crc32c_lookup(48), do: 0x30E349B1
  defp crc32c_lookup(49), do: 0xC288CAB2
  defp crc32c_lookup(50), do: 0xD1D83946
  defp crc32c_lookup(51), do: 0x23B3BA45
  defp crc32c_lookup(52), do: 0xF779DEAE
  defp crc32c_lookup(53), do: 0x05125DAD
  defp crc32c_lookup(54), do: 0x1642AE59
  defp crc32c_lookup(55), do: 0xE4292D5A
  defp crc32c_lookup(56), do: 0xBA3A117E
  defp crc32c_lookup(57), do: 0x4851927D
  defp crc32c_lookup(58), do: 0x5B016189
  defp crc32c_lookup(59), do: 0xA96AE28A
  defp crc32c_lookup(60), do: 0x7DA08661
  defp crc32c_lookup(61), do: 0x8FCB0562
  defp crc32c_lookup(62), do: 0x9C9BF696
  defp crc32c_lookup(63), do: 0x6EF07595
  defp crc32c_lookup(64), do: 0x417B1DBC
  defp crc32c_lookup(65), do: 0xB3109EBF
  defp crc32c_lookup(66), do: 0xA0406D4B
  defp crc32c_lookup(67), do: 0x522BEE48
  defp crc32c_lookup(68), do: 0x86E18AA3
  defp crc32c_lookup(69), do: 0x748A09A0
  defp crc32c_lookup(70), do: 0x67DAFA54
  defp crc32c_lookup(71), do: 0x95B17957
  defp crc32c_lookup(72), do: 0xCBA24573
  defp crc32c_lookup(73), do: 0x39C9C670
  defp crc32c_lookup(74), do: 0x2A993584
  defp crc32c_lookup(75), do: 0xD8F2B687
  defp crc32c_lookup(76), do: 0x0C38D26C
  defp crc32c_lookup(77), do: 0xFE53516F
  defp crc32c_lookup(78), do: 0xED03A29B
  defp crc32c_lookup(79), do: 0x1F682198
  defp crc32c_lookup(80), do: 0x5125DAD3
  defp crc32c_lookup(81), do: 0xA34E59D0
  defp crc32c_lookup(82), do: 0xB01EAA24
  defp crc32c_lookup(83), do: 0x42752927
  defp crc32c_lookup(84), do: 0x96BF4DCC
  defp crc32c_lookup(85), do: 0x64D4CECF
  defp crc32c_lookup(86), do: 0x77843D3B
  defp crc32c_lookup(87), do: 0x85EFBE38
  defp crc32c_lookup(88), do: 0xDBFC821C
  defp crc32c_lookup(89), do: 0x2997011F
  defp crc32c_lookup(90), do: 0x3AC7F2EB
  defp crc32c_lookup(91), do: 0xC8AC71E8
  defp crc32c_lookup(92), do: 0x1C661503
  defp crc32c_lookup(93), do: 0xEE0D9600
  defp crc32c_lookup(94), do: 0xFD5D65F4
  defp crc32c_lookup(95), do: 0x0F36E6F7
  defp crc32c_lookup(96), do: 0x61C69362
  defp crc32c_lookup(97), do: 0x93AD1061
  defp crc32c_lookup(98), do: 0x80FDE395
  defp crc32c_lookup(99), do: 0x72966096
  defp crc32c_lookup(100), do: 0xA65C047D
  defp crc32c_lookup(101), do: 0x5437877E
  defp crc32c_lookup(102), do: 0x4767748A
  defp crc32c_lookup(103), do: 0xB50CF789
  defp crc32c_lookup(104), do: 0xEB1FCBAD
  defp crc32c_lookup(105), do: 0x197448AE
  defp crc32c_lookup(106), do: 0x0A24BB5A
  defp crc32c_lookup(107), do: 0xF84F3859
  defp crc32c_lookup(108), do: 0x2C855CB2
  defp crc32c_lookup(109), do: 0xDEEEDFB1
  defp crc32c_lookup(110), do: 0xCDBE2C45
  defp crc32c_lookup(111), do: 0x3FD5AF46
  defp crc32c_lookup(112), do: 0x7198540D
  defp crc32c_lookup(113), do: 0x83F3D70E
  defp crc32c_lookup(114), do: 0x90A324FA
  defp crc32c_lookup(115), do: 0x62C8A7F9
  defp crc32c_lookup(116), do: 0xB602C312
  defp crc32c_lookup(117), do: 0x44694011
  defp crc32c_lookup(118), do: 0x5739B3E5
  defp crc32c_lookup(119), do: 0xA55230E6
  defp crc32c_lookup(120), do: 0xFB410CC2
  defp crc32c_lookup(121), do: 0x092A8FC1
  defp crc32c_lookup(122), do: 0x1A7A7C35
  defp crc32c_lookup(123), do: 0xE811FF36
  defp crc32c_lookup(124), do: 0x3CDB9BDD
  defp crc32c_lookup(125), do: 0xCEB018DE
  defp crc32c_lookup(126), do: 0xDDE0EB2A
  defp crc32c_lookup(127), do: 0x2F8B6829
  defp crc32c_lookup(128), do: 0x82F63B78
  defp crc32c_lookup(129), do: 0x709DB87B
  defp crc32c_lookup(130), do: 0x63CD4B8F
  defp crc32c_lookup(131), do: 0x91A6C88C
  defp crc32c_lookup(132), do: 0x456CAC67
  defp crc32c_lookup(133), do: 0xB7072F64
  defp crc32c_lookup(134), do: 0xA457DC90
  defp crc32c_lookup(135), do: 0x563C5F93
  defp crc32c_lookup(136), do: 0x082F63B7
  defp crc32c_lookup(137), do: 0xFA44E0B4
  defp crc32c_lookup(138), do: 0xE9141340
  defp crc32c_lookup(139), do: 0x1B7F9043
  defp crc32c_lookup(140), do: 0xCFB5F4A8
  defp crc32c_lookup(141), do: 0x3DDE77AB
  defp crc32c_lookup(142), do: 0x2E8E845F
  defp crc32c_lookup(143), do: 0xDCE5075C
  defp crc32c_lookup(144), do: 0x92A8FC17
  defp crc32c_lookup(145), do: 0x60C37F14
  defp crc32c_lookup(146), do: 0x73938CE0
  defp crc32c_lookup(147), do: 0x81F80FE3
  defp crc32c_lookup(148), do: 0x55326B08
  defp crc32c_lookup(149), do: 0xA759E80B
  defp crc32c_lookup(150), do: 0xB4091BFF
  defp crc32c_lookup(151), do: 0x466298FC
  defp crc32c_lookup(152), do: 0x1871A4D8
  defp crc32c_lookup(153), do: 0xEA1A27DB
  defp crc32c_lookup(154), do: 0xF94AD42F
  defp crc32c_lookup(155), do: 0x0B21572C
  defp crc32c_lookup(156), do: 0xDFEB33C7
  defp crc32c_lookup(157), do: 0x2D80B0C4
  defp crc32c_lookup(158), do: 0x3ED04330
  defp crc32c_lookup(159), do: 0xCCBBC033
  defp crc32c_lookup(160), do: 0xA24BB5A6
  defp crc32c_lookup(161), do: 0x502036A5
  defp crc32c_lookup(162), do: 0x4370C551
  defp crc32c_lookup(163), do: 0xB11B4652
  defp crc32c_lookup(164), do: 0x65D122B9
  defp crc32c_lookup(165), do: 0x97BAA1BA
  defp crc32c_lookup(166), do: 0x84EA524E
  defp crc32c_lookup(167), do: 0x7681D14D
  defp crc32c_lookup(168), do: 0x2892ED69
  defp crc32c_lookup(169), do: 0xDAF96E6A
  defp crc32c_lookup(170), do: 0xC9A99D9E
  defp crc32c_lookup(171), do: 0x3BC21E9D
  defp crc32c_lookup(172), do: 0xEF087A76
  defp crc32c_lookup(173), do: 0x1D63F975
  defp crc32c_lookup(174), do: 0x0E330A81
  defp crc32c_lookup(175), do: 0xFC588982
  defp crc32c_lookup(176), do: 0xB21572C9
  defp crc32c_lookup(177), do: 0x407EF1CA
  defp crc32c_lookup(178), do: 0x532E023E
  defp crc32c_lookup(179), do: 0xA145813D
  defp crc32c_lookup(180), do: 0x758FE5D6
  defp crc32c_lookup(181), do: 0x87E466D5
  defp crc32c_lookup(182), do: 0x94B49521
  defp crc32c_lookup(183), do: 0x66DF1622
  defp crc32c_lookup(184), do: 0x38CC2A06
  defp crc32c_lookup(185), do: 0xCAA7A905
  defp crc32c_lookup(186), do: 0xD9F75AF1
  defp crc32c_lookup(187), do: 0x2B9CD9F2
  defp crc32c_lookup(188), do: 0xFF56BD19
  defp crc32c_lookup(189), do: 0x0D3D3E1A
  defp crc32c_lookup(190), do: 0x1E6DCDEE
  defp crc32c_lookup(191), do: 0xEC064EED
  defp crc32c_lookup(192), do: 0xC38D26C4
  defp crc32c_lookup(193), do: 0x31E6A5C7
  defp crc32c_lookup(194), do: 0x22B65633
  defp crc32c_lookup(195), do: 0xD0DDD530
  defp crc32c_lookup(196), do: 0x0417B1DB
  defp crc32c_lookup(197), do: 0xF67C32D8
  defp crc32c_lookup(198), do: 0xE52CC12C
  defp crc32c_lookup(199), do: 0x1747422F
  defp crc32c_lookup(200), do: 0x49547E0B
  defp crc32c_lookup(201), do: 0xBB3FFD08
  defp crc32c_lookup(202), do: 0xA86F0EFC
  defp crc32c_lookup(203), do: 0x5A048DFF
  defp crc32c_lookup(204), do: 0x8ECEE914
  defp crc32c_lookup(205), do: 0x7CA56A17
  defp crc32c_lookup(206), do: 0x6FF599E3
  defp crc32c_lookup(207), do: 0x9D9E1AE0
  defp crc32c_lookup(208), do: 0xD3D3E1AB
  defp crc32c_lookup(209), do: 0x21B862A8
  defp crc32c_lookup(210), do: 0x32E8915C
  defp crc32c_lookup(211), do: 0xC083125F
  defp crc32c_lookup(212), do: 0x144976B4
  defp crc32c_lookup(213), do: 0xE622F5B7
  defp crc32c_lookup(214), do: 0xF5720643
  defp crc32c_lookup(215), do: 0x07198540
  defp crc32c_lookup(216), do: 0x590AB964
  defp crc32c_lookup(217), do: 0xAB613A67
  defp crc32c_lookup(218), do: 0xB831C993
  defp crc32c_lookup(219), do: 0x4A5A4A90
  defp crc32c_lookup(220), do: 0x9E902E7B
  defp crc32c_lookup(221), do: 0x6CFBAD78
  defp crc32c_lookup(222), do: 0x7FAB5E8C
  defp crc32c_lookup(223), do: 0x8DC0DD8F
  defp crc32c_lookup(224), do: 0xE330A81A
  defp crc32c_lookup(225), do: 0x115B2B19
  defp crc32c_lookup(226), do: 0x020BD8ED
  defp crc32c_lookup(227), do: 0xF0605BEE
  defp crc32c_lookup(228), do: 0x24AA3F05
  defp crc32c_lookup(229), do: 0xD6C1BC06
  defp crc32c_lookup(230), do: 0xC5914FF2
  defp crc32c_lookup(231), do: 0x37FACCF1
  defp crc32c_lookup(232), do: 0x69E9F0D5
  defp crc32c_lookup(233), do: 0x9B8273D6
  defp crc32c_lookup(234), do: 0x88D28022
  defp crc32c_lookup(235), do: 0x7AB90321
  defp crc32c_lookup(236), do: 0xAE7367CA
  defp crc32c_lookup(237), do: 0x5C18E4C9
  defp crc32c_lookup(238), do: 0x4F48173D
  defp crc32c_lookup(239), do: 0xBD23943E
  defp crc32c_lookup(240), do: 0xF36E6F75
  defp crc32c_lookup(241), do: 0x0105EC76
  defp crc32c_lookup(242), do: 0x12551F82
  defp crc32c_lookup(243), do: 0xE03E9C81
  defp crc32c_lookup(244), do: 0x34F4F86A
  defp crc32c_lookup(245), do: 0xC69F7B69
  defp crc32c_lookup(246), do: 0xD5CF889D
  defp crc32c_lookup(247), do: 0x27A40B9E
  defp crc32c_lookup(248), do: 0x79B737BA
  defp crc32c_lookup(249), do: 0x8BDCB4B9
  defp crc32c_lookup(250), do: 0x988C474D
  defp crc32c_lookup(251), do: 0x6AE7C44E
  defp crc32c_lookup(252), do: 0xBE2DA0A5
  defp crc32c_lookup(253), do: 0x4C4623A6
  defp crc32c_lookup(254), do: 0x5F16D052
  defp crc32c_lookup(255), do: 0xAD7D5351
end

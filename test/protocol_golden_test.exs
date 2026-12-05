defmodule Grada.ProtocolGoldenTest do
  @moduledoc """
  Requests and responses against the bytes of the Java client, for every
  version Grada supports (test/golden: cases.py, regenerated with
  generate.sh). Requests must be byte for byte the same; responses must
  decode to the expected values.
  """
  use ExUnit.Case, async: true

  import Grada.Requests

  @golden (for line <- File.read!("test/golden/golden.tsv") |> String.split("\n", trim: true),
               reduce: %{} do
             acc ->
               [name, _message, vsn, _json, hex] = String.split(line, "\t")

               Map.update(
                 acc,
                 name,
                 [{String.to_integer(vsn), hex}],
                 &[{String.to_integer(vsn), hex} | &1]
               )
           end)

  @records :binary.list_to_bin(Enum.to_list(1..39))
  @meta <<0, 1, 2>>

  defp golden(name),
    do: for({vsn, hex} <- Enum.sort(@golden[name]), do: {vsn, Base.decode16!(hex, case: :lower)})

  # Every version of a request: [] when all match Java
  defp mismatches(name, build) do
    for {vsn, bytes} <- golden("req:" <> name),
        (ours = IO.iodata_to_binary(build.(vsn))) != bytes,
        do: {vsn, Base.encode16(ours, case: :lower), Base.encode16(bytes, case: :lower)}
  end

  defp body(req), do: fn vsn -> Grada.Encode.body(req, vsn) end

  describe "requests" do
    test "Metadata" do
      assert mismatches("metadata", body(req_metadata(topics: ["t"]))) == []
      assert mismatches("metadata_all", body(req_metadata(topics: []))) == []
    end

    test "Produce" do
      produce = &Grada.Encode.produce_request(&1, -1, 1000, [{"t", [{3, @records}]}])
      assert mismatches("produce", produce) == []
    end

    test "Fetch" do
      partition = req_fetch_partition(partition: 3, offset: 42, max_bytes: 512, leader_epoch: 7)

      req =
        req_fetch(
          max_wait_time: 100,
          min_bytes: 1,
          max_bytes: 1_048_576,
          topics: [req_fetch_topic(name: "t", partitions: [partition])]
        )

      assert mismatches("fetch", body(req)) == []
    end

    test "ListOffsets" do
      partition = req_offset_partition(partition: 2, time: :first, leader_epoch: 5)
      req = req_offset(topics: [req_offset_topic(name: "t", partitions: [partition])])
      assert mismatches("list_offsets", body(req)) == []
    end

    test "OffsetCommit" do
      partition = req_offset_commit_partition(partition: 2, offset: 42, metadata: "x")

      req =
        req_offset_commit(
          group: "g",
          generation: 7,
          member: "m-1",
          group_instance_id: "i-1",
          topics: [req_offset_commit_topic(name: "t", partitions: [partition])]
        )

      assert mismatches("offset_commit", body(req)) == []
    end

    test "OffsetFetch" do
      topic = req_offset_fetch_topic(name: "t", partitions: [0, 3])
      assert mismatches("offset_fetch", body(req_offset_fetch(group: "g", topics: [topic]))) == []
    end

    test "FindCoordinator" do
      assert mismatches("find_coordinator", body(req_group_coordinator(group: "g"))) == []
    end

    test "JoinGroup" do
      req =
        req_join_group(
          group: "g",
          timeout: 30_000,
          rebalance_timeout: 60_000,
          member: "m-1",
          group_instance_id: "i-1",
          proto_type: "consumer",
          protocols: [req_join_group_protocol(name: "range", metadata: @meta)],
          reason: "rejoin"
        )

      assert mismatches("join_group", body(req)) == []
    end

    test "SyncGroup" do
      req =
        req_sync_group(
          group: "g",
          generation: 7,
          member: "m-1",
          group_instance_id: "i-1",
          proto_type: "consumer",
          protocol: "range",
          assignment: [req_sync_group_assignment(member: "m-1", assignment: @meta)]
        )

      assert mismatches("sync_group", body(req)) == []
    end

    test "Heartbeat" do
      req = req_heartbeat(group: "g", generation: 7, member: "m-1", group_instance_id: "i-1")
      assert mismatches("heartbeat", body(req)) == []
    end

    test "LeaveGroup" do
      req = req_leave_group(group: "g", member: "m-1", group_instance_id: "i-1", reason: "bye")
      assert mismatches("leave_group", body(req)) == []
    end

    test "ListGroups and DescribeGroups" do
      assert mismatches("list_groups", body(req_list_groups())) == []

      assert mismatches("list_groups_states", body(req_list_groups(states: ["Stable", "Empty"]))) ==
               []

      assert mismatches("describe_groups", body(req_describe_groups(groups: ["g"]))) == []
    end

    test "LeaveGroup removing members" do
      req = req_leave_group(group: "g", members: [{"m-1", nil}, {"", "i-2"}])
      assert mismatches("leave_group_members", body(req)) == []
    end

    test "admin: groups, ACLs, log dirs, leaders, reassignments and quotas" do
      req = req_offset_delete(group: "g", topics: [{"t", [0, 2]}])
      assert mismatches("offset_delete", body(req)) == []

      filter = {2, "t", 3, nil, nil, 3, 3}
      assert mismatches("describe_acls", body(req_describe_acls(filter: filter))) == []

      creations = [{2, "t", 3, "User:a", "*", 3, 3}, {3, "g", 4, "User:b", "h", 8, 2}]
      assert mismatches("create_acls", body(req_create_acls(creations: creations))) == []

      filters = [{2, nil, 1, "User:a", nil, 1, 1}]
      assert mismatches("delete_acls", body(req_delete_acls(filters: filters))) == []

      assert mismatches("describe_log_dirs", body(req_describe_log_dirs(topics: [{"t", [0, 1]}]))) ==
               []

      assert mismatches("describe_log_dirs_all", body(req_describe_log_dirs(topics: nil))) == []

      assert mismatches("elect_leaders", body(req_elect_leaders(topics: [{"t", [0, 1]}]))) == []

      assert mismatches(
               "elect_leaders_all",
               body(req_elect_leaders(election_type: 1, topics: nil))
             ) ==
               []

      req = req_alter_partition_reassignments(topics: [{"t", [{0, [1, 2]}, {1, nil}]}])
      assert mismatches("alter_partition_reassignments", body(req)) == []

      req = req_list_partition_reassignments(topics: [{"t", [0, 1]}])
      assert mismatches("list_partition_reassignments", body(req)) == []
      req = req_list_partition_reassignments(topics: nil)
      assert mismatches("list_partition_reassignments_all", body(req)) == []

      req = req_describe_client_quotas(components: [{"user", 0, "a"}, {"client-id", 2, nil}])
      assert mismatches("describe_client_quotas", body(req)) == []

      entity = [{"user", "a"}, {"client-id", nil}]
      ops = [{"producer_byte_rate", 1024.0, false}, {"consumer_byte_rate", 0.0, true}]
      req = req_alter_client_quotas(entries: [{entity, ops}])
      assert mismatches("alter_client_quotas", body(req)) == []
    end

    test "InitProducerId" do
      req = req_init_producer_id(producer_id: 9, producer_epoch: 2)
      assert mismatches("init_producer_id", body(req)) == []
    end

    test "admin" do
      resources = [{2, "t", ["retention.ms"]}, {4, "1", nil}]

      assert mismatches("describe_configs", body(req_describe_configs(resources: resources))) ==
               []

      alter = [{2, "t", [{"retention.ms", 0, "1000"}, {"cleanup.policy", 1, nil}]}]
      req = req_incremental_alter_configs(resources: alter)
      assert mismatches("incremental_alter_configs", body(req)) == []

      req = req_create_partitions(topics: [{"t", 6}])
      assert mismatches("create_partitions", body(req)) == []

      req = req_delete_records(topics: [{"t", [{0, 42}, {2, -1}]}])
      assert mismatches("delete_records", body(req)) == []

      assert mismatches("delete_groups", body(req_delete_groups(groups: ["g1", "g2"]))) == []
      assert mismatches("offset_fetch_all", body(req_offset_fetch(group: "g", topics: nil))) == []
    end

    test "SaslHandshake and SaslAuthenticate" do
      handshake = req_sasl_handshake(mechanism: "SCRAM-SHA-256")
      assert mismatches("sasl_handshake", body(handshake)) == []
      auth = req_sasl_authenticate(auth_bytes: "n,,n=alice,r=abc")
      assert mismatches("sasl_authenticate", body(auth)) == []
    end

    test "CreateTopics and DeleteTopics" do
      topic =
        req_create_topic(
          topic: "t",
          num_partitions: 3,
          replication_factor: 2,
          configs: [{"cleanup.policy", "compact"}]
        )

      assert mismatches("create_topics", body(req_create_topics(topics: [topic], timeout: 5000))) ==
               []

      assert mismatches("delete_topics", body(req_delete_topics(topics: ["t"], timeout: 5000))) ==
               []
    end
  end

  # Every version of a response decoded: [] when all match `expected.(vsn)`
  defp decoded(name, api, expected) do
    for {vsn, bytes} <- golden("resp:" <> name),
        (ours = Grada.Decode.response(api_key(api), vsn, bytes)) != expected.(vsn),
        do: {vsn, ours}
  end

  describe "responses" do
    test "Metadata" do
      expected = fn vsn ->
        epoch = if vsn >= 7, do: 4, else: -1

        partitions = %{
          0 => %{leader: 1, leader_epoch: epoch, replicas: [1, 2], isr: [1]},
          1 => %{
            error: :leader_not_available,
            leader: -1,
            leader_epoch: -1,
            replicas: [2],
            isr: []
          }
        }

        {%{1 => %{host: "h1", port: 9092}, 2 => %{host: "h2", port: 9093}},
         %{
           "t" => %{partitions: partitions},
           "u" => %{error: :unknown_topic_or_partition, partitions: %{}}
         }}
      end

      assert decoded("metadata", :METADATA, expected) == []
    end

    test "Produce" do
      expected = %{
        "t" => %{3 => %{offset: 77}, 4 => %{offset: -1, error: :not_leader_for_partition}}
      }

      assert decoded("produce", :PRODUCE, fn _ -> expected end) == []
    end

    test "Fetch (records left undecoded)" do
      expected = %{
        "t" => %{
          0 => %{high_watermark: 10, records: @records, aborted: [{6, 2}, {5, 8}]},
          1 => %{error: :fenced_leader_epoch, high_watermark: -1, records: "", aborted: []}
        }
      }

      assert for(
               {vsn, bytes} <- golden("resp:fetch"),
               Grada.Decode.fetch_raw(vsn, bytes) != expected,
               do: vsn
             ) ==
               []
    end

    test "ListOffsets" do
      expected = fn vsn ->
        %{
          "t" => %{
            2 => %{offsets: [42], timestamp: -1, leader_epoch: if(vsn >= 4, do: 5, else: -1)},
            3 => %{error: :fenced_leader_epoch, offsets: [-1], timestamp: -1, leader_epoch: -1}
          }
        }
      end

      assert decoded("list_offsets", :LIST_OFFSETS, expected) == []
    end

    test "OffsetCommit and OffsetFetch" do
      commit = [%{name: "t", partitions: [%{id: 3, error: :illegal_generation}, %{id: 2}]}]
      assert decoded("offset_commit", :OFFSET_COMMIT, fn _ -> commit end) == []

      fetch = %{
        topics: [
          %{
            name: "t",
            partitions: [%{id: 3, offset: -1, metadata: nil}, %{id: 0, offset: 42, metadata: "x"}]
          }
        ]
      }

      assert decoded("offset_fetch", :OFFSET_FETCH, fn _ -> fetch end) == []
    end

    test "FindCoordinator" do
      expected = %{id: 2, host: "h2", port: 9093}
      assert decoded("find_coordinator", :FIND_COORDINATOR, fn _ -> expected end) == []
    end

    test "JoinGroup" do
      expected = %{
        generation: 7,
        protocol: "range",
        leader: "m-1",
        id: "m-2",
        members_metadata: %{"m-1" => @meta, "m-2" => @meta},
        skip_assignment: false
      }

      assert decoded("join_group", :JOIN_GROUP, fn _ -> expected end) == []
    end

    test "Heartbeat and LeaveGroup" do
      assert decoded("heartbeat", :HEARTBEAT, fn _ -> %{error: :rebalance_in_progress} end) == []

      leave = fn vsn -> if vsn >= 3, do: %{error: :unknown_member_id}, else: %{} end
      assert decoded("leave_group", :LEAVE_GROUP, leave) == []
    end

    test "SyncGroup" do
      [{_, bytes} | _] = golden("resp:sync_group")

      assert %{assignment: %{topic_partitions: [{"t", [0, 1]}]}} =
               Grada.Decode.response(14, 0, bytes)

      expected = Grada.Decode.response(14, 0, bytes)
      assert decoded("sync_group", :SYNC_GROUP, fn _ -> expected end) == []
    end

    test "DescribeGroups and ListGroups" do
      describe = fn vsn ->
        member = %{
          group_instance_id: if(vsn >= 4, do: "i-1"),
          client: "c",
          host: "/h",
          metadata: @meta,
          assignment: @meta
        }

        %{
          "g" => %{
            state: "Stable",
            proto_type: "consumer",
            protocol: "range",
            members: %{"m-1" => member}
          }
        }
      end

      assert decoded("describe_groups", :DESCRIBE_GROUPS, describe) == []

      list = fn vsn ->
        %{groups: %{"g" => %{protocol_type: "consumer", state: if(vsn >= 4, do: "Stable")}}}
      end

      assert decoded("list_groups", :LIST_GROUPS, list) == []
    end

    test "admin: groups, ACLs, log dirs, leaders, reassignments and quotas" do
      offsets = %{partitions: %{{"t", 0} => :ok, {"t", 2} => :group_subscribed_to_topic}}
      assert decoded("offset_delete", :OFFSET_DELETE, fn _ -> offsets end) == []

      acls = %{resources: [{2, "t", 3, "User:a", "*", 3, 3}, {2, "t", 3, "User:b", "h", 4, 2}]}
      assert decoded("describe_acls", :DESCRIBE_ACLS, fn _ -> acls end) == []

      error = %{resources: [], error: :security_disabled, error_message: "No Authorizer"}
      assert decoded("describe_acls_error", :DESCRIBE_ACLS, fn _ -> error end) == []

      created = [:ok, {:security_disabled, "no"}]
      assert decoded("create_acls", :CREATE_ACLS, fn _ -> created end) == []

      deleted = [
        %{matching: [{{2, "t", 3, "User:a", "*", 3, 3}, :ok}]},
        %{matching: [], error: :security_disabled, error_message: "no"}
      ]

      assert decoded("delete_acls", :DELETE_ACLS, fn _ -> deleted end) == []

      dirs = fn vsn ->
        {total, usable} = if vsn >= 4, do: {1000, 500}, else: {-1, -1}

        replicas = %{
          {"t", 0} => %{size: 100, offset_lag: 0, future: false},
          {"t", 1} => %{size: 7, offset_lag: 3, future: true}
        }

        %{dirs: %{"/d" => %{total_bytes: total, usable_bytes: usable, replicas: replicas}}}
      end

      assert decoded("describe_log_dirs", :DESCRIBE_LOG_DIRS, dirs) == []

      elected = %{
        partitions: %{{"t", 0} => :ok, {"t", 1} => {:election_not_needed, "not needed"}}
      }

      assert decoded("elect_leaders", :ELECT_LEADERS, fn _ -> elected end) == []

      altered = %{
        partitions: %{{"t", 0} => :ok, {"t", 1} => {:no_reassignment_in_progress, "none"}}
      }

      assert decoded("alter_partition_reassignments", :ALTER_PARTITION_REASSIGNMENTS, fn _ ->
               altered
             end) == []

      ongoing = %{
        partitions: %{
          {"t", 0} => %{replicas: [1, 2, 3], adding_replicas: [3], removing_replicas: [1]}
        }
      }

      assert decoded("list_partition_reassignments", :LIST_PARTITION_REASSIGNMENTS, fn _ ->
               ongoing
             end) == []

      quotas = %{
        entries: [{[{"user", "a"}, {"client-id", nil}], %{"producer_byte_rate" => 1024.0}}]
      }

      assert decoded("describe_client_quotas", :DESCRIBE_CLIENT_QUOTAS, fn _ -> quotas end) == []

      altered = [{[{"user", "a"}], :ok}, {[{"client-id", nil}], {:invalid_request, "bad"}}]
      assert decoded("alter_client_quotas", :ALTER_CLIENT_QUOTAS, fn _ -> altered end) == []
    end

    test "InitProducerId" do
      expected = %{producer_id: 9, producer_epoch: 2}
      assert decoded("init_producer_id", :INIT_PRODUCER_ID, fn _ -> expected end) == []
    end

    test "admin" do
      describe = fn _vsn ->
        source = :dynamic_topic_config
        retention = %{value: "1000", source: source, read_only: false, sensitive: false}
        secret = %{value: nil, source: :static_broker_config, read_only: true, sensitive: true}

        %{
          {2, "t"} => %{configs: %{"retention.ms" => retention, "secret" => secret}},
          {2, "u"} => %{error: :unknown_topic_or_partition, error_message: "unknown"}
        }
      end

      assert decoded("describe_configs", :DESCRIBE_CONFIGS, describe) == []

      alter = %{{2, "t"} => :ok, {2, "u"} => {:invalid_config, "bad value"}}

      assert decoded("incremental_alter_configs", :INCREMENTAL_ALTER_CONFIGS, fn _ -> alter end) ==
               []

      partitions = %{"t" => :ok, "u" => {:invalid_partitions, "fewer"}}
      assert decoded("create_partitions", :CREATE_PARTITIONS, fn _ -> partitions end) == []

      records = %{
        "t" => %{
          0 => %{low_watermark: 42},
          2 => %{low_watermark: -1, error: :not_leader_for_partition}
        }
      }

      assert decoded("delete_records", :DELETE_RECORDS, fn _ -> records end) == []

      groups = %{"g1" => :ok, "g2" => :non_empty_group}
      assert decoded("delete_groups", :DELETE_GROUPS, fn _ -> groups end) == []
    end

    test "SaslHandshake and SaslAuthenticate" do
      mechanisms = %{mechanisms: ["PLAIN", "SCRAM-SHA-256"]}
      assert decoded("sasl_handshake", :SASL_HANDSHAKE, fn _ -> mechanisms end) == []

      auth = fn vsn ->
        lifetime = if vsn >= 1, do: 3_600_000, else: 0
        %{auth_bytes: "r=abcdef,s=c2FsdA==,i=4096", session_lifetime_ms: lifetime}
      end

      assert decoded("sasl_authenticate", :SASL_AUTHENTICATE, auth) == []

      failed = %{
        error: :sasl_authentication_failed,
        error_message: "Authentication failed",
        auth_bytes: "",
        session_lifetime_ms: 0
      }

      assert decoded("sasl_authenticate_error", :SASL_AUTHENTICATE, fn _ -> failed end) == []
    end

    test "CreateTopics and DeleteTopics" do
      create = %{"t" => :ok, "u" => :topic_already_exists}
      assert decoded("create_topics", :CREATE_TOPICS, fn _ -> create end) == []

      delete = %{"t" => :ok, "u" => :unknown_topic_or_partition}
      assert decoded("delete_topics", :DELETE_TOPICS, fn _ -> delete end) == []
    end
  end

  describe "consumer group protocol (Grada.Group.Protocol)" do
    alias Grada.Group.Protocol

    test "subscription: v0, and v2 with owned partitions; decoded up to v3" do
      golden = Map.new(golden("req:consumer_subscription"))
      assert Protocol.encode_subscription(["t1", "t2"]) == <<0::16>> <> golden[0]

      assert Protocol.encode_subscription(["t1", "t2"], <<>>, [{"t1", [0, 2]}], 7) ==
               <<2::16>> <> golden[2]

      for {vsn, bytes} <- golden do
        assert {:ok, %{topics: ["t1", "t2"], owned: owned, generation: generation}} =
                 Protocol.decode_subscription(<<vsn::16>> <> bytes)

        assert owned == if(vsn >= 1, do: [{"t1", [0, 2]}], else: [])
        assert generation == if(vsn >= 2, do: 7, else: -1)
      end
    end

    test "assignment" do
      golden = Map.new(golden("req:consumer_assignment"))
      assert Protocol.encode_assignment([{"t1", [0, 1]}]) == <<0::16>> <> golden[0]

      for {vsn, bytes} <- golden,
          do:
            assert(
              {:ok, %{topic_partitions: [{"t1", [0, 1]}]}} =
                Protocol.decode_assignment(<<vsn::16>> <> bytes)
            )
    end
  end

  test "every supported version of every API has a golden case" do
    apis = [
      metadata: :METADATA,
      produce: :PRODUCE,
      fetch: :FETCH,
      list_offsets: :LIST_OFFSETS,
      offset_commit: :OFFSET_COMMIT,
      offset_fetch: :OFFSET_FETCH,
      find_coordinator: :FIND_COORDINATOR,
      join_group: :JOIN_GROUP,
      sync_group: :SYNC_GROUP,
      heartbeat: :HEARTBEAT,
      leave_group: :LEAVE_GROUP,
      list_groups: :LIST_GROUPS,
      describe_groups: :DESCRIBE_GROUPS,
      init_producer_id: :INIT_PRODUCER_ID,
      create_topics: :CREATE_TOPICS,
      delete_topics: :DELETE_TOPICS,
      sasl_handshake: :SASL_HANDSHAKE,
      sasl_authenticate: :SASL_AUTHENTICATE,
      describe_configs: :DESCRIBE_CONFIGS,
      incremental_alter_configs: :INCREMENTAL_ALTER_CONFIGS,
      create_partitions: :CREATE_PARTITIONS,
      delete_records: :DELETE_RECORDS,
      delete_groups: :DELETE_GROUPS,
      offset_delete: :OFFSET_DELETE,
      describe_acls: :DESCRIBE_ACLS,
      create_acls: :CREATE_ACLS,
      delete_acls: :DELETE_ACLS,
      describe_log_dirs: :DESCRIBE_LOG_DIRS,
      elect_leaders: :ELECT_LEADERS,
      alter_partition_reassignments: :ALTER_PARTITION_REASSIGNMENTS,
      list_partition_reassignments: :LIST_PARTITION_REASSIGNMENTS,
      describe_client_quotas: :DESCRIBE_CLIENT_QUOTAS,
      alter_client_quotas: :ALTER_CLIENT_QUOTAS
    ]

    for {name, api} <- apis, kind <- ["req:", "resp:"] do
      {min, max} = supported_api_vsns(api)

      assert Enum.sort(for {vsn, _} <- @golden[kind <> "#{name}"], do: vsn) ==
               Enum.to_list(min..max)
    end
  end
end

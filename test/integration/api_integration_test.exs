defmodule Grada.IntegrationApiClient do
  use Grada

  @impl true
  def handle_record(%Grada.ConsumerRecord{} = record) do
    if pid = :persistent_term.get({__MODULE__, :test_pid}, nil), do: send(pid, {:record, record})
    # a record that never finishes (max_poll_interval_ms test)
    if record.value == "block", do: Process.sleep(:infinity)
    :ok
  end

  @impl true
  def after_poll(topic, partition, next_offset) do
    if pid = :persistent_term.get({__MODULE__, :test_pid}, nil),
      do: send(pid, {:after_poll, topic, partition, next_offset})

    :persistent_term.get({__MODULE__, :after_poll_reply}, :ok)
  end

  @impl true
  def on_commit(topic, partition, offset, result) do
    if pid = :persistent_term.get({__MODULE__, :test_pid}, nil),
      do: send(pid, {:committed, topic, partition, offset, result})
  end
end

defmodule Grada.IntegrationApiClient2 do
  use Grada

  @impl true
  def handle_record(%Grada.ConsumerRecord{} = record) do
    if pid = :persistent_term.get({__MODULE__, :test_pid}, nil), do: send(pid, {:record2, record})
    :ok
  end

  @impl true
  def after_poll(_topic, _partition, _next_offset), do: :commit
end

defmodule Grada.ApiIntegrationTest do
  # Every public API area against a real broker (see compression_integration_test.exs
  # for how to start it)
  use ExUnit.Case, async: false

  @moduletag :integration
  @moduletag :capture_log
  @moduletag timeout: 300_000

  alias Grada.IntegrationApiClient, as: Client
  alias Grada.IntegrationApiClient2, as: Client2

  @servers ["localhost:19092"]
  @compose Path.expand("docker-compose.yml", __DIR__)

  setup do
    :persistent_term.put({Client, :test_pid}, self())
    :persistent_term.put({Client2, :test_pid}, self())
    :persistent_term.put({Client, :after_poll_reply}, :ok)
    start_supervised!({Client, bootstrap_servers: @servers, linger_ms: 5, fetch_max_wait_ms: 100})
    wait(fn -> match?({:ok, _, _}, Client.update_metadata()) end)
    :ok
  end

  describe "producing" do
    test "send_sync returns consecutive offsets; send/3 is delivered" do
      topic = new_topic(1)

      for i <- 0..9 do
        assert {:ok, %Grada.RecordMetadata{topic: ^topic, partition: 0, offset: ^i}} =
                 Client.send_sync(topic, "v#{i}", partition: 0)
      end

      for i <- 10..19, do: :ok = Client.send(topic, "v#{i}", partition: 0)
      wait(fn -> Client.end_offsets(topic) == {:ok, %{0 => 20}} end)

      values = for {_o, _k, v, _} <- Grada.fetch_all(Client, topic, 0, 0), do: v
      assert values == for(i <- 0..19, do: "v#{i}")
    end

    test "keys, null values, headers and timestamps survive the round trip" do
      topic = new_topic(1)
      ts = System.os_time(:millisecond) - 60_000

      {:ok, _} =
        Client.send_sync(topic, nil,
          key: "k",
          partition: 0,
          headers: [{"a", "1"}, {"b", nil}],
          timestamp: ts
        )

      {:ok, _} = Client.send_sync(topic, "", key: nil, partition: 0)

      assert {:ok,
              [
                {0, "k", nil, %{headers: [{"a", "1"}, {"b", nil}], timestamp: ^ts}},
                {1, nil, "", _}
              ]} =
               Client.fetch(topic, 0, 0)
    end

    test "acks 0, 1 and :all" do
      for {acks, offset} <- [{0, :unknown}, {1, 0}, {:all, 0}] do
        topic = new_topic(1)
        configure(Client, acks: acks)

        try do
          assert {:ok, %Grada.RecordMetadata{offset: ^offset}} =
                   Client.send_sync(topic, "v", partition: 0)
        after
          configure(Client, [])
        end
      end
    end

    test "a record above the broker's max message size is rejected" do
      topic = new_topic(1)
      big = :binary.copy("x", 1_200_000)
      assert {:error, :message_size_too_large} = Client.send_sync(topic, big, partition: 0)
      assert {:ok, _} = Client.send_sync(topic, "small", partition: 0)
    end

    test "a batch above the max size is split and every record is stored" do
      topic = new_topic(1)
      configure(Client, batch_size: 10_000_000, linger_ms: 200)

      try do
        value = :binary.copy("y", 200_000)

        1..12
        |> Task.async_stream(fn _ -> Client.send_sync(topic, value, partition: 0) end,
          max_concurrency: 12,
          timeout: 60_000
        )
        |> Enum.each(fn {:ok, result} -> assert {:ok, _} = result end)

        assert {:ok, %{0 => 12}} = Client.end_offsets(topic)
      after
        configure(Client, [])
      end
    end

    test "keyed records land on the same partitions as with the Java client" do
      topic = new_topic(8)
      keys = for i <- 1..40, do: "key-#{i}"
      input = Enum.map_join(keys, "", &"#{&1}:java\n")

      kafka!(
        "printf '%s' '#{input}' | /opt/kafka/bin/kafka-console-producer.sh " <>
          "--bootstrap-server localhost:9092 --topic #{topic} " <>
          "--property parse.key=true --property key.separator=:"
      )

      java =
        for p <- 0..7,
            {_o, key, _v, _} <- Grada.fetch_all(Client, topic, p, 0),
            into: %{},
            do: {key, p}

      assert map_size(java) == 40

      for key <- keys do
        {:ok, %Grada.RecordMetadata{partition: p}} = Client.send_sync(topic, "grada", key: key)
        assert p == java[key], key
      end
    end
  end

  describe "offsets for times" do
    test "first offset at or after a timestamp, nil past the end" do
      topic = new_topic(1)
      now = System.os_time(:millisecond)

      for {i, ts} <- [{0, now - 3000}, {1, now - 2000}, {2, now - 1000}],
          do: {:ok, _} = Client.send_sync(topic, "v#{i}", partition: 0, timestamp: ts)

      assert {:ok, %{0 => 1}} = Client.offsets_for_times(topic, now - 2500)
      assert {:ok, %{0 => 0}} = Client.offsets_for_times(topic, now - 10_000)
      assert {:ok, %{0 => nil}} = Client.offsets_for_times(topic, now + 10_000)
    end
  end

  describe "fetching and offsets" do
    test "beginning/end offsets, fetch limits and out of range" do
      topic = new_topic(2)
      assert {:ok, %{0 => 0, 1 => 0}} = Client.beginning_offsets(topic)
      for i <- 0..4, do: {:ok, _} = Client.send_sync(topic, "v#{i}", partition: 1)
      assert {:ok, %{0 => 0, 1 => 5}} = Client.end_offsets(topic)
      assert {:ok, [0, 1]} = Client.partitions_for(topic)

      assert {:ok, []} = Client.fetch(topic, 1, 5)
      assert {:ok, [{3, _, "v3", _}, {4, _, "v4", _}]} = Client.fetch(topic, 1, 3)
      assert {:error, :offset_out_of_range} = Client.fetch(topic, 1, 99)

      assert [{0, _, _, _}, {1, _, _, _}] = Grada.fetch_all(Client, topic, 1, 0, max_messages: 2)
      assert [{2, _, _, _}] = Grada.fetch_all(Client, topic, 1, 2, until_offset: 3)
    end
  end

  describe "assigned partitions" do
    test ":earliest delivers everything; after_poll :commit is reported and stored" do
      topic = new_topic(1)
      group = "g-#{topic}"
      for i <- 0..2, do: {:ok, _} = Client.send_sync(topic, "v#{i}", partition: 0)
      :persistent_term.put({Client, :after_poll_reply}, :commit)

      {:ok, _} = Grada.Consumer.start(Client, topic, 0, start_at: :earliest, group_id: group)

      for i <- 0..2, do: assert_receive({:record, %Grada.ConsumerRecord{offset: ^i}}, 10_000)
      assert_receive {:committed, ^topic, 0, 3, :ok}, 10_000
      assert {:ok, %{0 => 3}} = Client.committed(topic, group)
    end

    test ":committed resumes after the committed offset, or auto_offset_reset" do
      topic = new_topic(1)
      group = "g-#{topic}"
      for i <- 0..4, do: {:ok, _} = Client.send_sync(topic, "v#{i}", partition: 0)

      # never committed: :earliest
      {:ok, pid} =
        Grada.Consumer.start(Client, topic, 0,
          start_at: :committed,
          auto_offset_reset: :earliest,
          group_id: group
        )

      assert_receive {:record, %Grada.ConsumerRecord{offset: 0}}, 10_000
      GenServer.stop(pid)
      flush()

      :ok = Grada.Groups.offset_commit(Client, group, topic, 0, 3, "")
      {:ok, _} = Grada.Consumer.start(Client, topic, 0, start_at: :committed, group_id: group)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 3}}, 10_000
      refute_received {:record, %Grada.ConsumerRecord{offset: 2}}
    end

    test "configured assign entries are started by the service" do
      topic = new_topic(1)
      {:ok, _} = Client.send_sync(topic, "configured", partition: 0)
      stop_supervised!({Grada.ServiceSup, Client})

      start_supervised!(
        {Client,
         bootstrap_servers: @servers,
         fetch_max_wait_ms: 100,
         assign: [[topic: topic, start_at: :earliest]]}
      )

      assert_receive {:record, %Grada.ConsumerRecord{topic: ^topic, value: "configured"}}, 20_000
    end

    test "pause stops sending and fetching" do
      topic = new_topic(1)
      Client.pause(:producers)
      assert {:error, :service_not_available} = Client.send(topic, "x", partition: 0)
      Client.pause(:producers, false)
      assert {:ok, _} = Client.send_sync(topic, "x", partition: 0)
    end
  end

  describe "consumer groups" do
    test "two members split the partitions and a leaving member hands them over" do
      topic = new_topic(4)
      group = "cg-#{topic}"
      start_supervised!({Client2, bootstrap_servers: @servers, fetch_max_wait_ms: 100})
      wait(fn -> match?({:ok, _, _}, Client2.update_metadata()) end)

      {:ok, a} =
        Client.subscribe([topic],
          group_id: group,
          auto_offset_reset: :earliest,
          rebalance_listener: self()
        )

      assert_receive {:grada_rebalance, ^a, :partitions_assigned, tps_a}, 30_000
      assert length(tps_a) == 4

      {:ok, b} = Client2.subscribe([topic], group_id: group, auto_offset_reset: :earliest)
      assert_receive {:grada_rebalance, ^a, :partitions_revoked, _}, 30_000
      assert_receive {:grada_rebalance, ^a, :partitions_assigned, tps_a2}, 30_000
      assert length(tps_a2) == 2

      for p <- 0..3, i <- 0..4, do: {:ok, _} = Client.send_sync(topic, "#{p}-#{i}", partition: p)
      got = collect(20, [])
      assert length(got) == 20

      Grada.unsubscribe(b)
      assert_receive {:grada_rebalance, ^a, :partitions_assigned, tps_a3}, 30_000
      assert length(tps_a3) == 4
      Grada.unsubscribe(a)
    end

    test "a member stopped by its supervisor leaves the group at once" do
      topic = new_topic(2)
      group = "cg-#{topic}"
      start_supervised!({Client2, bootstrap_servers: @servers, fetch_max_wait_ms: 100})
      wait(fn -> match?({:ok, _, _}, Client2.update_metadata()) end)

      {:ok, a} = Client.subscribe([topic], group_id: group, rebalance_listener: self())
      assert_receive {:grada_rebalance, ^a, :partitions_assigned, [_, _]}, 30_000

      start_supervised!(%{
        id: :member_b,
        start: {Client2, :subscribe, [[topic], [group_id: group]]}
      })

      assert_receive {:grada_rebalance, ^a, :partitions_assigned, [_]}, 30_000

      # without a LeaveGroup, a would wait for b's session timeout (30 s)
      stop_supervised!(:member_b)
      assert_receive {:grada_rebalance, ^a, :partitions_assigned, [_, _]}, 10_000
      Grada.unsubscribe(a)
    end

    test "a member killed leaves the group at once, its workers with it" do
      topic = new_topic(2)
      group = "kill-#{topic}"
      start_supervised!({Client2, bootstrap_servers: @servers, fetch_max_wait_ms: 100})
      wait(fn -> match?({:ok, _, _}, Client2.update_metadata()) end)

      {:ok, a} = Client.subscribe([topic], group_id: group, rebalance_listener: self())
      assert_receive {:grada_rebalance, ^a, :partitions_assigned, [_, _]}, 30_000
      {:ok, b} = Client2.subscribe([topic], group_id: group)
      assert_receive {:grada_rebalance, ^a, :partitions_assigned, [_]}, 30_000
      # b starts its worker on its own assignment, which may come after a's
      wait(fn -> map_size(Grada.Group.Consumer.get_workers(b)) == 1 end)
      workers = Grada.Group.Consumer.get_workers(b)

      Process.unlink(b)
      Process.exit(b, :kill)
      # its coordinator leaves the group: no wait for the session timeout
      assert_receive {:grada_rebalance, ^a, :partitions_assigned, [_, _]}, 10_000
      for {_tp, pid} <- workers, do: refute(Process.alive?(pid))
      Grada.unsubscribe(a)
    end

    test "a worker stopped by itself is started again" do
      topic = new_topic(1)
      group = "restart-#{topic}"

      {:ok, a} =
        Client.subscribe([topic],
          group_id: group,
          auto_offset_reset: :earliest,
          rebalance_listener: self()
        )

      assert_receive {:grada_rebalance, ^a, :partitions_assigned, [_]}, 30_000
      :ok = Grada.Consumer.stop(Client, topic)
      {:ok, _} = Client.send_sync(topic, "after", partition: 0)
      assert_receive {:record, %Grada.ConsumerRecord{value: "after"}}, 30_000
      Grada.unsubscribe(a)
    end

    test "partitions added to a subscribed topic are assigned" do
      topic = new_topic(1)
      group = "grow-#{topic}"

      {:ok, a} =
        Client.subscribe([topic],
          group_id: group,
          auto_offset_reset: :earliest,
          rebalance_listener: self()
        )

      assert_receive {:grada_rebalance, ^a, :partitions_assigned, [_]}, 30_000
      :ok = Grada.Admin.create_partitions(Client, topic, 2)
      wait(fn -> match?({:ok, [0, 1]}, Client.partitions_for(topic, use_cache: false)) end)
      {:ok, _, _} = Client.update_metadata()

      # the leader sees it at its next metadata check (metadata_max_age_ms)
      assert_receive {:grada_rebalance, ^a, :partitions_assigned, tps}, 45_000
      assert {topic, 1} in tps
      {:ok, _} = Client.send_sync(topic, "new", partition: 1)
      assert_receive {:record, %Grada.ConsumerRecord{partition: 1, value: "new"}}, 30_000
      Grada.unsubscribe(a)
    end

    test "a member that cannot join (another assignor than the group's) stops" do
      topic = new_topic(1)
      group = "fatal-#{topic}"
      start_supervised!({Client2, bootstrap_servers: @servers, fetch_max_wait_ms: 100})
      wait(fn -> match?({:ok, _, _}, Client2.update_metadata()) end)

      {:ok, a} =
        Client.subscribe([topic],
          group_id: group,
          partition_assignment_strategy: ["range"],
          rebalance_listener: self()
        )

      assert_receive {:grada_rebalance, ^a, :partitions_assigned, [_]}, 30_000

      Process.flag(:trap_exit, true)

      {:ok, b} =
        Client2.subscribe([topic], group_id: group, partition_assignment_strategy: ["roundrobin"])

      assert_receive {:EXIT, ^b, {:shutdown, :inconsistent_group_protocol}}, 30_000
      Grada.unsubscribe(a)
    end

    test "a static member that restarts within the session gets its partitions back" do
      topic = new_topic(2)
      group = "cg-#{topic}"
      opts = [group_id: group, group_instance_id: "static-1", rebalance_listener: self()]

      {:ok, a} = Client.subscribe([topic], opts)
      assert_receive {:grada_rebalance, ^a, :partitions_assigned, tps}, 30_000
      assert length(tps) == 2
      generation = :sys.get_state(a).generation_id
      Grada.unsubscribe(a)

      # no LeaveGroup: the group keeps the member and its generation
      {:ok, b} = Client.subscribe([topic], opts)
      assert_receive {:grada_rebalance, ^b, :partitions_assigned, ^tps}, 30_000
      assert :sys.get_state(b).generation_id == generation

      assert {:ok, %{state: "Stable", members: members}} =
               Grada.Groups.describe_group(Client, group)

      assert map_size(members) == 1
      Grada.unsubscribe(b)
    end

    test "a static member fenced by another with its group_instance_id stops" do
      topic = new_topic(2)
      group = "cg-#{topic}"
      opts = [group_id: group, group_instance_id: "static-1", rebalance_listener: self()]
      Process.flag(:trap_exit, true)
      start_supervised!({Client2, bootstrap_servers: @servers, fetch_max_wait_ms: 100})
      wait(fn -> match?({:ok, _, _}, Client2.update_metadata()) end)

      {:ok, a} = Client.subscribe([topic], opts)
      assert_receive {:grada_rebalance, ^a, :partitions_assigned, tps}, 30_000
      # a static member (the broker names it after its group_instance_id)
      assert "static-1-" <> _ = :sys.get_state(a).member_id

      {:ok, b} = Client2.subscribe([topic], opts)
      assert_receive {:grada_rebalance, ^b, :partitions_assigned, ^tps}, 30_000
      assert_receive {:grada_rebalance, ^a, :partitions_revoked, ^tps}, 30_000
      assert_receive {:EXIT, ^a, {:shutdown, :fenced_instance_id}}, 30_000
      Grada.unsubscribe(b)
    end

    test "a worker stuck past max_poll_interval_ms makes the member rejoin" do
      topic = new_topic(1)
      group = "cg-#{topic}"

      {:ok, a} =
        Client.subscribe([topic],
          group_id: group,
          auto_offset_reset: :earliest,
          max_poll_interval_ms: 2_000,
          rebalance_listener: self()
        )

      assert_receive {:grada_rebalance, ^a, :partitions_assigned, [_]}, 30_000
      {:ok, _} = Client.send_sync(topic, "block", partition: 0)
      assert_receive {:record, %Grada.ConsumerRecord{value: "block"}}, 10_000

      # the stuck worker is stopped in the rebalance and started again
      assert_receive {:grada_rebalance, ^a, :partitions_revoked, [_]}, 10_000
      assert_receive {:grada_rebalance, ^a, :partitions_assigned, [_]}, 30_000
      assert_receive {:record, %Grada.ConsumerRecord{value: "block"}}, 10_000
      Grada.unsubscribe(a)
    end

    test "cooperative-sticky: a joining member takes partitions without stopping the rest" do
      topic = new_topic(4)
      group = "cg-#{topic}"
      start_supervised!({Client2, bootstrap_servers: @servers, fetch_max_wait_ms: 100})
      wait(fn -> match?({:ok, _, _}, Client2.update_metadata()) end)
      opts = [group_id: group, partition_assignment_strategy: ["cooperative-sticky"]]

      {:ok, a} = Client.subscribe([topic], [rebalance_listener: self()] ++ opts)
      assert_receive {:grada_rebalance, ^a, :partitions_assigned, tps}, 30_000
      assert length(tps) == 4

      {:ok, b} = Client2.subscribe([topic], [rebalance_listener: self()] ++ opts)
      # A gives up two partitions only, B gets them in the second round
      assert_receive {:grada_rebalance, ^a, :partitions_revoked, revoked}, 30_000
      assert length(revoked) == 2
      assert_receive {:grada_rebalance, ^b, :partitions_assigned, []}, 30_000
      assert_receive {:grada_rebalance, ^b, :partitions_assigned, given}, 30_000
      assert Enum.sort(given) == Enum.sort(revoked)
      refute_received {:grada_rebalance, ^a, :partitions_revoked, _}
      assert map_size(:sys.get_state(a).workers) == 2

      Grada.unsubscribe(b)
      back = next_assigned(a)
      assert Enum.sort(back) == Enum.sort(revoked)
      Grada.unsubscribe(a)
    end

    test "roundrobin when every member prefers it" do
      topic = new_topic(2)
      group = "cg-#{topic}"

      {:ok, a} =
        Client.subscribe([topic], group_id: group, partition_assignment_strategy: ["roundrobin"])

      wait(fn ->
        match?({:ok, %{state: "Stable"}}, Grada.Groups.describe_group(Client, group))
      end)

      assert {:ok, %{protocol: "roundrobin"}} = Grada.Groups.describe_group(Client, group)
      Grada.unsubscribe(a)
    end

    test "a new member resumes from the group's committed offsets" do
      topic = new_topic(1)
      group = "cg-#{topic}"
      :persistent_term.put({Client, :after_poll_reply}, :commit)
      for i <- 0..2, do: {:ok, _} = Client.send_sync(topic, "v#{i}", partition: 0)

      {:ok, a} = Client.subscribe([topic], group_id: group, auto_offset_reset: :earliest)
      for i <- 0..2, do: assert_receive({:record, %Grada.ConsumerRecord{offset: ^i}}, 30_000)
      assert_receive {:committed, ^topic, 0, 3, :ok}, 10_000
      Grada.unsubscribe(a)
      flush()

      for i <- 3..4, do: {:ok, _} = Client.send_sync(topic, "v#{i}", partition: 0)
      {:ok, b} = Client.subscribe([topic], group_id: group, auto_offset_reset: :earliest)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 3}}, 30_000
      refute_received {:record, %Grada.ConsumerRecord{offset: 0}}
      Grada.unsubscribe(b)
    end
  end

  describe "auto-commit" do
    test "a member that never returns :commit commits its position, and the next resumes there" do
      topic = new_topic(1)
      group = "ac-#{topic}"
      for i <- 0..2, do: {:ok, _} = Client.send_sync(topic, "v#{i}", partition: 0)

      opts = [group_id: group, auto_offset_reset: :earliest, auto_commit_interval_ms: 200]
      {:ok, a} = Client.subscribe([topic], opts)
      for i <- 0..2, do: assert_receive({:record, %Grada.ConsumerRecord{offset: ^i}}, 30_000)
      assert_receive {:committed, ^topic, 0, 3, :ok}, 10_000

      # and once more as it stops, for what came after the last interval
      {:ok, _} = Client.send_sync(topic, "v3", partition: 0)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 3}}, 30_000
      Grada.unsubscribe(a)
      assert_received {:committed, ^topic, 0, 4, :ok}
      flush()

      {:ok, _} = Client.send_sync(topic, "v4", partition: 0)
      {:ok, b} = Client.subscribe([topic], opts)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 4}}, 30_000
      refute_received {:record, %Grada.ConsumerRecord{offset: 3}}
      Grada.unsubscribe(b)
    end

    test "enable_auto_commit: false commits nothing" do
      topic = new_topic(1)
      group = "nac-#{topic}"
      {:ok, _} = Client.send_sync(topic, "v0", partition: 0)

      {:ok, a} =
        Client.subscribe([topic],
          group_id: group,
          auto_offset_reset: :earliest,
          enable_auto_commit: false,
          auto_commit_interval_ms: 100
        )

      assert_receive {:record, %Grada.ConsumerRecord{offset: 0}}, 30_000
      Grada.unsubscribe(a)
      refute_received {:committed, ^topic, 0, _, _}
      assert {:ok, %{0 => nil}} == Client.committed(topic, group)
    end
  end

  describe "group admin" do
    test "list, describe and coordinator of an active group" do
      topic = new_topic(1)
      group = "adm-#{topic}"
      {:ok, a} = Client.subscribe([topic], group_id: group, rebalance_listener: self())
      assert_receive {:grada_rebalance, ^a, :partitions_assigned, _}, 30_000

      assert {:ok, %{id: id}} = Grada.Groups.get_group_coordinator(Client, group)
      assert is_integer(id)
      assert {:ok, groups} = Grada.Groups.list_groups(Client)
      assert Map.has_key?(groups, group)

      assert {:ok, %{state: "Stable", protocol: "range", members: members}} =
               Grada.Groups.describe_group(Client, group)

      assert map_size(members) == 1
      Grada.unsubscribe(a)
    end

    test "Admin: list, describe, lag, delete offsets and remove members" do
      alias Grada.Admin
      topic = new_topic(2)
      group = "adm2-#{topic}"
      for i <- 0..4, do: {:ok, _} = Client.send_sync(topic, "v#{i}", partition: 0)

      opts = [group_id: group, group_instance_id: "inst-1", rebalance_listener: self()]
      {:ok, a} = Client.subscribe([topic], opts)
      assert_receive {:grada_rebalance, ^a, :partitions_assigned, [_, _]}, 30_000

      assert {:ok, groups} = Admin.list_consumer_groups(Client)

      assert %{group_id: ^group, protocol_type: "consumer"} =
               Enum.find(groups, &(&1.group_id == group))

      assert {:ok, stable} = Admin.list_consumer_groups(Client, states: ["Stable"])
      assert Enum.any?(stable, &(&1.group_id == group))

      assert {:ok, %{^group => description}} = Admin.describe_consumer_groups(Client, [group])

      assert %{state: "Stable", partition_assignor: "range", coordinator: id, members: [member]} =
               description

      assert is_integer(id)
      assert %{group_instance_id: "inst-1", client_id: "grada", assignment: assignment} = member
      assert Enum.sort(assignment) == [{topic, 0}, {topic, 1}]

      # the member and its partitions in the client's status
      assert [%{group_id: ^group, member_id: member_id, assignment: [{^topic, 0}, {^topic, 1}]}] =
               Enum.filter(Client.status().groups, &(&1.group_id == group))

      assert member_id == member.member_id

      assert {:error, {{^topic, _}, :group_subscribed_to_topic}} =
               Admin.delete_consumer_group_offsets(Client, group, [{topic, 0}])

      assert {:error, :unknown_member_id} =
               Admin.remove_members_from_consumer_group(Client, group, ["nobody"])

      assert :ok = Admin.remove_members_from_consumer_group(Client, group, ["inst-1"])
      Grada.unsubscribe(a)

      wait(fn ->
        match?(
          {:ok, %{^group => %{state: "Empty"}}},
          Admin.describe_consumer_groups(Client, [group])
        )
      end)

      assert :ok =
               Admin.alter_consumer_group_offsets(Client, group, %{
                 {topic, 0} => 2,
                 {topic, 1} => 0
               })

      assert {:ok,
              %{{^topic, 0} => %{committed: 2, end_offset: 5, lag: 3}, {^topic, 1} => %{lag: 0}}} =
               Admin.list_consumer_group_lag(Client, group)

      assert :ok = Admin.delete_consumer_group_offsets(Client, group, [{topic, 0}])
      assert {:ok, offsets} = Admin.list_consumer_group_offsets(Client, group)
      assert Map.keys(offsets) == [{topic, 1}]

      assert {:ok, %{"no-such-group" => %{state: "Dead", members: []}}} =
               Admin.describe_consumer_groups(Client, ["no-such-group"])
    end

    test "status/1 and the commit and lag telemetry of a consumer" do
      topic = new_topic(1)
      group = "st-#{topic}"
      test = self()
      events = [[:grada, :consumer, :commit], [:grada, :consumer, :fetch]]
      handler = fn event, m, meta, _ -> send(test, {:event, event, m, meta}) end
      :telemetry.attach_many("grada-it", events, handler, nil)
      on_exit(fn -> :telemetry.detach("grada-it") end)

      for i <- 0..2, do: {:ok, _} = Client.send_sync(topic, "v#{i}", partition: 0)
      :persistent_term.put({Client, :after_poll_reply}, :commit)
      {:ok, _} = Grada.Consumer.start(Client, topic, 0, start_at: :earliest, group_id: group)

      assert_receive {:event, [:grada, :consumer, :fetch], %{lag: 0, records: 3},
                      %{topic: ^topic}},
                     10_000

      assert_receive {:event, [:grada, :consumer, :commit], %{offset: 3, duration: d},
                      %{topic: ^topic, group_id: ^group, result: :ok}},
                     10_000

      assert d > 0
      status = Client.status()
      assert [consumer] = Enum.filter(status.consumers.partitions, &(&1.topic == topic))

      assert %{position: 3, high_watermark: 3, lag: 0, last_committed: 3, group_id: ^group} =
               consumer

      assert [producer] = Enum.filter(status.producers.partitions, &(&1.topic == topic))
      assert %{in_flight: 0, ready: 0, retrying: 0, producer_id: pid} = producer
      assert pid >= 0
      assert %{1 => %{connections: connections}} = status.brokers
      assert :fetcher in connections
    end
  end

  describe "connections" do
    test "idle connections close and reconnect on demand" do
      configure(Client, connections_max_idle_ms: 300)
      topic = new_topic(1)
      Process.sleep(1_000)
      assert {:ok, _} = Client.send_sync(topic, "after idle", partition: 0)
      configure(Client, [])
    end

    test "two services at once keep separate config" do
      start_supervised!({Client2, bootstrap_servers: @servers, acks: 0})
      wait(fn -> match?({:ok, _, _}, Client2.update_metadata()) end)
      topic = new_topic(1)

      assert {:ok, %Grada.RecordMetadata{offset: :unknown}} =
               Client2.send_sync(topic, "a", partition: 0)

      assert {:ok, %Grada.RecordMetadata{offset: 1}} = Client.send_sync(topic, "b", partition: 0)
    end
  end

  ## Helpers

  defp new_topic(partitions) do
    topic = "api-#{System.os_time(:millisecond)}-#{System.unique_integer([:positive])}"
    :ok = Client.create_topic(topic, num_partitions: partitions)
    topic
  end

  defp configure(client, extra) do
    Grada.Config.put_config(
      client,
      [bootstrap_servers: @servers, fetch_max_wait_ms: 100] ++ extra
    )
  end

  defp collect(0, acc), do: acc

  defp collect(n, acc) do
    receive do
      {tag, %Grada.ConsumerRecord{} = r} when tag in [:record, :record2] ->
        collect(n - 1, [r | acc])
    after
      30_000 -> acc
    end
  end

  defp flush() do
    receive do
      _ -> flush()
    after
      200 -> :ok
    end
  end

  defp kafka!(cmd) do
    {out, status} =
      System.cmd("docker", ["compose", "-f", @compose, "exec", "-T", "kafka", "sh", "-c", cmd],
        stderr_to_stdout: true
      )

    assert status == 0, out
    out
  end

  # the next partitions_assigned with partitions: every rebalance reports
  # one, empty when nothing new was assigned
  defp next_assigned(pid) do
    assert_receive {:grada_rebalance, ^pid, :partitions_assigned, tps}, 30_000
    if tps == [], do: next_assigned(pid), else: tps
  end

  defp wait(fun, tries \\ 100) do
    cond do
      fun.() ->
        :ok

      tries == 0 ->
        flunk("condition not met")

      true ->
        Process.sleep(100)
        wait(fun, tries - 1)
    end
  end
end

defmodule Grada.BroadwayPrimitivesClient do
  use Grada
end

defmodule Grada.BroadwayPrimitivesTest do
  use ExUnit.Case, async: false

  @moduletag :capture_log

  alias Grada.BroadwayPrimitivesClient, as: Client
  alias Grada.{FakeBroker, Fetcher, Groups}
  alias Grada.Group.{Coordinator, Member, Protocol}

  @api_offset_commit 8
  @api_offset_fetch 9
  @api_find_coordinator 10
  @api_join_group 11
  @api_heartbeat 12
  @api_leave_group 13
  @api_sync_group 14

  setup do
    {:ok, broker} = FakeBroker.start_link(%{"t1" => 2, "t2" => 1})
    servers = ["127.0.0.1:#{FakeBroker.port(broker)}"]
    start_supervised!({Client, bootstrap_servers: servers, metadata_max_age_ms: 60_000})

    wait(fn -> match?({:ok, %{"t1" => _, "t2" => _}}, Client.list_topics()) end)

    wait(fn ->
      match?(
        %{22 => {:INIT_PRODUCER_ID, vsn}} when vsn >= 3,
        Grada.Service.get_api_versions(Client)
      )
    end)

    %{broker: broker, port: FakeBroker.port(broker)}
  end

  defp wait(fun, tries \\ 100) do
    if fun.() do
      :ok
    else
      if tries == 0, do: flunk("condition not met before timeout")
      Process.sleep(20)
      wait(fun, tries - 1)
    end
  end

  defp coord_reply(port), do: <<0::16, 1::32, 9::16, "127.0.0.1", port::32>>

  defp kstr(bin), do: <<byte_size(bin)::16, bin::binary>>

  describe "Fetcher scoping" do
    test "isolates fetchers and deliveries per scope on the same service and partition" do
      {:ok, %{offset: 0}} = Client.send_sync("t1", "m0", partition: 0)
      {:ok, %{offset: 1}} = Client.send_sync("t1", "m1", partition: 0)

      {:ok, f_default} = Fetcher.get(Client, 1)
      {:ok, f_g1} = Fetcher.get(Client, 1, {:group, "g1"})
      {:ok, f_g2} = Fetcher.get(Client, 1, {:group, "g2"})

      assert f_default != f_g1
      assert f_g1 != f_g2
      assert Fetcher.get(Client, 1, {:group, "g1"}) == {:ok, f_g1}

      ref1 = make_ref()
      ref2 = make_ref()
      Fetcher.fetch(f_g1, ref1, "t1", 0, 0, -1)
      Fetcher.fetch(f_g2, ref2, "t1", 0, 1, -1)

      assert_receive {{:grada_fetch, ^ref1}, 0, _, {:ok, %{records: recs1}}}, 5_000
      assert_receive {{:grada_fetch, ^ref2}, 1, _, {:ok, %{records: recs2}}}, 5_000

      assert {:ok, [%{offset: 0, value: "m0"}, %{offset: 1, value: "m1"}], 2} =
               decode_recs(recs1, "t1", 0)

      assert {:ok, [%{offset: 1, value: "m1"}], 2} = decode_recs(recs2, "t1", 0)
    end
  end

  describe "Groups.offset_fetch_many/3 and Groups.offset_commit_many/4" do
    test "handles empty inputs without RPCs" do
      assert {:ok, %{}} = Groups.offset_fetch_many(Client, "empty-cg", [])
      assert {:ok, %{}} = Groups.offset_commit_many(Client, "empty-cg", %{})
    end

    test "fetches and commits multiple topics and partitions and retries on stale coordinator",
         %{broker: broker, port: port} do
      group = "many-cg-#{System.unique_integer([:positive])}"
      on_exit(fn -> Groups.invalidate_coordinator(Client, group) end)

      # OffsetFetch v1: num_topics=2 -> t1 (p0=12, p1=-1 no_offset), t2 (p0=44)
      t1_fetch =
        kstr("t1") <>
          <<2::32>> <>
          <<0::32, 12::signed-64, -1::signed-16, 0::16>> <>
          <<1::32, -1::signed-64, -1::signed-16, 0::16>>

      t2_fetch =
        kstr("t2") <>
          <<1::32>> <>
          <<0::32, 44::signed-64, -1::signed-16, 0::16>>

      fetch_ok = <<2::32, t1_fetch::binary, t2_fetch::binary>>

      # Stale coordinator error code 16 (:not_coordinator_for_group) on first attempt
      stale_fetch =
        <<1::32, kstr("t1")::binary, 1::32, 0::32, -1::signed-64, -1::signed-16, 16::16>>

      FakeBroker.on(broker, @api_find_coordinator, fn _, _ -> {:reply, coord_reply(port)} end, 10)

      {:ok, agent} = Agent.start_link(fn -> [stale_fetch, fetch_ok] end)

      FakeBroker.on(
        broker,
        @api_offset_fetch,
        fn _, _ ->
          bin =
            Agent.get_and_update(agent, fn
              [h] -> {h, [h]}
              [h | t] -> {h, t}
            end)

          {:reply, bin}
        end,
        2
      )

      assert {:ok, %{{"t1", 0} => {:ok, 12}, {"t1", 1} => :no_offset, {"t2", 0} => {:ok, 44}}} =
               Groups.offset_fetch_many(Client, group, [{"t1", 0}, {"t1", 1}, {"t2", 0}])

      # Stale retry means FindCoordinator called twice and OffsetFetch twice
      assert length(FakeBroker.requests(broker, @api_offset_fetch)) == 2

      # OffsetCommit v2 multi-topic reply (first attempt returns error 16, second returns ok + partial error 3 unknown_topic_or_partition)
      stale_commit = <<1::32, kstr("t1")::binary, 1::32, 0::32, 16::16>>

      commit_mixed =
        <<2::32>> <>
          kstr("t1") <>
          <<2::32, 0::32, 0::16, 1::32, 0::16>> <>
          kstr("t2") <> <<1::32, 0::32, 3::16>>

      {:ok, c_agent} = Agent.start_link(fn -> [stale_commit, commit_mixed] end)

      FakeBroker.on(
        broker,
        @api_offset_commit,
        fn _, _ ->
          bin =
            Agent.get_and_update(c_agent, fn
              [h] -> {h, [h]}
              [h | t] -> {h, t}
            end)

          {:reply, bin}
        end,
        2
      )

      assert {:ok,
              %{
                {"t1", 0} => :ok,
                {"t1", 1} => :ok,
                {"t2", 0} => {:error, {:kafka_error, :unknown_topic_or_partition}}
              }} =
               Groups.offset_commit_many(
                 Client,
                 group,
                 %{{"t1", 0} => 13, {"t1", 1} => 5, {"t2", 0} => 45},
                 generation: 3,
                 member: "m-1"
               )

      assert length(FakeBroker.requests(broker, @api_offset_commit)) == 2
    end
  end

  describe "Coordinator.update_topics/2 and Member.register/2" do
    defmodule DummyMember do
      use GenServer
      @behaviour Member

      def start_link(test_pid), do: GenServer.start_link(__MODULE__, test_pid)

      @impl Member
      def assignments_received(pid, member_id, generation_id, assignments) do
        GenServer.call(pid, {:assigned, member_id, generation_id, assignments})
      end

      @impl Member
      def assignments_revoked(pid) do
        GenServer.call(pid, :revoked)
      end

      @impl GenServer
      def init(test_pid) do
        Member.register(Client, "dyn-cg")
        {:ok, %{test_pid: test_pid, assignment: [], generation_id: nil}}
      end

      @impl GenServer
      def handle_call({:assigned, _member_id, gen, assignments}, _from, state) do
        tps = Enum.map(assignments, &{&1.topic, &1.partition})
        send(state.test_pid, {:member_assigned, gen, Enum.sort(tps)})
        {:reply, :ok, %{state | assignment: tps, generation_id: gen}}
      end

      def handle_call(:revoked, _from, state) do
        {:reply, :ok, %{state | assignment: []}}
      end

      def handle_call(:status, _from, state) do
        {:reply,
         {:ok,
          %{
            group_id: "dyn-cg",
            topics: ["t1"],
            member_id: "m1",
            group_instance_id: nil,
            generation_id: state.generation_id,
            assignment: Enum.sort(state.assignment)
          }}, state}
      end
    end

    test "triggers rebalance when topics change and reports external member in Grada.status/1", %{
      broker: broker,
      port: port
    } do
      group = "dyn-cg"
      on_exit(fn -> Groups.invalidate_coordinator(Client, group) end)

      FakeBroker.on(broker, @api_find_coordinator, fn _, _ -> {:reply, coord_reply(port)} end, 20)

      sub_meta = Protocol.encode_subscription(["t1"])
      {:ok, gen_agent} = Agent.start_link(fn -> 0 end)

      FakeBroker.on(
        broker,
        @api_join_group,
        fn _, _ ->
          gen = Agent.get_and_update(gen_agent, fn g -> {g + 1, g + 1} end)

          {:reply,
           <<0::16, gen::signed-32>> <>
             kstr("range") <>
             kstr("m1") <>
             kstr("m1") <>
             <<1::32>> <> kstr("m1") <> <<byte_size(sub_meta)::32, sub_meta::binary>>}
        end,
        10
      )

      {:ok, sync_agent} = Agent.start_link(fn -> 0 end)

      FakeBroker.on(
        broker,
        @api_sync_group,
        fn _, _ ->
          step = Agent.get_and_update(sync_agent, fn s -> {s + 1, s + 1} end)

          tps =
            if step == 1,
              do: [{"t1", [0, 1]}],
              else: [{"t1", [0, 1]}, {"t2", [0]}]

          bin = Protocol.encode_assignment(tps)
          {:reply, <<0::16, byte_size(bin)::32, bin::binary>>}
        end,
        10
      )

      FakeBroker.on(broker, @api_heartbeat, fn _, _ -> {:reply, <<0::16>>} end, 20)
      FakeBroker.on(broker, @api_leave_group, fn _, _ -> {:reply, <<0::16>>} end, 10)

      {:ok, member} = DummyMember.start_link(self())

      {:ok, coord} =
        Coordinator.start_link(Client, group, ["t1"], DummyMember, member,
          rejoin_delay_ms: 50,
          heartbeat_interval_ms: 5_000
        )

      assert_receive {:member_assigned, 1, [{"t1", 0}, {"t1", 1}]}, 5_000

      # Unchanged set (different order) and empty list must NOT trigger rebalance
      :ok = Coordinator.update_topics(coord, ["t1", "t1"])
      :ok = Coordinator.update_topics(coord, [])
      Process.sleep(50)
      refute_received {:member_assigned, _, _}

      # Adding "t2" must trigger rebalance -> generation 2
      :ok = Coordinator.update_topics(coord, ["t1", "t2"])
      assert_receive {:member_assigned, 2, [{"t1", 0}, {"t1", 1}, {"t2", 0}]}, 5_000

      # External registered Member appears in Grada.status/1
      status = Grada.status(Client)

      assert [
               %{
                 group_id: "dyn-cg",
                 generation_id: 2,
                 assignment: [{"t1", 0}, {"t1", 1}, {"t2", 0}]
               }
             ] =
               status.groups

      :ok = Coordinator.stop(coord)
      GenServer.stop(member)
    end
  end

  defp decode_recs(bin, topic, partition) do
    {status, acc, next} =
      Grada.Decode.fold_records(
        bin,
        MapSet.new(),
        [],
        fn recs, acc -> {:cont, [recs | acc]} end,
        {
          topic,
          partition
        }
      )

    flat = acc |> Enum.reverse() |> List.flatten()
    {status, flat, next}
  end
end

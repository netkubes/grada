defmodule Grada.GroupsTest do
  use ExUnit.Case, async: true

  alias Grada.Groups

  describe "parse_offset_fetch_partition/1" do
    test "committed offset with metadata" do
      assert Groups.parse_offset_fetch_partition(%{
               id: 0,
               offset: 42,
               metadata: "MyClient"
             }) == {:ok, "MyClient", 42}
    end

    test "offset -1 means no committed offset" do
      assert Groups.parse_offset_fetch_partition(%{id: 0, offset: -1, metadata: ""}) ==
               {:ok, :no_offset}
    end

    test "unknown_topic_or_partition (any offset) is no_offset" do
      # Some brokers attach this error when the group never committed.
      assert Groups.parse_offset_fetch_partition(%{
               id: 0,
               offset: -1,
               metadata: "",
               error: :unknown_topic_or_partition
             }) == {:ok, :no_offset}

      assert Groups.parse_offset_fetch_partition(%{
               id: 0,
               offset: 0,
               metadata: "",
               error: :unknown_topic_or_partition
             }) == {:ok, :no_offset}
    end

    test "not_coordinator_for_group surfaces for cache invalidation" do
      assert Groups.parse_offset_fetch_partition(%{
               id: 0,
               offset: -1,
               metadata: "",
               error: :not_coordinator_for_group
             }) == {:error, :not_coordinator_for_group}
    end

    test "group_coordinator_not_available surfaces for cache invalidation" do
      assert Groups.parse_offset_fetch_partition(%{
               id: 0,
               offset: 0,
               metadata: "",
               error: :group_coordinator_not_available
             }) == {:error, :group_coordinator_not_available}
    end

    test "other partition errors are wrapped (even with offset -1)" do
      assert Groups.parse_offset_fetch_partition(%{
               id: 0,
               offset: -1,
               metadata: "",
               error: :request_timed_out
             }) == {:error, {:kafka_error, :request_timed_out}}
    end
  end

  describe "coordinator cache" do
    test "invalidate_coordinator is safe when nothing is cached" do
      assert :ok =
               Groups.invalidate_coordinator(FakeService, "test-group-#{System.unique_integer()}")
    end

    test "invalidate_coordinator clears a previously stored broker id" do
      group = "cache-group-#{System.unique_integer()}"
      key = {Groups, FakeService, :coordinator, group}

      :persistent_term.put(key, 7)
      assert :persistent_term.get(key) == 7

      assert :ok = Groups.invalidate_coordinator(FakeService, group)
      assert :persistent_term.get(key, :none) == :none
    end
  end

  describe "retry_coordinator/2" do
    # answers each call with the next result, then with the last one
    defp results(list) do
      {:ok, agent} = Agent.start_link(fn -> list end)

      fn ->
        Agent.get_and_update(agent, fn
          [last] -> {last, [last]}
          [next | rest] -> {next, rest}
        end)
      end
    end

    test "retries while the coordinator is not ready" do
      fun =
        results([
          {:error, {:kafka_error, :group_coordinator_not_available}},
          {:error, :not_coordinator_for_group},
          {:error, {:kafka_error, :group_load_in_progress}},
          {:ok, %{0 => 5}}
        ])

      assert {:ok, %{0 => 5}} = Groups.retry_coordinator(fun)
    end

    test "other errors are returned at once" do
      fun = results([{:error, {:kafka_error, :group_authorization_failed}}, {:ok, :never}])
      assert {:error, {:kafka_error, :group_authorization_failed}} = Groups.retry_coordinator(fun)
    end

    test "gives up after its tries" do
      fun = results([{:error, :group_coordinator_not_available}])
      assert {:error, :group_coordinator_not_available} = Groups.retry_coordinator(fun, 2)
    end
  end
end

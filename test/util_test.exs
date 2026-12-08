defmodule Grada.UtilTest do
  use ExUnit.Case, async: true

  alias Grada.Util

  describe "to_map/1" do
    test "an empty list is an empty map" do
      assert Util.to_map([]) == %{}
    end

    test "converts keyword lists to maps" do
      assert Util.to_map(a: 1, b: 2) == %{a: 1, b: 2}
    end

    test "converts nested keyword lists" do
      assert Util.to_map(a: [b: 1]) == %{a: %{b: 1}}
    end

    test "keeps plain lists as lists" do
      assert Util.to_map(list: [1, 2, 3]) == %{list: [1, 2, 3]}
    end

    test "keeps maps as maps" do
      assert Util.to_map(%{a: 1}) == %{a: 1}
    end

    test "handles mixed nested structures" do
      assert Util.to_map(brokers: [[host: "h1", port: 9092], [host: "h2", port: 9093]]) ==
               %{brokers: [%{host: "h1", port: 9092}, %{host: "h2", port: 9093}]}
    end
  end

  describe "normalize_map/1" do
    test "converts existing-atom string keys to atoms" do
      assert Util.normalize_map(%{"host" => "h"}) == %{host: "h"}
    end

    test "keeps unknown string keys as strings" do
      assert Util.normalize_map(%{"definitely_not_an_atom_xyz" => 1}) ==
               %{"definitely_not_an_atom_xyz" => 1}
    end
  end

  describe "map_merge/2 (deep merge)" do
    test "merges nested maps" do
      assert Util.map_merge(%{a: %{b: 1, c: 2}}, %{a: %{b: 9}}) == %{a: %{b: 9, c: 2}}
    end

    test "update wins on non-map conflicts" do
      assert Util.map_merge(%{a: 1}, %{a: 2}) == %{a: 2}
    end
  end

  describe "safe_call/3" do
    test "returns :process_not_found for a dead pid" do
      pid = spawn(fn -> :ok end)
      ref = Process.monitor(pid)
      assert_receive {:DOWN, ^ref, :process, ^pid, _}
      assert Util.safe_call(pid, :anything, 1000) == :process_not_found
    end

    test "returns the reply for a live genserver" do
      {:ok, pid} = GenServer.start_link(Grada.EchoServer, [])
      assert Util.safe_call(pid, :ping, 1000) == :pong
    end

    @tag :capture_log
    test "returns :process_not_found when callee shuts down cleanly, propagates crashes" do
      defmodule ShutdownServer do
        use GenServer
        def init(_), do: {:ok, nil}
        def handle_call(:shutdown, _from, state), do: {:stop, {:shutdown, :closed}, state}
        def handle_call(:crash, _from, _state), do: raise("boom")
      end

      {:ok, pid1} = GenServer.start(ShutdownServer, [])
      assert Util.safe_call(pid1, :shutdown, 1000) == :process_not_found

      {:ok, pid2} = GenServer.start(ShutdownServer, [])
      assert catch_exit(Util.safe_call(pid2, :crash, 1000)) != :process_not_found
    end
  end

  describe "send_priority/2" do
    test "a priority message goes ahead of those already queued" do
      me = self()

      pid =
        spawn(fn ->
          send(me, {:alias, Util.priority_alias()})

          receive do
            :go -> :ok
          end

          receive do
            msg -> send(me, {:first, msg})
          end
        end)

      assert_receive {:alias, reply_to}
      for i <- 1..100, do: send(pid, {:record, i})
      Util.send_priority(reply_to, :ack)
      send(pid, :go)

      # priority messages need OTP 28 (EEP 76); before, the alias is the pid
      # and the message waits its turn
      if String.to_integer(System.otp_release()) >= 28 do
        assert_receive {:first, :ack}
      else
        assert is_pid(reply_to)
        assert_receive {:first, {:record, 1}}
      end
    end
  end
end

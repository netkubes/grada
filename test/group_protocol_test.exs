defmodule Grada.Group.ProtocolTest do
  use ExUnit.Case, async: true

  alias Grada.Group.Protocol

  describe "subscription round-trip" do
    test "topics and empty user data" do
      bin = Protocol.encode_subscription(["orders", "payments"])
      assert {:ok, %{topics: topics, version: 0}} = Protocol.decode_subscription(bin)
      assert Enum.sort(topics) == ["orders", "payments"]
    end

    test "empty topic list" do
      bin = Protocol.encode_subscription([])
      assert {:ok, %{topics: []}} = Protocol.decode_subscription(bin)
    end
  end

  describe "assignment round-trip" do
    test "multi-topic partitions" do
      assignment = [{"orders", [0, 2]}, {"payments", [1]}]
      bin = Protocol.encode_assignment(assignment)
      assert {:ok, %{topic_partitions: tps}} = Protocol.decode_assignment(bin)
      assert Enum.sort(tps) == Enum.sort(assignment)
    end

    test "empty assignment" do
      bin = Protocol.encode_assignment([])
      assert {:ok, %{topic_partitions: []}} = Protocol.decode_assignment(bin)
    end

    test "nil/empty decode" do
      assert {:ok, %{topic_partitions: []}} = Protocol.decode_assignment(<<>>)
      assert {:ok, %{topic_partitions: []}} = Protocol.decode_assignment(nil)
    end
  end
end

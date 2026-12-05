defmodule Grada.Group.AssignorTest do
  use ExUnit.Case, async: true

  doctest Grada.Group.Assignor

  alias Grada.Group.Assignor

  # The examples of the Java client's RangeAssignor and RoundRobinAssignor docs
  @both [{"C0", ["t0", "t1"]}, {"C1", ["t0", "t1"]}]
  @partitions %{"t0" => 3, "t1" => 3}

  test "range: consecutive partitions of each topic, the first members one more" do
    assert Assignor.assign("range", @both, @partitions) == %{
             "C0" => [{"t0", [0, 1]}, {"t1", [0, 1]}],
             "C1" => [{"t0", [2]}, {"t1", [2]}]
           }
  end

  test "roundrobin: every partition in turn" do
    assert Assignor.assign("roundrobin", @both, @partitions) == %{
             "C0" => [{"t0", [0, 2]}, {"t1", [1]}],
             "C1" => [{"t0", [1]}, {"t1", [0, 2]}]
           }
  end

  test "roundrobin skips members not subscribed to the topic" do
    subscriptions = [{"C0", ["t0"]}, {"C1", ["t0", "t1"]}, {"C2", ["t0", "t1", "t2"]}]

    assert Assignor.assign("roundrobin", subscriptions, %{"t0" => 1, "t1" => 2, "t2" => 3}) == %{
             "C0" => [{"t0", [0]}],
             "C1" => [{"t1", [0]}],
             "C2" => [{"t1", [1]}, {"t2", [0, 1, 2]}]
           }
  end

  test "members are ordered by id, not by arrival" do
    reversed = Enum.reverse(@both)

    for strategy <- Assignor.strategies(),
        do: assert(Assignor.assign(strategy, reversed, @partitions) == Assignor.assign(strategy, @both, @partitions))
  end

  test "more members than partitions: the rest get nothing" do
    members = for i <- 0..3, do: {"C#{i}", ["t"]}

    for strategy <- Assignor.strategies() do
      assignment = Assignor.assign(strategy, members, %{"t" => 2})
      assert map_size(assignment) == 4
      assert Enum.count(assignment, fn {_, tps} -> tps == [] end) == 2
    end
  end

  describe "cooperative-sticky" do
    @t %{"t" => 4}

    test "a new group is balanced" do
      assert Assignor.assign("cooperative-sticky", [{"A", ["t"]}, {"B", ["t"]}], @t) == %{
               "A" => [{"t", [0, 2]}],
               "B" => [{"t", [1, 3]}]
             }
    end

    test "a member joining gets its share in a second round, nothing else moves" do
      first = [{"A", ["t"], [{"t", [0, 1, 2, 3]}], 1}, {"B", ["t"], [], -1}]
      round1 = Assignor.assign("cooperative-sticky", first, @t)
      # A gives up two partitions; nobody gets them yet
      assert [{"t", kept}] = round1["A"]
      assert length(kept) == 2
      assert round1["B"] == []

      second = [{"A", ["t"], round1["A"], 2}, {"B", ["t"], [], -1}]
      round2 = Assignor.assign("cooperative-sticky", second, @t)
      assert round2["A"] == round1["A"]
      assert [{"t", given}] = round2["B"]
      assert Enum.sort(kept ++ given) == [0, 1, 2, 3]
    end

    test "a member leaving: the others take its partitions at once" do
      subscriptions = [{"A", ["t"], [{"t", [0, 1]}], 3}]
      assert Assignor.assign("cooperative-sticky", subscriptions, @t) == %{"A" => [{"t", [0, 1, 2, 3]}]}
    end

    test "conflicting claims: the newest generation keeps the partition" do
      subscriptions = [{"A", ["t"], [{"t", [0]}], 5}, {"B", ["t"], [{"t", [0, 1]}], 4}]
      assignment = Assignor.assign("cooperative-sticky", subscriptions, %{"t" => 2})
      assert assignment["A"] == [{"t", [0]}]
      assert assignment["B"] == [{"t", [1]}]
    end

    test "a partition whose owner dropped its topic moves in a second round" do
      # X still consumes u-0 until it gives it up: nobody else gets it yet
      first = [{"X", ["t"], [{"t", [0]}, {"u", [0]}], 3}, {"Y", ["t", "u"], [], 3}]
      round1 = Assignor.assign("cooperative-sticky", first, %{"t" => 1, "u" => 1})
      assert round1 == %{"X" => [{"t", [0]}], "Y" => []}

      second = [{"X", ["t"], [{"t", [0]}], 4}, {"Y", ["t", "u"], [], 4}]
      round2 = Assignor.assign("cooperative-sticky", second, %{"t" => 1, "u" => 1})
      assert round2["Y"] == [{"u", [0]}]
    end

    test "only subscribers get a topic's partitions" do
      subscriptions = [{"A", ["t", "u"]}, {"B", ["u"]}]
      assignment = Assignor.assign("cooperative-sticky", subscriptions, %{"t" => 2, "u" => 2})
      assert {"t", [0, 1]} in assignment["A"]
      refute Enum.any?(assignment["B"], fn {topic, _} -> topic == "t" end)
    end
  end

  test "a topic without partitions or members" do
    assert Assignor.assign("range", [{"C0", ["t"]}], %{}) == %{"C0" => []}
    assert Assignor.assign("roundrobin", [], %{"t" => 2}) == %{}
  end
end

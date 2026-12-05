defmodule Grada.ConsumerLogicTest do
  use ExUnit.Case, async: true

  # Unit-level checks for recovery/commit policy that don't need a broker.
  # The real Subscriber GenServer needs a live Kafka cluster; here we only
  # assert the pure decision rules.

  describe "monotonic offset commit policy" do
    test "new commit is allowed when nothing has been committed" do
      assert should_commit?(nil, 10)
    end

    test "advancing commit is allowed" do
      assert should_commit?(5, 10)
    end

    test "equal or lower commit is rejected" do
      refute should_commit?(10, 10)
      refute should_commit?(10, 9)
      refute should_commit?(10, 0)
    end
  end

  describe "next_offset reposition policy" do
    test "n greater than last processed offset advances" do
      last = 9
      assert accept_next_offset?(last, 10)
      assert accept_next_offset?(last, 100)
    end

    test "n less than or equal to last processed is rejected" do
      last = 9
      refute accept_next_offset?(last, 9)
      refute accept_next_offset?(last, 0)
      refute accept_next_offset?(last, -1)
    end
  end

  # Mirrors insert_offset/2 and batch_completed {:next_offset, n} guards.
  defp should_commit?(nil, _offset), do: true

  defp should_commit?(last, offset) when is_integer(last) and is_integer(offset),
    do: offset > last

  defp accept_next_offset?(last, n) when is_integer(last) and is_integer(n), do: n > last
end

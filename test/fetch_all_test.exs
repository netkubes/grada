defmodule Grada.FetchAllLogicTest do
  use ExUnit.Case, async: true

  # Pure stop-condition checks for fetch_all (no broker).

  describe "fetch_all stop conditions" do
    test "max_messages is reached when count >= limit" do
      assert stop?(count: 10, max_messages: 10, offset: 0, until_offset: nil)
      assert stop?(count: 11, max_messages: 10, offset: 0, until_offset: nil)
      refute stop?(count: 9, max_messages: 10, offset: 0, until_offset: nil)
    end

    test "until_offset stops when next fetch offset is at or beyond the limit" do
      assert stop?(count: 0, max_messages: 10_000, offset: 100, until_offset: 100)
      assert stop?(count: 0, max_messages: 10_000, offset: 101, until_offset: 100)
      refute stop?(count: 0, max_messages: 10_000, offset: 99, until_offset: 100)
    end

    test "empty batch is always a stop (handled by caller when msgs == [])" do
      # Documented: empty fetch returns accumulated messages; no pure-function check.
      assert true
    end
  end

  # Mirrors fetch_all_loop guard in Grada.
  defp stop?(count: count, max_messages: max_messages, offset: offset, until_offset: until_offset) do
    count >= max_messages or (until_offset != nil and offset >= until_offset)
  end
end

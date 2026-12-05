defmodule Grada.TopicMetadataTest do
  use ExUnit.Case, async: true

  import Grada, only: [topic_metadata_ready?: 3]

  @leader %{leader: 1, isr: [1], replicas: [1]}

  describe "topic_metadata_ready?/3 :present" do
    test "every partition has a leader" do
      topics = %{"t" => %{partitions: %{0 => @leader, 1 => @leader}}}
      assert topic_metadata_ready?(topics, "t", :present)
    end

    test "missing topic, topic error or no partitions" do
      refute topic_metadata_ready?(%{}, "t", :present)
      refute topic_metadata_ready?(%{"t" => %{error: :leader_not_available}}, "t", :present)
      refute topic_metadata_ready?(%{"t" => %{partitions: %{}}}, "t", :present)
    end

    test "a partition without leader or with an error" do
      no_leader = %{"t" => %{partitions: %{0 => @leader, 1 => %{@leader | leader: -1}}}}
      refute topic_metadata_ready?(no_leader, "t", :present)

      error = %{"t" => %{partitions: %{0 => Map.put(@leader, :error, :leader_not_available)}}}
      refute topic_metadata_ready?(error, "t", :present)
    end
  end

  describe "topic_metadata_ready?/3 :absent" do
    test "topic is gone from metadata" do
      assert topic_metadata_ready?(%{"other" => %{partitions: %{0 => @leader}}}, "t", :absent)
      refute topic_metadata_ready?(%{"t" => %{partitions: %{0 => @leader}}}, "t", :absent)
    end
  end
end

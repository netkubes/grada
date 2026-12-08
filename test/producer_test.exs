defmodule Grada.ProducerTest do
  use ExUnit.Case, async: true

  alias Grada.Producer

  describe "key_partition/2" do
    test "empty key is hashed like any other key (Java only treats null specially)" do
      assert Producer.key_partition(8, "") == Producer.key_partition(8, "")
    end

    test "keyed partition is murmur2 as in the Java client" do
      p1 = Producer.key_partition(16, "user-42")
      assert p1 == rem(Bitwise.band(Producer.murmur2("user-42"), 0x7FFFFFFF), 16)
    end

    test "different keys often map differently" do
      partitions =
        for key <- ~w(a b c d e f g h i j), into: MapSet.new() do
          Producer.key_partition(32, key)
        end

      assert MapSet.size(partitions) > 1
    end
  end

  describe "sticky_partition/3" do
    test "stays on a partition for batch_size bytes, then moves to the next" do
      sticky = {:atomics.new(:erlang.system_info(:schedulers), signed: false), 100}

      # run in one process: the counter is per scheduler, which may change
      # between calls otherwise
      partitions =
        Task.async(fn ->
          :erlang.process_flag(:scheduler, 1)
          for _ <- 1..12, do: Producer.sticky_partition(3, sticky, 30)
        end)
        |> Task.await()

      # a 30-byte record goes where its first byte falls: bytes 0, 30, 60, 90
      # -> start; 120, 150, 180 -> next; ... (scheduler 1 starts at partition 1)
      assert partitions == [1, 1, 1, 1, 2, 2, 2, 0, 0, 0, 1, 1]
    end
  end

  describe "murmur2/1" do
    # Vectors from Kafka's UtilsTest.testMurmur2
    test "matches org.apache.kafka.common.utils.Utils.murmur2" do
      vectors = %{
        "21" => -973_932_308,
        "foobar" => -790_332_482,
        "a-little-bit-long-string" => -985_981_536,
        "a-little-bit-longer-string" => -1_486_304_829,
        "lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8" => -58_897_971,
        "abc" => 479_470_107
      }

      for {input, expected} <- vectors do
        assert Producer.murmur2(input) == expected, input
      end
    end
  end

  describe "retriable_produce_error?/1" do
    test "leadership and broker availability errors are retriable" do
      for err <- [
            :not_leader_for_partition,
            :leader_not_available,
            :broker_not_available,
            :broker_id_unknown,
            :network_exception,
            # also retried by the Java client
            :request_timed_out,
            :not_enough_replicas,
            :unknown_topic_or_partition,
            :invalid_message,
            :throttling_quota_exceeded,
            # transport errors on our side
            :timeout,
            :econnrefused
          ] do
        assert Producer.retriable_produce_error?(err)
      end
    end

    test "non-retriable errors" do
      for err <- [
            :message_size_too_large,
            :invalid_required_acks,
            :record_list_too_large,
            :other
          ] do
        refute Producer.retriable_produce_error?(err)
      end
    end
  end

  describe "leader_from_topics/3" do
    test "extracts leader for topic partition" do
      topics = %{
        "events" => %{
          partitions: %{
            0 => %{leader: 2, isr: [2], replicas: [2]},
            1 => %{leader: 3, isr: [3], replicas: [3]}
          }
        }
      }

      assert Producer.leader_from_topics(topics, "events", 0) == {:ok, 2}
      assert Producer.leader_from_topics(topics, "events", 1) == {:ok, 3}
    end

    test "missing topic" do
      assert Producer.leader_from_topics(%{}, "events", 0) == {:error, :topic_not_found}
    end

    test "missing partition" do
      topics = %{"events" => %{partitions: %{0 => %{leader: 1, isr: [], replicas: []}}}}
      assert Producer.leader_from_topics(topics, "events", 9) == {:error, :partition_not_found}
    end

    test "topic-level error" do
      topics = %{"events" => %{error: :unknown_topic_or_partition}}

      assert Producer.leader_from_topics(topics, "events", 0) ==
               {:error, :unknown_topic_or_partition}
    end
  end
end

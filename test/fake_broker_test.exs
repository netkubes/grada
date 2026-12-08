defmodule Grada.FakeBrokerClient do
  use Grada

  @impl true
  def handle_record(%Grada.ConsumerRecord{} = record) do
    send(:persistent_term.get({__MODULE__, :test_pid}), {:record, record})
    Process.sleep(:persistent_term.get({__MODULE__, :record_sleep}, 0))
    if fun = :persistent_term.get({__MODULE__, :record_fun}, nil), do: fun.(record)
    :persistent_term.get({__MODULE__, :record_reply}, :ok)
  end

  @impl true
  def after_poll(topic, partition, next_offset) do
    send(
      :persistent_term.get({__MODULE__, :test_pid}),
      {:after_poll, topic, partition, next_offset}
    )

    :persistent_term.get({__MODULE__, :after_poll_reply}, :ok)
  end
end

defmodule Grada.FakeBrokerBatchClient do
  use Grada

  @impl true
  def handle_records(topic, partition, records) do
    offsets = for %Grada.ConsumerRecord{offset: o} <- records, do: o

    send(
      :persistent_term.get({Grada.FakeBrokerClient, :test_pid}),
      {:records, topic, partition, offsets}
    )

    :ok
  end
end

defmodule Grada.FakeBrokerTest do
  # Producer, consumer and connection behaviour against Grada.FakeBroker
  use ExUnit.Case, async: false

  @moduletag :capture_log

  alias Grada.FakeBroker
  alias Grada.FakeBrokerClient, as: Client

  @produce 0
  @list_offsets 2
  @init_producer_id 22
  @metadata 3

  setup do
    {:ok, broker} = FakeBroker.start_link(%{"t" => 1, "t8" => 8})
    :persistent_term.put({Client, :test_pid}, self())
    :persistent_term.put({Client, :after_poll_reply}, :ok)
    %{broker: broker, servers: ["127.0.0.1:#{FakeBroker.port(broker)}"]}
  end

  defp start(servers, opts \\ []) do
    # start_supervised! stops the service before the next test starts
    start_supervised!({Client, [bootstrap_servers: servers, metadata_max_age_ms: 60_000] ++ opts})

    wait(fn -> match?({:ok, %{"t" => _}}, Client.list_topics()) end)
    # InitProducerId v3+ carries the producer id and epoch. Before ApiVersions
    # the client sends the oldest version, which cannot.
    wait(fn ->
      match?(
        %{22 => {:INIT_PRODUCER_ID, vsn}} when vsn >= 3,
        Grada.Service.get_api_versions(Client)
      )
    end)
  end

  describe "producer batching" do
    test "concurrent send_sync calls share one Produce request and get their own offsets",
         %{broker: broker, servers: servers} do
      start(servers, linger_ms: 100)

      results =
        1..20
        |> Task.async_stream(fn i -> Client.send_sync("t", "v#{i}", partition: 0) end,
          max_concurrency: 20
        )
        |> Enum.map(fn {:ok, {:ok, %Grada.RecordMetadata{offset: o}}} -> o end)

      assert Enum.sort(results) == Enum.to_list(0..19)
      assert length(FakeBroker.requests(broker, @produce)) == 1
      assert length(FakeBroker.log(broker, "t", 0)) == 20
    end

    test "batch_size (bytes) flushes before linger_ms", %{broker: broker, servers: servers} do
      start(servers, linger_ms: 10_000, batch_size: 172)
      value = String.duplicate("x", 30)

      {elapsed, _} =
        :timer.tc(fn ->
          1..9
          |> Task.async_stream(fn _ -> Client.send_sync("t", value, partition: 0) end,
            max_concurrency: 9
          )
          |> Stream.run()
        end)

      # each record encodes to 37 bytes after the 61-byte batch header, so a
      # 172-byte batch is full with 3 records and none waits for linger_ms
      # (10 s)
      assert elapsed < 5_000_000
      assert length(FakeBroker.requests(broker, @produce)) == 3
    end

    test "linger_ms 0 sends a single record right away", %{servers: servers} do
      start(servers, linger_ms: 0)

      {elapsed, {:ok, %Grada.RecordMetadata{offset: 0}}} =
        :timer.tc(fn -> Client.send_sync("t", "now", partition: 0) end)

      assert elapsed < 1_000_000
    end

    test "send/3 returns before the ack; the record is sent after linger_ms",
         %{broker: broker, servers: servers} do
      start(servers, linger_ms: 50)
      assert :ok = Client.send("t", "later", partition: 0)
      wait(fn -> FakeBroker.log(broker, "t", 0) == [{0, nil, "later"}] end)
    end
  end

  describe "partitioning" do
    test "keys go to murmur2 partitions, as in the Java client", %{servers: servers} do
      start(servers, linger_ms: 0)

      for key <- ~w(a user-42 order-7 x) do
        {:ok, %Grada.RecordMetadata{partition: p}} = Client.send_sync("t8", "v", key: key)
        expected = rem(Bitwise.band(Grada.Producer.murmur2(key), 0x7FFFFFFF), 8)
        assert p == expected, key
      end
    end
  end

  describe "producer errors" do
    test "retries a not-leader error and stores the batch once", %{
      broker: broker,
      servers: servers
    } do
      start(servers, linger_ms: 0)
      FakeBroker.on(broker, @produce, fn vsn, _ -> {:reply, produce_error("t", 0, 6, vsn)} end)

      assert {:ok, %Grada.RecordMetadata{offset: 0}} = Client.send_sync("t", "v", partition: 0)
      assert length(FakeBroker.requests(broker, @produce)) == 2
      assert FakeBroker.log(broker, "t", 0) == [{0, nil, "v"}]
    end

    test "a partition without a leader yet keeps its records until one is elected",
         %{broker: broker, servers: servers} do
      # the first metadata responses have no leader for t:0, as for a new topic
      leaderless = leaderless_metadata(FakeBroker.port(broker), "t")
      FakeBroker.on(broker, @metadata, fn 0, _ -> {:reply, leaderless} end, 3)
      start(servers, linger_ms: 0)

      assert :ok = Client.send("t", "a", partition: 0)
      assert {:ok, %Grada.RecordMetadata{offset: 1}} = Client.send_sync("t", "b", partition: 0)
      assert values(broker) == ~w(a b)
    end

    test "a metadata response that leaves a known topic out does not drop it",
         %{broker: broker, servers: servers} do
      # a broker that has not caught up with a topic just created
      start(servers, linger_ms: 0)
      host = "127.0.0.1"
      port = FakeBroker.port(broker)
      empty = <<1::32, 1::32, byte_size(host)::16, host::binary, port::32, 0::32>>
      FakeBroker.on(broker, @metadata, fn 0, _ -> {:reply, empty} end, 10)
      assert {:ok, _, %{} = topics} = Client.update_metadata()
      assert {:ok, _, ^topics} = Client.update_metadata()
      assert topics == %{}

      assert {:ok, [0]} = Client.partitions_for("t")
      assert {:ok, %Grada.RecordMetadata{offset: 0}} = Client.send_sync("t", "a")
    end

    test "concurrent metadata refreshes share requests", %{broker: broker, servers: servers} do
      start(servers, linger_ms: 0)
      # the refresh Service makes right after it starts
      Process.sleep(100)
      before = length(FakeBroker.requests(broker, @metadata))
      # slow answers: every caller arrives while the first one is in flight
      FakeBroker.on(broker, @metadata, fn _, _ -> {:delay, 200} end, 2)

      results =
        1..100
        |> Task.async_stream(fn _ -> Client.update_metadata() end, max_concurrency: 100)
        |> Enum.map(fn {:ok, result} -> result end)

      assert Enum.all?(results, &match?({:ok, _, %{"t" => _}}, &1))
      # the one in flight, and one for the callers that came meanwhile
      assert length(FakeBroker.requests(broker, @metadata)) - before <= 2
    end

    test "metadata refreshes one after another start 100 ms apart, as Java",
         %{broker: broker, servers: servers} do
      start(servers, linger_ms: 0)
      Process.sleep(100)
      before = length(FakeBroker.requests(broker, @metadata))

      {us, _} =
        :timer.tc(fn ->
          for _ <- 1..5, do: {:ok, _, %{"t" => _}} = Client.update_metadata()
        end)

      assert length(FakeBroker.requests(broker, @metadata)) - before == 5
      # the first one at once, then one every 100 ms
      assert us >= 400_000
    end

    test "non-retriable errors reach the caller", %{broker: broker, servers: servers} do
      start(servers, linger_ms: 0)
      FakeBroker.on(broker, @produce, fn vsn, _ -> {:reply, produce_error("t", 0, 87, vsn)} end)

      assert {:error, _} = Client.send_sync("t", "v", partition: 0)
    end

    test "after a dropped batch the next one bumps the producer epoch",
         %{broker: broker, servers: servers} do
      start(servers, linger_ms: 0)
      FakeBroker.on(broker, @produce, fn vsn, _ -> {:reply, produce_error("t", 0, 87, vsn)} end)

      assert {:error, _} = Client.send_sync("t", "lost", partition: 0)
      assert {:ok, %Grada.RecordMetadata{offset: 0}} = Client.send_sync("t", "v", partition: 0)
      assert [{-1, -1}, {id, 0}] = init_requests(broker)
      assert [{^id, 0, _}, {^id, 1, 0}] = produce_epochs(broker)
    end
  end

  describe "pipelining and idempotence" do
    # one record per batch
    @opts [linger_ms: 0, batch_size: 1]

    test "up to max_in_flight_requests_per_connection batches are in flight",
         %{broker: broker, servers: servers} do
      start(servers, @opts)
      {:ok, _} = Client.send_sync("t", "first", partition: 0)
      FakeBroker.on(broker, @produce, fn _, _ -> {:delay, 500} end)

      for v <- ~w(a b c d e f g), do: :ok = Client.send("t", v, partition: 0)
      Process.sleep(200)
      # every batch is at the sender, 5 of them in flight
      assert {:ok, %{in_flight: 7, broker_id: broker_id}} =
               Grada.Producer.get_info(Client, "t", 0)

      {:ok, sender} = Grada.Sender.get(Client, broker_id, 0, -1)
      sender_state = :sys.get_state(sender)
      assert map_size(sender_state.in_flight) == 5
      assert :queue.len(sender_state.pending) == 2

      assert {:ok, _} = Client.send_sync("t", "last", partition: 0)
      assert values(broker) == ~w(first a b c d e f g last)
    end

    test "with idempotence at most 5 requests are in flight, as Kafka deduplicates",
         %{broker: broker, servers: servers} do
      start(servers, @opts ++ [max_in_flight_requests_per_connection: 10])
      {:ok, _} = Client.send_sync("t", "first", partition: 0)
      FakeBroker.on(broker, @produce, fn _, _ -> {:delay, 500} end)

      for v <- ~w(a b c d e f g), do: :ok = Client.send("t", v, partition: 0)
      Process.sleep(200)
      {:ok, %{broker_id: broker_id}} = Grada.Producer.get_info(Client, "t", 0)
      {:ok, sender} = Grada.Sender.get(Client, broker_id, 0, -1)
      assert map_size(:sys.get_state(sender).in_flight) == 5

      assert {:ok, _} = Client.send_sync("t", "last", partition: 0)
      assert values(broker) == ~w(first a b c d e f g last)
    end

    test "a batch whose response was lost is retried and stored once",
         %{broker: broker, servers: servers} do
      start(servers, [request_timeout_ms: 300] ++ @opts)
      FakeBroker.on(broker, @produce, fn _, _ -> :store_noreply end)

      assert {:ok, %Grada.RecordMetadata{offset: 0}} = Client.send_sync("t", "v", partition: 0)
      assert length(FakeBroker.requests(broker, @produce)) == 2
      assert values(broker) == ["v"]
    end

    test "a failed batch is retried before the ones sent after it",
         %{broker: broker, servers: servers} do
      start(servers, @opts)
      {:ok, _} = Client.send_sync("t", "first", partition: 0)

      # a fails; b and c are then out of sequence for the broker
      FakeBroker.on(broker, @produce, fn vsn, _ ->
        Process.sleep(100)
        {:reply, produce_error("t", 0, 6, vsn)}
      end)

      for v <- ~w(a b c), do: :ok = Client.send("t", v, partition: 0)
      assert {:ok, _} = Client.send_sync("t", "d", partition: 0)
      assert values(broker) == ~w(first a b c d)
      # first, then a b c (and d if already in flight) failed, then sent again
      assert length(FakeBroker.requests(broker, @produce)) >= 8
    end

    test "send/4 callbacks report each record's metadata or error",
         %{broker: broker, servers: servers} do
      start(servers, @opts)

      :ok = Client.send("t", "a", partition: 0, callback: {self(), :a}, timestamp: 7)
      assert_receive {:a, {:ok, %Grada.RecordMetadata{partition: 0, offset: 0, timestamp: 7}}}

      FakeBroker.on(broker, @produce, fn vsn, _ -> {:reply, produce_error("t", 0, 87, vsn)} end)
      :ok = Client.send("t", "b", partition: 0, callback: {self(), :b})
      assert_receive {:b, {:error, _}}, 5_000
    end

    test "without idempotence (acks 1) no producer id is requested",
         %{broker: broker, servers: servers} do
      start(servers, [acks: 1] ++ @opts)
      assert {:ok, _} = Client.send_sync("t", "v", partition: 0)
      assert FakeBroker.requests(broker, @init_producer_id) == []
    end

    test "send/4 waits for room when the partition buffer is full",
         %{broker: broker, servers: servers} do
      start(servers, [buffer_memory: 150] ++ @opts)
      {:ok, _} = Client.send_sync("t", "first", partition: 0)
      FakeBroker.on(broker, @produce, fn _, _ -> {:delay, 400} end, 2)
      value = String.duplicate("x", 100)

      {queued, :ok} = :timer.tc(fn -> Client.send("t", value, partition: 0) end)
      {waited, :ok} = :timer.tc(fn -> Client.send("t", value, partition: 0) end)

      assert queued < 100_000
      assert waited > 300_000
    end

    test "the buffer is shared by every partition, as Java",
         %{broker: broker, servers: servers} do
      start(servers, [buffer_memory: 150] ++ @opts)
      {:ok, _} = Client.send_sync("t8", "first", partition: 0)
      {:ok, _} = Client.send_sync("t8", "first", partition: 1)
      FakeBroker.on(broker, @produce, fn _, _ -> {:delay, 400} end, 2)
      value = String.duplicate("x", 100)

      {queued, :ok} = :timer.tc(fn -> Client.send("t8", value, partition: 0) end)
      # until partition 0 closes its batch, only its own callers count it
      Process.sleep(50)
      {waited, :ok} = :timer.tc(fn -> Client.send("t8", value, partition: 1) end)

      assert queued < 100_000
      assert waited > 300_000
      assert {:ok, _} = Client.send_sync("t8", "last", partition: 1)
      assert :atomics.get(Grada.Config.producers(Client), 2) == 0
    end

    # the oldest pending batch: the broker has a gap, as Java
    test "an out-of-order oldest batch bumps the epoch and is resent from sequence 0",
         %{broker: broker, servers: servers} do
      start(servers, @opts)
      assert {:ok, _} = Client.send_sync("t", "a", partition: 0)
      FakeBroker.on(broker, @produce, fn vsn, _ -> {:reply, produce_error("t", 0, 45, vsn)} end)

      assert {:ok, %Grada.RecordMetadata{offset: 1}} = Client.send_sync("t", "b", partition: 0)
      assert values(broker) == ["a", "b"]
      assert [{-1, -1}, {id, 0}] = init_requests(broker)
      assert [{^id, 0, 0}, {^id, 0, 1}, {^id, 1, 0}] = produce_epochs(broker)
    end

    test "unknown_producer_id bumps the epoch and resends",
         %{broker: broker, servers: servers} do
      start(servers, @opts)
      assert {:ok, _} = Client.send_sync("t", "a", partition: 0)

      FakeBroker.on(broker, @produce, fn vsn, _ -> {:reply, produce_error("t", 0, 59, vsn)} end)

      assert {:ok, %Grada.RecordMetadata{offset: 1}} = Client.send_sync("t", "b", partition: 0)
      assert values(broker) == ["a", "b"]
      assert [{-1, -1}, {id, 0}] = init_requests(broker)
      assert [{^id, 0, 0}, {^id, 0, 1}, {^id, 1, 0}] = produce_epochs(broker)
    end

    test "an out-of-order batch past delivery timeout is not resent",
         %{broker: broker, servers: servers} do
      start(servers, [delivery_timeout_ms: 200] ++ @opts)
      assert {:ok, _} = Client.send_sync("t", "a", partition: 0)

      FakeBroker.on(broker, @produce, fn vsn, _ ->
        Process.sleep(400)
        {:reply, produce_error("t", 0, 45, vsn)}
      end)

      assert {:error, :out_of_order_sequence_number} =
               Client.send_sync("t", "lost", partition: 0)

      assert {:ok, _} = Client.send_sync("t", "b", partition: 0)
      assert values(broker) == ["a", "b"]
      assert [{-1, -1}, {id, 0}] = init_requests(broker)
      assert [{^id, 0, 0}, {^id, 0, 1}, {^id, 1, 0}] = produce_epochs(broker)
    end

    test "send_sync drops a record still in the open batch when it times out",
         %{broker: broker, servers: servers} do
      start(servers, linger_ms: 60_000, batch_size: 1_000_000, delivery_timeout_ms: 1)

      assert {:error, :timeout} = Client.send_sync("t", "v", partition: 0)
      assert FakeBroker.requests(broker, @produce) == []
      assert values(broker) == []
    end

    test "send_sync returns the ack when the batch is already in flight at the timeout",
         %{broker: broker, servers: servers} do
      start(servers, [delivery_timeout_ms: 1] ++ @opts)
      FakeBroker.on(broker, @produce, fn _, _ -> {:delay, 7_000} end)

      assert {:ok, %Grada.RecordMetadata{offset: 0}} = Client.send_sync("t", "v", partition: 0)
      assert values(broker) == ["v"]
      assert length(FakeBroker.requests(broker, @produce)) == 1
    end

    test "send/4 drops a record still open when the buffer wait times out", %{servers: servers} do
      start(servers,
        linger_ms: 60_000,
        batch_size: 1_000_000,
        buffer_memory: 150,
        delivery_timeout_ms: 1
      )

      value = String.duplicate("x", 100)
      assert :ok = Client.send("t", value, partition: 0)
      assert {:error, :timeout} = Client.send("t", value, partition: 0)

      [{_, _, pid}] = Grada.Producer.get_all(Client)
      assert :atomics.get(:sys.get_state(pid).buffer, 1) == 100
    end

    # As a send_sync/4 caller whose call times out: the record call, then a
    # cancel (without waiting delivery_timeout_ms + 5 s). The later records
    # are encoded again from their bytes: one offset down, and timestamps
    # from the new first record when the first one goes.
    for {name, dropped, values} <- [
          {"a middle record", 1, ["a", "c"]},
          {"the first record", 0, ["b", "c"]}
        ] do
      test "a cancelled send_sync takes #{name} out of the open batch",
           %{broker: broker, servers: servers} do
        start(servers, linger_ms: 300, batch_size: 1_000_000)
        :ok = Client.send("t", "warm-up", partition: 0)
        wait(fn -> length(FakeBroker.log(broker, "t", 0)) == 1 end)
        [{_, _, pid}] = Grada.Producer.get_all(Client)
        buffer = :sys.get_state(pid).buffer
        ts = System.os_time(:millisecond)

        # every record is in the open batch before the cancel arrives
        refs =
          for {v, i} <- Enum.with_index(["a", "b", "c"]) do
            # in the batch before the next one (the producer drains records
            # and cancels from its mailbox ahead of a call)
            ref =
              if i == unquote(dropped) do
                ref = Process.monitor(pid)
                :atomics.add(buffer, 1, 10)
                send(pid, {:"$gen_call", {self(), ref}, {:record, nil, v, ts + i, [], 10}})
                ref
              else
                :ok = Client.send("t", v, partition: 0, timestamp: ts + i)
                nil
              end

            assert :sys.get_state(pid).batch.count == i + 1
            ref
          end

        ref = Enum.find(refs, & &1)
        send(pid, {:cancel, ref})
        assert_receive {^ref, :cancelled}, 1_000

        wait(fn -> length(FakeBroker.log(broker, "t", 0)) == 3 end)
        assert [{0, _, "warm-up"}, {1, nil, v1}, {2, nil, v2}] = FakeBroker.log(broker, "t", 0)
        assert [v1, v2] == unquote(values)

        kept = for i <- 0..2, i != unquote(dropped), do: ts + i
        assert timestamps(broker, "t", 0) |> Enum.drop(1) == kept
        assert :atomics.get(buffer, 1) == 0
      end
    end

    test "a killed producer is replaced and its closed bytes leave the buffer",
         %{broker: broker, servers: servers} do
      start(servers, [buffer_memory: 150, delivery_timeout_ms: 5_000] ++ @opts)
      {:ok, _} = Client.send_sync("t", "a", partition: 0)
      before = length(FakeBroker.requests(broker, @produce))
      # The delay blocks this broker connection. Kill while the bytes are
      # charged; the watcher must release them before the response arrives.
      FakeBroker.on(broker, @produce, fn _, _ -> {:delay, 1_500} end)
      value = String.duplicate("x", 100)
      assert :ok = Client.send("t", value, partition: 0)

      wait(fn ->
        length(FakeBroker.requests(broker, @produce)) > before and
          :atomics.get(Grada.Config.producers(Client), 2) >= 100
      end)

      [{_, _, pid}] = Grada.Producer.get_all(Client)
      Process.exit(pid, :kill)
      wait(fn -> :atomics.get(Grada.Config.producers(Client), 2) == 0 end)
      Process.sleep(1_600)

      assert :ok = Client.send("t", "b", partition: 0)
      assert {:ok, _} = Client.send_sync("t", "c", partition: 0)
      stored = values(broker)
      assert "a" in stored
      assert "b" in stored
      assert "c" in stored

      [{_, _, pid2}] = Grada.Producer.get_all(Client)
      assert pid2 != pid
      assert Process.alive?(pid2)
    end
  end

  defp values(broker), do: for({_offset, _key, v} <- FakeBroker.log(broker, "t", 0), do: v)

  # Record timestamps of the batches the broker stored, decoded by Grada
  defp timestamps(broker, topic, partition) do
    batches = Enum.reverse(Map.get(:sys.get_state(broker).log, {topic, partition}, []))

    Enum.flat_map(batches, fn {_base, _last, batch} ->
      resp =
        <<0::32, 0::16, 0::32, 1::32, 1::16, "x", 1::32, 0::32, 0::16, 0::64, 0::64, 0::64,
          -1::signed-32, byte_size(batch)::32, batch::binary>>

      %{"x" => %{0 => %{messages: msgs}}} = Grada.Decode.response(1, 7, resp)
      for {:req_message, _attrs, _key, _value, _offset, ts, _h} <- msgs, do: ts
    end)
  end

  describe "telemetry" do
    test "producer batches and requests, consumer fetches, throttling", %{
      broker: broker,
      servers: servers
    } do
      test = self()

      events = [
        [:grada, :producer, :batch],
        [:grada, :producer, :request],
        [:grada, :consumer, :fetch],
        [:grada, :throttle]
      ]

      handler = fn event, measurements, metadata, _ ->
        send(test, {:event, event, measurements, metadata})
      end

      :telemetry.attach_many("grada-test", events, handler, nil)
      on_exit(fn -> :telemetry.detach("grada-test") end)

      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      :ok = FakeBroker.throttle(broker, 10)
      {:ok, _} = Client.send_sync("t", "v", partition: 0)

      assert_receive {:event, [:grada, :producer, :batch], %{records: 1, bytes: b, latency_ms: l},
                      %{topic: "t", partition: 0, result: :ok}}

      assert b > 0 and l >= 0

      assert_receive {:event, [:grada, :producer, :request], %{batches: 1, duration: _},
                      %{broker_id: 1, result: :ok}}

      assert_receive {:event, [:grada, :throttle], %{throttle_ms: 10}, %{api: :produce}}
      :ok = FakeBroker.throttle(broker, 0)

      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)

      assert_receive {:event, [:grada, :consumer, :fetch], %{records: 1, bytes: _},
                      %{topic: "t", partition: 0, result: :ok}},
                     5_000
    end

    test "connections, every request by API, metadata refreshes and consumer lag",
         %{broker: broker, servers: servers} do
      test = self()

      events = [
        [:grada, :connection, :connect],
        [:grada, :connection, :request],
        [:grada, :metadata],
        [:grada, :consumer, :fetch]
      ]

      handler = fn event, measurements, metadata, _ ->
        send(test, {:event, event, measurements, metadata})
      end

      :telemetry.attach_many("grada-test", events, handler, nil)
      on_exit(fn -> :telemetry.detach("grada-test") end)

      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      address = {"127.0.0.1", FakeBroker.port(broker)}

      assert_receive {:event, [:grada, :connection, :connect], %{duration: d},
                      %{broker: ^address, group: :shared, result: :ok}}

      assert d > 0

      assert_receive {:event, [:grada, :metadata], %{brokers: 1, topics: 2}, %{result: :ok}}

      assert_receive {:event, [:grada, :connection, :request], %{duration: _, response_bytes: b},
                      %{api: :METADATA, broker: ^address, result: :ok}}

      assert b > 0

      for i <- 0..2, do: {:ok, _} = Client.send_sync("t", "v#{i}", partition: 0)

      assert_receive {:event, [:grada, :connection, :request], _,
                      %{api: :PRODUCE, group: {:sender, _}}}

      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)

      assert_receive {:event, [:grada, :connection, :request], _,
                      %{api: :FETCH, group: :fetcher}},
                     5_000

      assert_receive {:event, [:grada, :consumer, :fetch], %{records: 3, lag: 0},
                      %{partition: 0}},
                     5_000
    end

    test "a connection closed when idle", %{broker: broker, servers: servers} do
      test = self()

      handler = fn _, measurements, metadata, _ ->
        send(test, {:closed, measurements, metadata})
      end

      :telemetry.attach("grada-test", [:grada, :connection, :close], handler, nil)
      on_exit(fn -> :telemetry.detach("grada-test") end)

      start(servers, connections_max_idle_ms: 200)
      address = {"127.0.0.1", FakeBroker.port(broker)}

      assert_receive {:closed, %{in_flight: 0}, %{broker: ^address, reason: {:shutdown, :idle}}},
                     5_000
    end

    test "measure/1 gauges and metrics/0 through a Prometheus reporter", %{servers: servers} do
      reporter = :"grada_prometheus_#{System.unique_integer([:positive])}"

      start_supervised!(
        {TelemetryMetricsPrometheus.Core,
         metrics: Grada.Telemetry.metrics(), name: reporter, start_async: false}
      )

      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      for i <- 0..2, do: {:ok, _} = Client.send_sync("t", "v#{i}", partition: 0)
      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)
      for _ <- 0..2, do: assert_receive({:record, _}, 5_000)
      wait(fn -> Client.status().consumers.partitions |> hd() |> Map.get(:position) == 3 end)

      test = self()

      handler = fn _, measurements, metadata, _ ->
        send(test, {:client, measurements, metadata})
      end

      :telemetry.attach("grada-test", [:grada, :client], handler, nil)
      on_exit(fn -> :telemetry.detach("grada-test") end)
      :ok = Grada.Telemetry.measure(Client)

      assert_receive {:client,
                      %{producers: 1, consumers: 1, connections: c, consumer_buffered_bytes: 0},
                      %{service: Client}}

      assert c >= 3

      scrape = TelemetryMetricsPrometheus.Core.scrape(reporter)
      service = ~s(service="Grada.FakeBrokerClient")
      assert scrape =~ ~s(grada_producer_batch_count{result="ok",#{service},topic="t"} 3)
      assert scrape =~ ~s(grada_producer_batch_records{result="ok",#{service},topic="t"} 3)
      assert scrape =~ ~s(grada_consumer_fetch_lag{partition="0",#{service},topic="t"} 0)
      assert scrape =~ ~s(grada_consumer_fetch_records{#{service},topic="t"} 3)
      assert scrape =~ ~s(grada_connection_request_response_bytes{api="produce",#{service}})

      assert scrape =~
               ~r/grada_connection_request_duration_bucket\{api="produce",result="ok",#{service},le="[0-9.]+"\}/

      assert scrape =~ ~s(grada_connection_connect_count{broker="127.0.0.1:)
      assert scrape =~ ~s(grada_client_producers{#{service}} 1)
      assert scrape =~ ~s(grada_metadata_duration_count{result="ok",#{service}})
    end
  end

  describe "status" do
    test "brokers, producers, consumers and buffers, without asking the broker",
         %{broker: broker, servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      for i <- 0..2, do: {:ok, _} = Client.send_sync("t", "v#{i}", partition: 0)
      {:ok, _} = Client.send_sync("t8", "v", partition: 5)
      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)
      for _ <- 0..2, do: assert_receive({:record, _}, 5_000)
      wait(fn -> Client.status().consumers.partitions |> hd() |> Map.get(:position) == 3 end)

      requests = length(FakeBroker.requests(broker))
      status = Client.status()
      assert length(FakeBroker.requests(broker)) <= requests + 1

      port = FakeBroker.port(broker)
      assert %{1 => %{host: "127.0.0.1", port: ^port, connections: connections}} = status.brokers
      assert :shared in connections and :fetcher in connections

      assert status.paused == %{producers: false, consumers: false}

      assert %{buffer_memory: 33_554_432, buffered_bytes: 0, partitions: producers} =
               status.producers

      assert [
               %{topic: "t", partition: 0, broker_id: 1, in_flight: 0, ready: 0, waiting: 0},
               %{topic: "t8", partition: 5, open_bytes: 0}
             ] = Enum.sort_by(producers, &{&1.topic, &1.partition})

      assert %{fetch_max_bytes: 52_428_800, partitions: [consumer]} = status.consumers

      assert %{
               topic: "t",
               partition: 0,
               broker_id: 1,
               position: 3,
               high_watermark: 3,
               lag: 0,
               paused: false
             } = consumer

      assert status.groups == []
    end
  end

  describe "broker quotas" do
    test "a throttled producer waits before its next request", %{broker: broker, servers: servers} do
      start(servers, linger_ms: 0)
      {:ok, _} = Client.send_sync("t", "a", partition: 0)
      :ok = FakeBroker.throttle(broker, 400)
      {:ok, _} = Client.send_sync("t", "b", partition: 0)
      :ok = FakeBroker.throttle(broker, 0)
      {us, {:ok, _}} = :timer.tc(fn -> Client.send_sync("t", "c", partition: 0) end)
      assert us >= 300_000
    end

    test "a throttled consumer waits before its next fetch", %{broker: broker, servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      {:ok, _} = Client.send_sync("t", "a", partition: 0)
      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 0}}, 5_000

      :ok = FakeBroker.throttle(broker, 600)
      # the fetch in flight returns throttled; the next one waits
      Process.sleep(200)
      {:ok, _} = Client.send_sync("t", "b", partition: 0)
      :ok = FakeBroker.throttle(broker, 0)
      refute_receive {:record, %Grada.ConsumerRecord{offset: 1}}, 250
      assert_receive {:record, %Grada.ConsumerRecord{offset: 1}}, 2_000
    end
  end

  describe "sender" do
    test "batches of a broker's partitions waiting together share one Produce request",
         %{broker: broker, servers: servers} do
      start(servers, linger_ms: 0, max_in_flight_requests_per_connection: 1)
      FakeBroker.on(broker, @produce, fn _, _ -> {:delay, 300} end)
      first = Task.async(fn -> Client.send_sync("t8", "p0", partition: 0) end)
      Process.sleep(100)

      # while the first request is held, the other partitions' batches wait
      results =
        1..7
        |> Task.async_stream(&Client.send_sync("t8", "p#{&1}", partition: &1), max_concurrency: 7)
        |> Enum.map(fn {:ok, {:ok, %Grada.RecordMetadata{offset: 0}}} -> :ok end)

      assert {:ok, _} = Task.await(first)
      assert length(results) == 7
      assert length(FakeBroker.requests(broker, @produce)) == 2
      for p <- 0..7, do: assert([{0, nil, "p#{p}"}] == FakeBroker.log(broker, "t8", p))
    end

    test "a lost connection retries every batch of every partition, in order",
         %{broker: broker, servers: servers} do
      start(servers, linger_ms: 0, batch_size: 1)
      {:ok, _} = Client.send_sync("t8", "first", partition: 0)
      FakeBroker.on(broker, @produce, fn _, _ -> :close end)

      for v <- ~w(a b c), p <- [0, 1], do: :ok = Client.send("t8", "#{v}#{p}", partition: p)
      assert {:ok, _} = Client.send_sync("t8", "d0", partition: 0)
      assert {:ok, _} = Client.send_sync("t8", "d1", partition: 1)

      values = fn p -> for {_, _, v} <- FakeBroker.log(broker, "t8", p), do: v end
      assert values.(0) == ~w(first a0 b0 c0 d0)
      assert values.(1) == ~w(a1 b1 c1 d1)
    end
  end

  describe "connection" do
    test "after a failed connect, new connections to that broker back off, as Java",
         %{servers: servers} do
      start(servers, reconnect_backoff_ms: 100, reconnect_backoff_max_ms: 1_000)
      {:ok, listen} = :gen_tcp.listen(0, [])
      {:ok, port} = :inet.port(listen)
      :gen_tcp.close(listen)
      conn = %{service_id: Client, host: "127.0.0.1", port: port}
      failures = fn -> :ets.lookup_element(Grada.Connection, {Client, "127.0.0.1", port}, 2) end

      assert {:error, :econnrefused} = Grada.Connection.start_connection(conn)
      # backing off: the same error, without trying
      assert {:error, :econnrefused} = Grada.Connection.start_connection(conn)
      assert failures.() == 1

      Process.sleep(150)
      assert {:error, :econnrefused} = Grada.Connection.start_connection(conn)
      assert failures.() == 2

      # 200 ms ±20 % now; a connect that works forgets the failures
      {:ok, listen} = :gen_tcp.listen(port, reuseaddr: true)
      assert {:error, :econnrefused} = Grada.Connection.start_connection(conn)
      Process.sleep(300)
      assert {:ok, _pid} = Grada.Connection.start_connection(conn)
      assert :ets.lookup(Grada.Connection, {Client, "127.0.0.1", port}) == []
      :gen_tcp.close(listen)
    end

    test "a request without answer times out and the next one works",
         %{broker: broker, servers: servers} do
      start(servers, request_timeout_ms: 300)
      FakeBroker.on(broker, @list_offsets, fn _, _ -> :noreply end)

      assert {:error, _} = Client.end_offsets("t")
      assert {:ok, %{0 => 0}} = Client.end_offsets("t")
    end

    test "a broker closing the socket: the request is retried on a new connection",
         %{broker: broker, servers: servers} do
      start(servers)
      FakeBroker.on(broker, @list_offsets, fn _, _ -> :close end)

      # the request is retried on a new connection (more than once if the
      # retry still finds the closing one)
      assert {:ok, %{0 => 0}} = Client.end_offsets("t")
      assert length(FakeBroker.requests(broker, @list_offsets)) >= 2
      assert {:ok, %{0 => 0}} = Client.end_offsets("t")
    end

    test "requests on one connection are pipelined", %{broker: broker, servers: servers} do
      start(servers)
      FakeBroker.on(broker, @list_offsets, fn _, _ -> {:delay, 300} end)

      {elapsed, results} =
        :timer.tc(fn ->
          1..5 |> Task.async_stream(fn _ -> Client.end_offsets("t") end) |> Enum.to_list()
        end)

      assert Enum.all?(results, &match?({:ok, {:ok, %{0 => 0}}}, &1))
      assert elapsed < 3_000_000
    end
  end

  describe "fetcher" do
    @fetch 1

    test "the partitions of a broker share one connection and one fetch session",
         %{broker: broker, servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      for p <- 0..7, do: {:ok, _} = Client.send_sync("t8", "v#{p}", partition: p)
      for p <- 0..7, do: {:ok, _} = Grada.Consumer.start(Client, "t8", p, start_at: :earliest)

      for p <- 0..7 do
        value = "v#{p}"
        assert_receive {:record, %Grada.ConsumerRecord{partition: ^p, value: ^value}}, 5_000
      end

      groups = for {Client, _, group, _} <- Grada.Connection.get_all(), do: group
      assert Enum.count(groups, &(&1 == :fetcher)) == 1
      refute Enum.any?(groups, &match?({:consumer, _, _}, &1))

      # one session: the first request opens it, the later ones list only the
      # partitions whose position changed
      fetches = fn ->
        for {_, vsn, body} <- FakeBroker.requests(broker, @fetch),
            do: FakeBroker.parse_fetch(vsn, body)
      end

      wait(fn -> Enum.any?(fetches.(), &(&1.topics == [] and &1.session_epoch > 0)) end)
      [first | later] = fetches.()
      assert %{session_id: 0, session_epoch: 0} = first
      assert Enum.all?(later, &(&1.session_id == 1 and &1.session_epoch > 0))

      {:ok, _} = Client.send_sync("t8", "again", partition: 3)

      assert_receive {:record, %Grada.ConsumerRecord{partition: 3, offset: 1, value: "again"}},
                     5_000
    end

    test "a session the broker lost: the next request opens a new one",
         %{broker: broker, servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)
      {:ok, _} = Client.send_sync("t", "a", partition: 0)
      assert_receive {:record, %Grada.ConsumerRecord{value: "a"}}, 5_000

      # counted first: the failed request and the new session's can both
      # arrive right after the reply is set
      n = length(FakeBroker.requests(broker, @fetch))
      # FETCH_SESSION_ID_NOT_FOUND
      FakeBroker.on(broker, @fetch, fn _, _ -> {:reply, <<0::32, 70::16, 0::32, 0::32>>} end)
      {:ok, _} = Client.send_sync("t", "b", partition: 0)
      assert_receive {:record, %Grada.ConsumerRecord{value: "b"}}, 5_000

      epochs =
        for {_, vsn, body} <- Enum.drop(FakeBroker.requests(broker, @fetch), n),
            do: FakeBroker.parse_fetch(vsn, body).session_epoch

      assert 0 in epochs
    end

    test "long-polls only after an empty response", %{broker: broker, servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 200)
      {:ok, _} = Client.send_sync("t", "a", partition: 0)
      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)
      assert_receive {:record, %Grada.ConsumerRecord{value: "a"}}, 5_000

      # a partition subscribed while a long-poll waits would wait for it: the
      # first request and the one after records ask with no wait
      fetches = fn ->
        for {_, vsn, body} <- FakeBroker.requests(broker, @fetch),
            do: FakeBroker.parse_fetch(vsn, body)
      end

      wait(fn -> Enum.any?(fetches.(), &(&1.max_wait == 200)) end)
      assert [%{max_wait: 0}, %{max_wait: 0}, %{max_wait: 200} | _] = fetches.()
    end

    test "a partition out of credit leaves the session and nothing long-polls meanwhile",
         %{broker: broker, servers: servers} do
      :persistent_term.put({Client, :record_sleep}, 300)
      on_exit(fn -> :persistent_term.erase({Client, :record_sleep}) end)
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      {:ok, _} = Client.send_sync("t8", "a", partition: 0)
      {:ok, _} = Grada.Consumer.start(Client, "t8", 0, start_at: :earliest)
      {:ok, _} = Grada.Consumer.start(Client, "t8", 1, start_at: :earliest)
      assert_receive {:record, %Grada.ConsumerRecord{value: "a"}}, 5_000

      # partition 0 is busy with "a": "b" and "c" fill its credit
      {:ok, _} = Client.send_sync("t8", "b", partition: 0)
      Process.sleep(50)
      {:ok, _} = Client.send_sync("t8", "c", partition: 0)

      for v <- ~w(b c), do: assert_receive({:record, %Grada.ConsumerRecord{value: ^v}}, 5_000)

      requests =
        for {_, vsn, body} <- FakeBroker.requests(broker, @fetch),
            do: FakeBroker.parse_fetch(vsn, body)

      assert Enum.any?(requests, &({"t8", 0} in &1.forgotten and &1.max_wait == 0))
      # after an empty answer the fetcher waits for credit instead of asking again
      assert length(requests) < 40
    end

    test "fetch_max_bytes bounds the deliveries not processed yet",
         %{broker: broker, servers: servers} do
      # "a" is processed until the test lets it go: no sleep that a busy
      # machine could outlast
      test = self()

      :persistent_term.put({Client, :record_fun}, fn
        %Grada.ConsumerRecord{value: "a"} ->
          send(test, {:holding, self()})
          receive do: (:go -> :ok)

        _ ->
          :ok
      end)

      on_exit(fn -> :persistent_term.erase({Client, :record_fun}) end)
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50, fetch_max_bytes: 10)
      {:ok, _} = Client.send_sync("t8", "a", partition: 0)
      {:ok, consumer} = Grada.Consumer.start(Client, "t8", 0, start_at: :earliest)
      {:ok, _} = Grada.Consumer.start(Client, "t8", 1, start_at: :earliest)
      assert_receive {:record, %Grada.ConsumerRecord{value: "a"}}, 5_000
      assert_receive {:holding, holder}, 5_000

      # "a" is being processed and fills the client's 10 bytes: no request
      # until it is
      fetches = fn ->
        for {_, vsn, body} <- FakeBroker.requests(broker, @fetch),
            do: FakeBroker.parse_fetch(vsn, body)
      end

      held = :atomics.get(Grada.Config.consumers(Client), 1)
      assert held > 0
      n = length(fetches.())
      Process.sleep(200)
      assert length(fetches.()) == n
      assert hd(fetches.()).max_bytes == 10

      # processed: the room is back, and the next request asks for it all
      send(holder, :go)
      wait(fn -> length(fetches.()) > n end)
      wait(fn -> :atomics.get(Grada.Config.consumers(Client), 1) == 0 end)
      {:ok, _} = Client.send_sync("t8", "b", partition: 0)
      assert_receive {:record, %Grada.ConsumerRecord{value: "b"}}, 5_000
      assert Enum.any?(Enum.drop(fetches.(), n), &(&1.max_bytes == 10))

      # a stopped consumer gives back what it held
      :ok = GenServer.stop(consumer)
      wait(fn -> :atomics.get(Grada.Config.consumers(Client), 1) == 0 end)
    end
  end

  describe "consumer" do
    test "assigned partition delivers records and after_poll next offsets",
         %{servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      for i <- 0..4, do: {:ok, _} = Client.send_sync("t", "v#{i}", partition: 0, key: "k#{i}")

      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)

      for i <- 0..4 do
        assert_receive {:record, %Grada.ConsumerRecord{offset: ^i, key: key, value: value}}, 5_000
        assert {key, value} == {"k#{i}", "v#{i}"}
      end

      assert_receive {:after_poll, "t", 0, 5}, 5_000
    end

    test "an idle consumer hibernates and drops its garbage", %{servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      {:ok, _} = Client.send_sync("t", "a", partition: 0)
      {:ok, pid} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)
      assert_receive {:record, %Grada.ConsumerRecord{value: "a"}}, 5_000
      # erlang:hibernate/3 until OTP 28, gen_server:loop_hibernate/4 since
      hibernated = [{:erlang, :hibernate, 3}, {:gen_server, :loop_hibernate, 4}]
      wait(fn -> elem(Process.info(pid, :current_function), 1) in hibernated end)

      # it wakes for the next delivery
      {:ok, _} = Client.send_sync("t", "b", partition: 0)
      assert_receive {:record, %Grada.ConsumerRecord{value: "b"}}, 5_000
    end

    test "handle_records/3 gets the records of each batch in one call", %{servers: servers} do
      start(servers, linger_ms: 200, fetch_max_wait_ms: 50)
      for i <- 0..3, do: :ok = Client.send("t", "v#{i}", partition: 0)
      {:ok, %Grada.RecordMetadata{offset: 4}} = Client.send_sync("t", "v4", partition: 0)

      batch = Grada.FakeBrokerBatchClient
      start_supervised!({batch, [bootstrap_servers: servers, fetch_max_wait_ms: 50]}, id: batch)
      wait(fn -> match?({:ok, %{"t" => _}}, batch.list_topics()) end)
      {:ok, _} = Grada.Consumer.start(batch, "t", 0, start_at: 2)

      assert_receive {:records, "t", 0, [2, 3, 4]}, 5_000
      refute_received {:record, _}
    end

    test "seek/4 and pause/4 from outside the callbacks", %{servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      for i <- 0..2, do: {:ok, _} = Client.send_sync("t", "v#{i}", partition: 0)
      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)
      for i <- 0..2, do: assert_receive({:record, %Grada.ConsumerRecord{offset: ^i}}, 5_000)

      :ok = Client.pause("t", 0, true)
      {:ok, _} = Client.send_sync("t", "v3", partition: 0)
      refute_receive {:record, _}, 500

      :ok = Client.pause("t", 0, false)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 3}}, 5_000

      # back to the start
      :ok = Client.seek("t", 0, 1)
      for i <- 1..3, do: assert_receive({:record, %Grada.ConsumerRecord{offset: ^i}}, 5_000)
    end

    test "seek/4 and pause/4 do not wait for a busy consumer, and work from its callbacks",
         %{servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      assert {:error, :consumer_not_found} = Client.seek("t", 0, 0)
      assert {:error, :consumer_not_found} = Client.pause("t", 0, true)

      on_exit(fn ->
        :persistent_term.erase({Client, :record_sleep})
        :persistent_term.erase({Client, :record_fun})
      end)

      :persistent_term.put({Client, :record_sleep}, 1_000)
      for i <- 0..1, do: {:ok, _} = Client.send_sync("t", "v#{i}", partition: 0)
      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 0}}, 5_000

      # the callback sleeps: neither waits for it; they apply once the
      # delivery (offsets 0 and 1) is done
      {time, :ok} = :timer.tc(fn -> Client.pause("t", 0, true) end)
      assert time < 100_000
      {time, :ok} = :timer.tc(fn -> Client.seek("t", 0, 0) end)
      assert time < 100_000
      assert_receive {:record, %Grada.ConsumerRecord{offset: 1}}, 5_000
      :persistent_term.put({Client, :record_sleep}, 0)
      assert_receive {:after_poll, "t", 0, 2}, 5_000

      # from the partition's own callback: after offset 1, back to 0 once
      test = self()

      :persistent_term.put({Client, :record_fun}, fn
        %Grada.ConsumerRecord{offset: 1} ->
          :persistent_term.erase({Client, :record_fun})
          send(test, {:seek, Client.seek("t", 0, 0)})

        _ ->
          :ok
      end)

      :ok = Client.pause("t", 0, false)

      for i <- [0, 1], do: assert_receive({:record, %Grada.ConsumerRecord{offset: ^i}}, 5_000)
      assert_receive {:seek, :ok}, 5_000
      for i <- [0, 1], do: assert_receive({:record, %Grada.ConsumerRecord{offset: ^i}}, 5_000)
      refute_receive {:record, _}, 300
    end

    test "pausing the consumers stops those already fetching", %{servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      {:ok, _} = Client.send_sync("t", "v0", partition: 0)
      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 0}}, 5_000

      on_exit(fn -> Grada.Config.set_paused(Client, :consumers, false) end)
      :ok = Client.pause(:consumers)
      {:ok, _} = Client.send_sync("t", "v1", partition: 0)
      refute_receive {:record, _}, 500

      :ok = Client.pause(:consumers, false)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 1}}, 5_000
    end

    test "auto-commit: the position after the interval and when the worker stops",
         %{servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      test = self()
      id = "auto-commit-#{inspect(test)}"

      :telemetry.attach(
        id,
        [:grada, :consumer, :commit],
        fn _, %{offset: offset}, %{topic: "t", partition: 0}, _ ->
          send(test, {:commit, offset})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(id) end)
      for i <- 0..2, do: {:ok, _} = Client.send_sync("t", "v#{i}", partition: 0)

      {:ok, pid} =
        Grada.Consumer.start(Client, "t", 0, start_at: :earliest, auto_commit_interval_ms: 300)

      for i <- 0..2, do: assert_receive({:record, %Grada.ConsumerRecord{offset: ^i}}, 5_000)
      refute_received {:commit, _}
      # the broker has no group coordinator: the attempt is enough here
      assert_receive {:commit, 3}, 10_000

      {:ok, _} = Client.send_sync("t", "v3", partition: 0)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 3}}, 5_000
      ref = Process.monitor(pid)
      GenServer.cast(pid, :do_stop)
      assert_receive {:commit, 4}, 10_000
      assert_receive {:DOWN, ^ref, :process, ^pid, _}, 10_000

      # the client stopping commits the position too
      {:ok, pid} =
        Grada.Consumer.start(Client, "t", 0, start_at: :earliest, auto_commit_interval_ms: 60_000)

      for i <- 0..3, do: assert_receive({:record, %Grada.ConsumerRecord{offset: ^i}}, 5_000)
      ref = Process.monitor(pid)
      stop_supervised!({Grada.ServiceSup, Client})
      assert_receive {:commit, 4}, 10_000
      assert_receive {:DOWN, ^ref, :process, ^pid, _}, 10_000
    end

    test "an offset start out of range goes to auto_offset_reset", %{servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      for i <- 0..2, do: {:ok, _} = Client.send_sync("t", "v#{i}", partition: 0)

      {:ok, _} =
        Grada.Consumer.start(Client, "t", 0, start_at: 100, auto_offset_reset: :earliest)

      for i <- 0..2, do: assert_receive({:record, %Grada.ConsumerRecord{offset: ^i}}, 10_000)
    end

    test "a callback returning something else is retried, the consumer goes on",
         %{servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      on_exit(fn -> :persistent_term.erase({Client, :record_reply}) end)
      :persistent_term.put({Client, :record_reply}, {:ok, :not_valid})
      {:ok, _} = Client.send_sync("t", "v0", partition: 0)

      {:ok, pid} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 0}}, 5_000
      :persistent_term.put({Client, :record_reply}, :ok)

      # the same record again, after the retry delay, in the same process
      assert_receive {:record, %Grada.ConsumerRecord{offset: 0}}, 10_000
      assert_receive {:after_poll, "t", 0, 1}, 5_000
      assert Process.alive?(pid)
    end

    test "a worker waiting for records is not stuck, one in a callback is",
         %{servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      on_exit(fn -> :persistent_term.erase({Client, :record_sleep}) end)
      far_future = Bitwise.bsl(1, 62)
      ref = :atomics.new(1, signed: true)
      :atomics.put(ref, 1, 0)

      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest, progress: ref)
      # subscribed, no records: idle
      Process.sleep(300)
      assert :atomics.get(ref, 1) == far_future

      :persistent_term.put({Client, :record_sleep}, 500)
      {:ok, _} = Client.send_sync("t", "v0", partition: 0)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 0}}, 5_000
      assert :atomics.get(ref, 1) <= System.monotonic_time(:millisecond)
      assert_receive {:after_poll, "t", 0, 1}, 5_000
      wait(fn -> :atomics.get(ref, 1) == far_future end)
    end

    test "a delivery ending in a transaction marker moves past it", %{
      broker: broker,
      servers: servers
    } do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      {:ok, _} = Client.send_sync("t", "v0", partition: 0)
      1 = FakeBroker.append_commit_marker(broker, "t", 0)
      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)

      assert_receive {:record, %Grada.ConsumerRecord{offset: 0}}, 5_000
      # the next offset to read is after the marker, not the marker itself
      assert_receive {:after_poll, "t", 0, 2}, 5_000
      {:ok, _} = Client.send_sync("t", "v2", partition: 0)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 2}}, 5_000
    end

    test "a seek while the start offset is retried wins over it", %{
      broker: broker,
      servers: servers
    } do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      for i <- 0..2, do: {:ok, _} = Client.send_sync("t", "v#{i}", partition: 0)
      FakeBroker.on(broker, @list_offsets, fn _, _ -> :close end, 6)

      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)
      # neither resumes nor seeks a consumer without a start offset
      :ok = Client.pause("t", 0, false)
      :ok = Client.seek("t", 0, 2)

      assert_receive {:record, %Grada.ConsumerRecord{offset: 2}}, 10_000
      # the start offset retry has succeeded by now; the next delivery still
      # follows the seek
      Process.sleep(2_500)
      {:ok, _} = Client.send_sync("t", "v3", partition: 0)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 3}}, 10_000
      refute_received {:record, %Grada.ConsumerRecord{offset: 0}}
    end

    test "a group worker is its member's: never another consumer's, down with it",
         %{servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      {:ok, assigned} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)
      member = spawn(fn -> Process.sleep(:infinity) end)

      # one consumer per partition in a service: not adopted by a group
      assert {:error, {:already_consumed, ^assigned}} =
               Grada.Consumer.start(Client, "t", 0, member: member)

      ref = Process.monitor(assigned)
      GenServer.cast(assigned, :do_stop)
      assert_receive {:DOWN, ^ref, :process, _, _}, 5_000

      {:ok, worker} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest, member: member)
      assert {:ok, ^worker} = Grada.Consumer.start(Client, "t", 0, member: member)
      ref = Process.monitor(worker)
      Process.exit(member, :kill)
      assert_receive {:DOWN, ^ref, :process, _, :killed}, 5_000
    end

    test "a consumer keeps retrying its start offset while the broker fails",
         %{broker: broker, servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      {:ok, _} = Client.send_sync("t", "v0", partition: 0)
      FakeBroker.on(broker, @list_offsets, fn _, _ -> :close end, 3)

      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 0, value: "v0"}}, 10_000
    end

    test "starting inside a batch delivers each later record once", %{servers: servers} do
      start(servers, linger_ms: 200, fetch_max_wait_ms: 50)
      # one batch with offsets 0..4
      for i <- 0..3, do: :ok = Client.send("t", "v#{i}", partition: 0)
      {:ok, %Grada.RecordMetadata{offset: 4}} = Client.send_sync("t", "v4", partition: 0)

      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: 2)

      for i <- 2..4, do: assert_receive({:record, %Grada.ConsumerRecord{offset: ^i}}, 5_000)
      refute_receive {:record, _}, 500
    end

    test "start_at :latest skips existing records", %{servers: servers} do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      {:ok, _} = Client.send_sync("t", "old", partition: 0)
      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :latest)
      Process.sleep(2_500)
      {:ok, _} = Client.send_sync("t", "new", partition: 0)

      assert_receive {:record, %Grada.ConsumerRecord{value: "new", offset: 1}}, 5_000
      refute_received {:record, %Grada.ConsumerRecord{value: "old"}}
    end

    test "{:seek, n} skips ahead", %{servers: servers} do
      # one batch per delivery, so the seek comes after the first record
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50, max_partition_fetch_bytes: 1)
      :persistent_term.put({Client, :after_poll_reply}, {:seek, 3})
      for i <- 0..2, do: {:ok, _} = Client.send_sync("t", "v#{i}", partition: 0)
      {:ok, _} = Grada.Consumer.start(Client, "t", 0, start_at: :earliest)
      assert_receive {:after_poll, "t", 0, 1}, 5_000
      :persistent_term.put({Client, :after_poll_reply}, :ok)

      {:ok, _} = Client.send_sync("t", "v3", partition: 0)
      assert_receive {:record, %Grada.ConsumerRecord{offset: 3}}, 5_000
      refute_received {:record, %Grada.ConsumerRecord{offset: 1}}
      refute_received {:record, %Grada.ConsumerRecord{offset: 2}}
    end
  end

  describe "regression fixes" do
    test "Sender preserves :cancel ahead of :batch in its mailbox", %{
      broker: broker,
      servers: servers
    } do
      start(servers, linger_ms: 0)
      {:ok, sender} = Grada.Sender.get(Client, 1, 0, -1)
      # Encode two valid single-record batches
      {rec1, _} = Grada.Encode.record(0, 0, nil, "old", [])
      {rec2, _} = Grada.Encode.record(0, 0, nil, "new", [])
      now = System.os_time(:millisecond)
      b1 = IO.iodata_to_binary(Grada.Encode.record_batch([rec1], 1, now, now, :none, nil, {-1, -1}, -1))
      b2 = IO.iodata_to_binary(Grada.Encode.record_batch([rec2], 1, now, now, :none, nil, {-1, -1}, -1))

      # Queue [:batch b1, :cancel, :batch b2] while the sender is suspended so
      # all three sit in its mailbox together and batches/3 drains them in order
      :sys.suspend(sender)
      ref1 = make_ref()
      ref2 = make_ref()
      Grada.Sender.send_batch(sender, self(), ref1, "t", 0, b1)
      Grada.Sender.cancel(sender, self(), "t", 0)
      Grada.Sender.send_batch(sender, self(), ref2, "t", 0, b2)
      :sys.resume(sender)

      assert_receive {{:grada_produce, ^ref2}, {:ok, %{offset: 0}}}, 5_000
      refute_received {{:grada_produce, ^ref1}, _}
      assert [{0, nil, "new"}] = FakeBroker.log(broker, "t", 0)
    end

    test "Consumer start_at: :committed queries only its own partition offsets", %{
      broker: broker,
      servers: servers
    } do
      start(servers, linger_ms: 0, fetch_max_wait_ms: 50)
      port = FakeBroker.port(broker)
      coord_reply = <<0::16, 1::32, 9::16, "127.0.0.1", port::32>>
      offset_fetch_reply = <<1::32, 2::16, "t8", 1::32, 3::32, -1::signed-64, -1::signed-16, 0::16>>

      FakeBroker.on(broker, 10, fn _, _ -> {:reply, coord_reply} end, 10)
      FakeBroker.on(broker, 9, fn _, _ -> {:reply, offset_fetch_reply} end, 10)

      {:ok, _} = Client.send_sync("t8", "v0", partition: 3)

      {:ok, _pid} =
        Grada.Consumer.start(Client, "t8", 3,
          start_at: :committed,
          group_id: "cg-single-part",
          auto_offset_reset: :earliest
        )

      assert_receive {:record, %Grada.ConsumerRecord{topic: "t8", partition: 3, value: "v0"}}, 5_000
      # Only 2 ListOffsets RPCs (:first and :next) for partition 3, not 16 for all 8 partitions
      assert length(FakeBroker.requests(broker, @list_offsets)) == 2
      assert length(FakeBroker.requests(broker, 9)) == 1
    end

    test "stale coordinator cache is invalidated on transport error in offset_commit", %{
      broker: broker,
      servers: servers
    } do
      start(servers, linger_ms: 0)
      port = FakeBroker.port(broker)
      coord_reply = <<0::16, 1::32, 9::16, "127.0.0.1", port::32>>
      commit_reply = <<1::32, 1::16, "t", 1::32, 0::32, 0::16>>

      FakeBroker.on(broker, 10, fn _, _ -> {:reply, coord_reply} end, 10)
      FakeBroker.on(broker, 8, fn _, _ -> {:reply, commit_reply} end, 10)

      # Poison the cached coordinator with a non-existent broker id 999
      :persistent_term.put({Grada.Groups, Client, :coordinator, "cg-stale"}, 999)
      on_exit(fn -> Grada.Groups.invalidate_coordinator(Client, "cg-stale") end)

      assert :ok = Grada.Groups.offset_commit(Client, "cg-stale", "t", 0, 5, "")
      assert length(FakeBroker.requests(broker, 10)) >= 1
    end

    test "Producer returns :topic_not_found instead of ArithmeticError on 0-partition cache", %{
      servers: servers
    } do
      start(servers, linger_ms: 0)
      :persistent_term.put({Grada.Service, Client, :topics, "empty"}, {0, %{}, nil})
      on_exit(fn -> :persistent_term.erase({Grada.Service, Client, :topics, "empty"}) end)

      assert {:error, :topic_not_found} = Client.send("empty", "v", key: "k")
      assert {:error, :topic_not_found} = Client.send("empty", "v", [])
    end

    test "idle timeout does not kill a connection while a request is in flight", %{
      broker: broker,
      servers: servers
    } do
      start(servers, connections_max_idle_ms: 150, linger_ms: 0)
      # Delay ListOffsets longer than connections_max_idle_ms
      FakeBroker.on(broker, @list_offsets, fn _vsn, _body -> {:delay, 300} end)

      assert {:ok, 0} = Grada.get_offset(Client, "t", 0, :next)
    end

    test "Admin.elect_leaders rejects invalid election_type", %{servers: servers} do
      start(servers)

      assert_raise ArgumentError, ~r/invalid election_type/, fn ->
        apply(Grada.Admin, :elect_leaders, [Client, :bogus])
      end
    end
  end

  ## Helpers

  # InitProducerId v3+ body: {producer_id, producer_epoch}. The version is
  # asserted, not returned: before ApiVersions the client speaks v0, whose
  # body has neither field.
  defp init_requests(broker) do
    for {@init_producer_id, vsn, body} <- FakeBroker.requests(broker, @init_producer_id) do
      assert vsn >= 3
      <<0, _timeout::signed-32, id::signed-64, epoch::signed-16, 0>> = body
      {id, epoch}
    end
  end

  # First partition of each Produce: {producer_id, producer_epoch, base_sequence}
  defp produce_epochs(broker) do
    for {@produce, vsn, body} <- FakeBroker.requests(broker, @produce), vsn < 9 do
      <<tid_len::signed-16, rest::binary>> = body
      rest = if tid_len > 0, do: binary_part(rest, tid_len, byte_size(rest) - tid_len), else: rest

      <<_acks::signed-16, _timeout::32, _ntopics::32, len::16, _name::binary-size(len),
        _nparts::32, _partition::32, size::32, batch::binary-size(size), _::binary>> = rest

      <<_base::64, blen::32, after_len::binary-size(blen), _::binary>> = batch

      <<_leader_epoch::32, 2, _crc::32, _attrs::16, _last::32, _base_ts::64, _max_ts::64,
        producer_id::signed-64, producer_epoch::signed-16, base_sequence::signed-32, _::binary>> =
        after_len

      {producer_id, producer_epoch, base_sequence}
    end
  end

  defp produce_error(topic, partition, code, vsn) do
    log_start = if vsn >= 5, do: <<-1::signed-64>>, else: <<>>

    <<1::32, byte_size(topic)::16, topic::binary, 1::32, partition::32, code::16, -1::signed-64,
      -1::signed-64>> <> log_start <> <<0::32>>
  end

  # Metadata v0: broker 1 and a one-partition topic whose partition has no
  # leader (LEADER_NOT_AVAILABLE, leader -1)
  defp leaderless_metadata(port, topic) do
    host = "127.0.0.1"

    <<1::32, 1::32, byte_size(host)::16, host::binary, port::32, 1::32, 0::16,
      byte_size(topic)::16, topic::binary, 1::32, 5::16, 0::32, -1::signed-32, 1::32, 1::32,
      0::32>>
  end

  defp wait(fun, tries \\ 100) do
    cond do
      fun.() ->
        :ok

      tries == 0 ->
        flunk("condition not met")

      true ->
        Process.sleep(50)
        wait(fun, tries - 1)
    end
  end
end

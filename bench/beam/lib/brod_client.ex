defmodule BeamBench.Brod do
  @moduledoc false
  @client :bench_brod

  def version, do: BeamBench.app_version(:brod)

  defp start(opts, producer?) do
    {:ok, _} = Application.ensure_all_started(:brod)
    acks = case opts[:acks] do "all" -> -1; a -> String.to_integer(a) end
    compression = case opts[:compression] do "none" -> :no_compression; c -> String.to_atom(c) end

    producer = [
      required_acks: acks,
      max_linger_ms: opts[:linger_ms],
      # brod lingers only up to this many records (default 0: never), so
      # Java's linger.ms + batch.size is max_linger_ms + the records that
      # fill a batch
      max_linger_count: max(div(opts[:batch_size], opts[:size]), 1),
      max_batch_size: opts[:batch_size],
      compression: compression,
      partition_buffer_limit: 100_000,
      partition_onwire_limit: 5
    ]

    :ok =
      :brod.start_client(BeamBench.endpoints(opts), @client,
        auto_start_producers: producer?,
        default_producer_config: producer
      )

    {:ok, n} = wait(fn -> :brod.get_partitions_count(@client, opts[:topic]) end)
    n
  end

  defp wait(fun, tries \\ 100) do
    case fun.() do
      {:ok, _} = ok -> ok
      _ when tries > 0 -> Process.sleep(200) && wait(fun, tries - 1)
      other -> other
    end
  end

  # brod:produce/5 waits for the partition producer to buffer each record, so
  # one caller is bound by that round trip: 8 callers share the window
  @callers 8

  def produce(opts) do
    start(opts, true)
    value = BeamBench.payload(opts)
    topic = opts[:topic]
    n = opts[:messages]
    window = div(opts[:window], @callers)
    parent = self()
    t0 = System.monotonic_time(:microsecond)

    for i <- 0..(@callers - 1) do
      count = div(n, @callers) + if(i < rem(n, @callers), do: 1, else: 0)
      spawn_link(fn -> send(parent, {:caller, loop(topic, value, 0, count, 0, window, %{}, [], 0)}) end)
    end

    {lat, errors} =
      Enum.reduce(1..@callers, {[], 0}, fn _, {lat, err} ->
        receive do
          {:caller, {l, e}} -> {l ++ lat, err + e}
        end
      end)

    %{messages: n, elapsed_us: System.monotonic_time(:microsecond) - t0, latencies_us: lat, errors: errors}
  end

  # produce_sync/5 from `window` concurrent callers, as grada-sync does with
  # send_sync/4
  def produce_sync(opts) do
    start(opts, true)
    value = BeamBench.payload(opts)
    topic = opts[:topic]
    t0 = System.monotonic_time(:microsecond)

    {lat, errors} =
      BeamBench.windowed(opts[:messages], opts[:window], fn _ ->
        :brod.produce_sync(@client, topic, :random, "", value)
      end)

    %{messages: opts[:messages], elapsed_us: System.monotonic_time(:microsecond) - t0, latencies_us: lat, errors: errors}
  end

  # Async produce with at most `window` unacked requests (brod replies by message)
  defp loop(_topic, _value, sent, n, 0, _window, _refs, lat, err) when sent == n, do: {lat, err}

  defp loop(topic, value, sent, n, inflight, window, refs, lat, err) when sent < n and inflight < window do
    {:ok, ref} = :brod.produce(@client, topic, :random, "", value)
    refs = Map.put(refs, ref, System.monotonic_time(:microsecond))
    loop(topic, value, sent + 1, n, inflight + 1, window, refs, lat, err)
  end

  defp loop(topic, value, sent, n, inflight, window, refs, lat, err) do
    receive do
      {:brod_produce_reply, ref, _offset, result} ->
        {t, refs} = Map.pop(refs, ref)
        {lat, err} =
          if result == :brod_produce_req_acked,
            do: {[System.monotonic_time(:microsecond) - t | lat], err},
            else: {lat, err + 1}

        loop(topic, value, sent, n, inflight - 1, window, refs, lat, err)
    end
  end

  def consume(opts) do
    partitions = start(opts, false)
    topic = opts[:topic]
    :ok =
      :brod.start_consumer(@client, topic,
        begin_offset: :earliest,
        prefetch_count: 10_000,
        prefetch_bytes: 10_485_760,
        max_bytes: 1_048_576
      )
    # one subscriber per partition, as brod_group_subscriber_v2 and
    # brod_topic_subscriber workers: a single one would serialize the
    # partitions' message sets
    n = opts[:messages]
    counter = :counters.new(2, [:atomics])
    first = :atomics.new(1, [])

    for p <- 0..(partitions - 1) do
      spawn_link(fn ->
        {:ok, _} = :brod.subscribe(@client, self(), topic, p, begin_offset: :earliest)
        subscriber(counter, first)
      end)
    end

    wait_count(counter, n)
    us = System.monotonic_time(:microsecond) - :atomics.get(first, 1)
    got = :counters.get(counter, 1)
    %{messages: got, elapsed_us: us, size: div(:counters.get(counter, 2), max(got, 1))}
  end

  defp subscriber(counter, first) do
    receive do
      {pid, {:kafka_message_set, _topic, _partition, _hw, msgs}} ->
        :atomics.compare_exchange(first, 1, 0, System.monotonic_time(:microsecond))

        {c, b, last} =
          Enum.reduce(msgs, {0, 0, nil}, fn {:kafka_message, off, _k, v, _tt, _ts, _h}, {c, b, _} ->
            {c + 1, b + byte_size(v), off}
          end)

        if last, do: :brod.consume_ack(pid, last)
        :counters.add(counter, 1, c)
        :counters.add(counter, 2, b)
        subscriber(counter, first)
    end
  end

  defp wait_count(c, n) do
    if :counters.get(c, 1) >= n, do: :ok, else: (Process.sleep(1); wait_count(c, n))
  end
end

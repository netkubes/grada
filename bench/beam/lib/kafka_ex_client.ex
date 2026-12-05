defmodule BeamBench.KafkaEx do
  @moduledoc false
  # kafka_ex has no batching producer: records go in synchronous Produce
  # requests of batch_size bytes. Each call waits on its client process (a
  # GenServer with one connection per broker), so partitions get their own
  # clients, up to @clients (1 000 partitions share 8): one shared client
  # would serialize the partitions.
  @clients 8

  def version, do: BeamBench.app_version(:kafka_ex)

  defp client(opts) do
    {:ok, _} = Application.ensure_all_started(:kafka_ex)
    brokers = for {h, p} <- BeamBench.endpoints(opts), do: {to_string(h), p}
    {:ok, client} = KafkaEx.API.start_client(brokers: brokers)
    client
  end

  defp partitions(opts) do
    client = client(opts)
    {:ok, [info]} = KafkaEx.API.topics_metadata(client, [opts[:topic]])
    info.partition_leaders |> Map.keys() |> Enum.sort()
  end

  defp clients(partitions, opts) do
    pool = List.to_tuple(for _ <- 1..min(length(partitions), @clients), do: client(opts))
    partitions |> Enum.with_index() |> Map.new(fn {p, i} -> {p, elem(pool, rem(i, tuple_size(pool)))} end)
  end

  def produce(opts) do
    partitions = partitions(opts)
    value = BeamBench.payload(opts)
    per_req = max(div(opts[:batch_size], opts[:size]), 1)
    acks = case opts[:acks] do "all" -> -1; a -> String.to_integer(a) end
    compression = String.to_atom(opts[:compression])
    n = opts[:messages]
    np = length(partitions)
    clients = clients(partitions, opts)
    t0 = System.monotonic_time(:microsecond)

    results =
      partitions
      |> Enum.with_index()
      |> Task.async_stream(
        fn {p, i} ->
          count = div(n, np) + if(i < rem(n, np), do: 1, else: 0)
          produce_opts = [acks: acks, compression: compression]
          send_batches(clients[p], opts[:topic], p, value, count, per_req, produce_opts, [], 0)
        end,
        timeout: :infinity,
        max_concurrency: np
      )
      |> Enum.map(fn {:ok, r} -> r end)

    lat = Enum.flat_map(results, &elem(&1, 0))
    errors = Enum.sum(Enum.map(results, &elem(&1, 1)))
    %{messages: n, elapsed_us: System.monotonic_time(:microsecond) - t0, latencies_us: lat, errors: errors}
  end

  defp send_batches(_c, _t, _p, _v, 0, _per, _opts, lat, err), do: {lat, err}

  defp send_batches(client, topic, p, value, left, per, opts, lat, err) do
    k = min(left, per)
    msgs = for _ <- 1..k, do: %{value: value}
    t = System.monotonic_time(:microsecond)
    result = KafkaEx.API.produce(client, topic, p, msgs, opts)
    us = System.monotonic_time(:microsecond) - t

    {lat, err} =
      if match?({:ok, _}, result), do: {List.duplicate(us, k) ++ lat, err}, else: {lat, err + k}

    send_batches(client, topic, p, value, left - k, per, opts, lat, err)
  end

  def consume(opts) do
    partitions = partitions(opts)
    n = opts[:messages]
    counter = :counters.new(2, [:atomics])
    first = :atomics.new(1, [])
    clients = clients(partitions, opts)

    tasks =
      for p <- partitions do
        Task.async(fn -> fetch_loop(clients[p], opts[:topic], p, 0, n, counter, first) end)
      end

    Task.await_many(tasks, :infinity)
    got = :counters.get(counter, 1)
    t0 = :atomics.get(first, 1)
    %{messages: got, elapsed_us: System.monotonic_time(:microsecond) - t0, size: div(:counters.get(counter, 2), max(got, 1))}
  end

  defp fetch_loop(client, topic, p, offset, n, counter, first) do
    if :counters.get(counter, 1) >= n do
      :ok
    else
      {:ok, fetch} = KafkaEx.API.fetch(client, topic, p, offset, max_bytes: 1_048_576, max_wait_time: 100)

      case fetch.records do
        # the topic is written before it is read: a partition read up to its
        # high watermark is done, and its 100 ms waits would hold up the
        # partitions sharing its client
        [] when offset >= fetch.high_watermark ->
          :ok

        [] ->
          fetch_loop(client, topic, p, offset, n, counter, first)

        records ->
          :atomics.compare_exchange(first, 1, 0, System.monotonic_time(:microsecond))
          :counters.add(counter, 1, length(records))
          :counters.add(counter, 2, Enum.reduce(records, 0, &(byte_size(&1.value || "") + &2)))
          fetch_loop(client, topic, p, List.last(records).offset + 1, n, counter, first)
      end
    end
  end
end

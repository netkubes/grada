defmodule BeamBench.GradaService do
  use Grada

  @impl true
  def handle_record(%Grada.ConsumerRecord{value: v}) do
    :counters.add(:persistent_term.get(:bench_counter), 1, 1)
    :counters.add(:persistent_term.get(:bench_counter), 2, byte_size(v || ""))
    :ok
  end
end

# More services for --services (each a module): independent producers
for i <- 2..8 do
  defmodule Module.concat(BeamBench, "GradaService#{i}") do
    use Grada
  end
end

defmodule BeamBench.Grada do
  @moduledoc false
  alias BeamBench.GradaService, as: S

  def version, do: BeamBench.app_version(:grada)

  defp start(opts, service \\ S) do
    acks = case opts[:acks] do "all" -> :all; "-1" -> :all; a -> String.to_integer(a) end

    {:ok, _} =
      Grada.start_link(service,
        bootstrap_servers: BeamBench.servers(opts),
        acks: acks,
        linger_ms: opts[:linger_ms],
        batch_size: opts[:batch_size],
        compression_type: String.to_atom(opts[:compression]),
        connections_per_broker: opts[:connections]
      )

    wait_topic(service, opts[:topic], 100)
  end

  defp wait_topic(_service, _topic, 0), do: raise("topic not found")

  defp wait_topic(service, topic, n) do
    Grada.update_metadata(service)

    case Grada.partitions_for(service, topic) do
      {:ok, [_ | _] = ps} -> ps
      _ -> Process.sleep(200) && wait_topic(service, topic, n - 1)
    end
  end

  # As Java's kafka-producer-perf-test: send/4 every record (from `callers`
  # processes: one, as Java's one thread, or 8, as brod and kafka_ex; with
  # `services` > 1, that many services, as many Java producers, each with its
  # own partition producers and connections, caller i on service i mod
  # `services`), then wait for
  # each partition's last record (acked after every earlier one), every
  # partition at once as Java's close() (one at a time, 1 000 partitions
  # waited 1 000 lingers and round trips in a row)
  def produce(opts) do
    services = [S | for(i <- 2..opts[:services]//1, do: Module.concat(BeamBench, "GradaService#{i}"))]
    [partitions | _] = Enum.map(services, &start(opts, &1))
    services = List.to_tuple(services)
    value = BeamBench.payload(opts)
    t0 = System.monotonic_time(:microsecond)
    callers = opts[:callers]
    n = opts[:messages]

    errors =
      1..callers
      |> Enum.map(fn i ->
        count = div(n, callers) + if(i <= rem(n, callers), do: 1, else: 0)
        service = elem(services, rem(i - 1, tuple_size(services)))
        Task.async(fn -> Enum.count(1..count//1, fn _ -> Grada.send(service, opts[:topic], value, []) != :ok end) end)
      end)
      |> Task.await_many(:infinity)
      |> Enum.sum()

    flush = for service <- Tuple.to_list(services), p <- partitions, do: {service, p}

    errors =
      flush
      |> Task.async_stream(fn {service, p} -> Grada.send_sync(service, opts[:topic], value, partition: p) end,
        max_concurrency: length(flush),
        timeout: :infinity
      )
      |> Enum.reduce(errors, fn
        {:ok, {:ok, _}}, errors -> errors
        _, errors -> errors + 1
      end)

    %{messages: opts[:messages], elapsed_us: System.monotonic_time(:microsecond) - t0, errors: errors}
  end

  # send_sync from `window` concurrent callers, with per-record latency
  def produce_sync(opts) do
    start(opts)
    value = BeamBench.payload(opts)
    t0 = System.monotonic_time(:microsecond)

    {lat, errors} =
      BeamBench.windowed(opts[:messages], opts[:window], fn _ ->
        case S.send_sync(opts[:topic], value, []) do
          {:ok, _} -> :ok
          e -> e
        end
      end)

    %{messages: opts[:messages], elapsed_us: System.monotonic_time(:microsecond) - t0, latencies_us: lat, errors: errors}
  end

  def consume(opts) do
    partitions = start(opts)
    counter = :counters.new(2, [:atomics])
    :persistent_term.put(:bench_counter, counter)
    for p <- partitions, do: {:ok, _} = Grada.Consumer.start(S, opts[:topic], p, start_at: :earliest)
    t0 = wait_first(counter)
    n = opts[:messages]
    wait_count(counter, n)
    us = System.monotonic_time(:microsecond) - t0
    got = :counters.get(counter, 1)
    %{messages: got, elapsed_us: us, size: div(:counters.get(counter, 2), max(got, 1))}
  end

  defp wait_first(c) do
    if :counters.get(c, 1) > 0, do: System.monotonic_time(:microsecond), else: (Process.sleep(1); wait_first(c))
  end

  defp wait_count(c, n) do
    if :counters.get(c, 1) >= n, do: :ok, else: (Process.sleep(1); wait_count(c, n))
  end
end

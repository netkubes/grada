defmodule Grada.PerfProbeClient do
  use Grada
end

defmodule Grada.PerfProbeTest do
  # Local produce-path profile against Grada.FakeBroker:
  #   PROFILE=1 mix test test/perf/produce_probe_test.exs --include perf
  # PROFILE=caller profiles only one caller's own work (PROBE_MODE=async)
  use ExUnit.Case, async: false
  alias Grada.FakeBroker
  alias Grada.PerfProbeClient, as: Client
  @moduletag :perf

  test "send_sync throughput" do
    Logger.configure(level: :info)
    {:ok, broker} = FakeBroker.start_link(%{"t8" => 8, "t1" => 1, "t1000" => 1000})
    buffer = String.to_integer(System.get_env("PROBE_BUFFER", "33554432"))

    {:ok, _} =
      Client.start_link(
        bootstrap_servers: ["127.0.0.1:#{FakeBroker.port(broker)}"],
        metadata_max_age_ms: 60_000,
        buffer_memory: buffer
      )

    Process.sleep(300)
    Client.update_metadata()
    v = :binary.copy("x", String.to_integer(System.get_env("SIZE", "100")))
    topic = System.get_env("PROBE_TOPIC", "t8")
    parts = %{"t1" => [0], "t8" => Enum.to_list(0..7), "t1000" => Enum.to_list(0..999)}[topic]
    n = String.to_integer(System.get_env("PROBE_N", "200000"))
    c = String.to_integer(System.get_env("PROBE_C", "4000"))
    # PROBE_MODE=async: send/4 from c processes, then one send_sync per partition
    # (acked in order after every earlier record)
    run =
      case System.get_env("PROBE_MODE", "sync") do
        "sync" ->
          fn n ->
            parent = self()

            for _ <- 1..c,
                do:
                  spawn(fn ->
                    for _ <- 1..div(n, c), do: {:ok, _} = Client.send_sync(topic, v)
                    send(parent, :done)
                  end)

            for _ <- 1..c, do: receive(do: (:done -> :ok))
          end

        "async" ->
          fn n ->
            parent = self()
            t0 = System.monotonic_time(:microsecond)

            for _ <- 1..c,
                do:
                  spawn(fn ->
                    for _ <- 1..div(n, c), do: :ok = Client.send(topic, v, [])
                    send(parent, :done)
                  end)

            for _ <- 1..c, do: receive(do: (:done -> :ok))
            us = System.monotonic_time(:microsecond) - t0
            IO.puts("  callers done: #{round(n / (us / 1_000_000))} msg/s")
            # every partition at once, as Java's close() and the benchmark
            parts
            |> Task.async_stream(&Client.send_sync(topic, v, partition: &1),
              max_concurrency: length(parts),
              timeout: :infinity
            )
            |> Enum.each(fn {:ok, {:ok, _}} -> :ok end)
          end
      end

    run.(div(n, 10))

    if System.get_env("PROFILE") == "caller" do
      Mix.ensure_application!(:tools)
      fun = fn -> for _ <- 1..div(n, 10), do: :ok = Client.send(topic, v, []) end
      apply(:tprof, :profile, [fun, %{type: :call_time, report: {:total, :measurement}}])
    end

    # PROBE_STATS=1: the producers' longest mailbox and largest heap (words) while it runs
    sampler =
      if System.get_env("PROBE_STATS") do
        spawn(fn -> sample({0, 0}) end)
      end

    # PROBE_DELAY=ms: every Produce answered that late, as a busy broker
    if d = System.get_env("PROBE_DELAY") do
      d = String.to_integer(d)
      FakeBroker.on(broker, 0, fn _, _ -> {:delay, d} end, 1_000_000_000)
    end

    {cpu0, _} = :erlang.statistics(:runtime)
    r0 = length(FakeBroker.requests(broker, 0))

    {us, _} =
      if System.get_env("PROFILE") == "1" do
        profile(fn -> :timer.tc(fn -> run.(n) end) end)
      else
        :timer.tc(fn -> run.(n) end)
      end

    reqs = length(FakeBroker.requests(broker, 0)) - r0
    {cpu1, _} = :erlang.statistics(:runtime)
    IO.puts("  cpu #{cpu1 - cpu0} ms, #{Float.round((cpu1 - cpu0) * 1000 / n, 2)} µs/msg")

    if sampler do
      send(sampler, {:stop, self()})
      receive(do: ({:max, max} -> IO.puts("max mailbox, heap: #{inspect(max)}")))

      for {_, _, pid} <- Grada.Producer.get_all(Client) do
        IO.inspect(Process.info(pid, [:garbage_collection, :total_heap_size, :reductions]),
          label: "producer"
        )
      end
    end

    IO.puts(
      "#{System.get_env("PROBE_MODE", "sync")} n=#{n} c=#{c} #{round(n / (us / 1_000_000))} msg/s, #{reqs} produce requests (#{div(n, max(reqs, 1))}/req)"
    )
  end

  defp sample({len, heap}) do
    receive do
      {:stop, pid} -> send(pid, {:max, {len, heap}})
    after
      10 ->
        Grada.Producer.get_all(Grada.PerfProbeClient)
        |> Enum.reduce({len, heap}, fn {_, _, pid}, {l, h} ->
          case Process.info(pid, [:message_queue_len, :total_heap_size]) do
            [message_queue_len: l2, total_heap_size: h2] -> {max(l, l2), max(h, h2)}
            nil -> {l, h}
          end
        end)
        |> sample()
    end
  end

  # All processes, call_time; functions sorted by own time
  defp profile(fun) do
    Mix.ensure_application!(:tools)
    {:ok, _} = apply(:tprof, :start, [%{type: :call_time}])
    apply(:tprof, :enable_trace, [:all])
    apply(:tprof, :set_pattern, [:_, :_, :_])
    result = fun.()
    apply(:tprof, :disable_trace, [:all])
    sample = apply(:tprof, :collect, [])
    apply(:tprof, :format, [apply(:tprof, :inspect, [sample, :total, :measurement])])
    apply(:tprof, :stop, [])
    result
  end
end

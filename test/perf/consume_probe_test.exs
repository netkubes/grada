defmodule Grada.PerfConsumeClient do
  use Grada

  @impl true
  def handle_record(_record) do
    :counters.add(:persistent_term.get({__MODULE__, :counter}), 1, 1)
    :ok
  end
end

defmodule Grada.PerfConsumeTest do
  # Local consume-path probe against Grada.FakeBroker:
  #   PROBE_N=500000 mix test test/perf/consume_probe_test.exs --include perf
  use ExUnit.Case, async: false
  alias Grada.FakeBroker
  alias Grada.PerfConsumeClient, as: Client
  @moduletag :perf
  @moduletag timeout: 300_000

  test "consumer throughput" do
    Logger.configure(level: :info)
    {:ok, broker} = FakeBroker.start_link(%{"t1" => 1})
    start_supervised!({Client, bootstrap_servers: ["127.0.0.1:#{FakeBroker.port(broker)}"], metadata_max_age_ms: 60_000, fetch_max_wait_ms: 10})
    Process.sleep(300)
    Client.update_metadata()
    n = String.to_integer(System.get_env("PROBE_N", "500000"))
    v = :binary.copy("x", String.to_integer(System.get_env("PROBE_SIZE", "100")))
    for _ <- 1..n, do: :ok = Client.send("t1", v, partition: 0)
    {:ok, _} = Client.send_sync("t1", v, partition: 0)

    counter = :counters.new(1, [])
    :persistent_term.put({Client, :counter}, counter)
    run = fn ->
      :timer.tc(fn ->
        {:ok, _} = Grada.Consumer.start(Client, "t1", 0, start_at: :earliest)
        wait(counter, n + 1)
      end)
    end

    {us, _} = if System.get_env("PROFILE"), do: profile(run), else: run.()
    IO.puts("consume n=#{n} #{round((n + 1) / (us / 1_000_000))} msg/s")
  end

  defp wait(counter, n) do
    if :counters.get(counter, 1) >= n, do: :ok, else: (Process.sleep(1); wait(counter, n))
  end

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

defmodule BeamBench do
  @moduledoc """
  mix run -e 'BeamBench.main(System.argv())' -- --client grada|brod|kafka_ex
    produce|consume --brokers B --topic T --messages N --size S [--acks A]
    [--linger-ms L] [--batch-size BYTES] [--compression C]
    [--callers N] [--connections N] [--services N] (grada produce: caller
    processes, connections per broker, services as independent producers)

  Prints one JSON line, as the other drivers.
  """

  @switches [
    client: :string,
    brokers: :string,
    topic: :string,
    messages: :integer,
    size: :integer,
    acks: :string,
    linger_ms: :integer,
    batch_size: :integer,
    compression: :string,
    window: :integer,
    callers: :integer,
    connections: :integer,
    services: :integer
  ]

  def main(argv) do
    {opts, [mode], _} = OptionParser.parse(argv, switches: @switches)

    opts =
      Keyword.merge(
        [
          messages: 1_000_000,
          size: 100,
          acks: "1",
          linger_ms: 5,
          batch_size: 16_384,
          compression: "none",
          window: 20_000,
          callers: 1,
          connections: 1,
          services: 1
        ],
        opts
      )

    client = Keyword.fetch!(opts, :client)

    # grada-sync / brod-sync: send_sync/4 / produce_sync/5 callers instead of
    # send/4 / produce/5
    {mod, fun} =
      case {client, mode} do
        {"grada-sync", "produce"} -> {BeamBench.Grada, :produce_sync}
        {"grada-sync", "consume"} -> {BeamBench.Grada, :consume}
        {"brod-sync", "produce"} -> {BeamBench.Brod, :produce_sync}
        {"brod-sync", "consume"} -> {BeamBench.Brod, :consume}
        _ -> {Module.concat(BeamBench, Macro.camelize(client)), String.to_atom(mode)}
      end

    result = apply(mod, fun, [opts])
    report(client, mod.version(), mode, opts, result)
    System.halt(0)
  end

  def servers(opts), do: String.split(opts[:brokers], ",")

  def endpoints(opts) do
    for s <- servers(opts) do
      [h, p] = String.split(s, ":")
      {String.to_charlist(h), String.to_integer(p)}
    end
  end

  # As Java's kafka-producer-perf-test: random A-Z, reused for every record
  def payload(opts) do
    :rand.seed(:exsss, 42)
    for _ <- 1..opts[:size], into: <<>>, do: <<?A + :rand.uniform(26) - 1>>
  end

  defp report(client, version, mode, opts, %{elapsed_us: us, messages: n} = r) do
    lat = Enum.sort(Map.get(r, :latencies_us, []))
    pct = fn q -> if lat == [], do: 0, else: Enum.at(lat, trunc(length(lat) * q)) / 1000 end
    size = Map.get(r, :size, opts[:size])
    s = us / 1_000_000

    IO.puts(
      JSON.encode!(%{
        client: client,
        version: version,
        mode: mode,
        messages: n,
        bytes: n * size,
        elapsed_ms: Float.round(us / 1000, 1),
        msgs_per_sec: Float.round(n / s, 1),
        mb_per_sec: Float.round(n * size / s / 1_048_576, 2),
        p50_ms: pct.(0.5),
        p99_ms: pct.(0.99),
        errors: Map.get(r, :errors, 0)
      })
    )
  end

  @doc "Runs `fun.(i)` for 0..n-1 with at most `window` in flight; returns latencies (µs)."
  # `window` closed-loop callers share the n calls. Not Task.async_stream:
  # with a large max_concurrency its selective receive while spawning scans
  # the growing result mailbox, which made fast clients look slow.
  def windowed(n, window, fun) do
    parent = self()
    counter = :atomics.new(1, [])

    workers =
      for _ <- 1..min(window, n) do
        spawn_link(fn -> send(parent, {:windowed, self(), window_loop(counter, n, fun, [], 0)}) end)
      end

    Enum.reduce(workers, {[], 0}, fn pid, {lat, err} ->
      receive do
        {:windowed, ^pid, {l, e}} -> {l ++ lat, err + e}
      end
    end)
  end

  defp window_loop(counter, n, fun, lat, err) do
    i = :atomics.add_get(counter, 1, 1) - 1

    if i >= n do
      {lat, err}
    else
      t = System.monotonic_time(:microsecond)

      case fun.(i) do
        :ok -> window_loop(counter, n, fun, [System.monotonic_time(:microsecond) - t | lat], err)
        _ -> window_loop(counter, n, fun, lat, err + 1)
      end
    end
  end

  def app_version(app), do: to_string(Application.spec(app, :vsn))
end

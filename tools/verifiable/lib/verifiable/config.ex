defmodule Verifiable.Config do
  @moduledoc """
  Command-line and Java properties handling shared by both tools.
  """

  @doc "Brokers from `--bootstrap-server` / `--broker-list` (`host:port,...`)."
  def servers(opts) do
    (opts[:bootstrap_server] || opts[:broker_list] || raise("missing --bootstrap-server"))
    |> String.split(",", trim: true)
  end

  @doc "Reads a Java `.properties` file into a map (missing file → `%{}`)."
  def properties(nil), do: %{}

  def properties(path) do
    path
    |> File.read!()
    |> String.split("\n")
    |> Enum.map(&String.trim/1)
    |> Enum.reject(&(&1 == "" or String.starts_with?(&1, ["#", "!"])))
    |> Map.new(fn line ->
      [k, v] = String.split(line, ~r/\s*[=:]\s*/, parts: 2)
      {k, v}
    end)
  end

  @doc "Grada service options for the Java producer/consumer properties we understand."
  def grada_options(props) do
    Enum.flat_map(props, fn
      {"compression.type", v} -> [compression_type: String.to_existing_atom(v)]
      {"linger.ms", v} -> [linger_ms: String.to_integer(v)]
      {"batch.size", v} -> [batch_size: String.to_integer(v)]
      {"acks", v} -> [acks: acks(v)]
      {"request.timeout.ms", v} -> [request_timeout_ms: String.to_integer(v)]
      {"fetch.max.wait.ms", v} -> [fetch_max_wait_ms: String.to_integer(v)]
      {"security.protocol", "SSL"} -> [security_protocol: :ssl]
      _ -> []
    end)
  end

  @doc "Java `acks` (`all`, `-1`, `0`, `1`) as a Grada value."
  def acks(v) when v in ["all", "-1", -1], do: :all
  def acks(v) when v in ["0", 0], do: 0
  def acks(v) when v in ["1", 1], do: 1

  @doc "Starts the Grada service and waits until it has cluster metadata."
  def start_client(servers, options) do
    {:ok, _} = Verifiable.Client.start_link([bootstrap_servers: servers] ++ options)
    wait(fn -> match?({:ok, _, _}, Verifiable.Client.update_metadata()) end, 120)
  end

  @doc "Waits (up to `tries` × 500 ms) for `topic` to have leaders for all partitions."
  def wait_topic(topic, tries \\ 120) do
    wait(
      fn ->
        Verifiable.Client.update_metadata()
        match?({:ok, %{0 => _}}, Verifiable.Client.end_offsets(topic))
      end,
      tries
    )
  end

  defp wait(fun, 0), do: if(fun.(), do: :ok, else: {:error, :timeout})

  defp wait(fun, tries) do
    if fun.() do
      :ok
    else
      Process.sleep(500)
      wait(fun, tries - 1)
    end
  end
end

defmodule Grada.ReferenceDocsTest do
  # The reference guides list what the code has: config options and their
  # defaults, telemetry events, metrics and error reasons
  use ExUnit.Case, async: true

  @config_guide "guides/configuration-reference.md"
  @telemetry_guide "guides/telemetry.md"
  @errors_guide "guides/errors.md"

  # Rows of the service option tables: | `name` | type | `default` | Java | ...
  defp config_rows do
    [_, sections] = String.split(File.read!(@config_guide), "## Connection", parts: 2)
    [service, _] = String.split(sections, "## assign entries", parts: 2)

    for [_, name, default] <- Regex.scan(~r/^\| `(\w+)` \| [^|]+ \| `([^`]+)` \|/m, service),
        into: %{},
        do: {String.to_atom(name), elem(Code.eval_string(default), 0)}
  end

  # The defaults in mix.exs, not the env at run time
  defp app_env do
    {:ok, env} = :application.get_key(:grada, :env)
    env
  end

  test "the configuration reference lists every option with its default" do
    assert config_rows() == Map.new(app_env())
  end

  test "Grada.config_opt/0 has every option" do
    {:ok, types} = Code.Typespec.fetch_types(Grada)

    [union] =
      for {:type, {:config_opt, union, []}} <- types, do: union

    keys = union |> flatten_union() |> MapSet.new()
    env_keys = app_env() |> Keyword.keys() |> MapSet.new()
    assert MapSet.difference(env_keys, keys) == MapSet.new()
    assert MapSet.difference(keys, env_keys) == MapSet.new()
  end

  defp flatten_union({:type, _, :union, types}), do: Enum.flat_map(types, &flatten_union/1)
  defp flatten_union({:type, _, :tuple, [{:atom, _, key}, _]}), do: [key]

  test "the telemetry reference has every event the code emits" do
    emitted =
      for file <- Path.wildcard("lib/**/*.ex"),
          [_, event] <-
            Regex.scan(
              ~r/(?:Grada\.Telemetry\.|(?<![.:\w]))execute\(\s*\[([^\]|]+)\]/,
              File.read!(file)
            ),
          into: MapSet.new(),
          do: "[:grada, #{event}]"

    documented =
      for [_, event] <- Regex.scan(~r/^### `(\[:grada[^`]+\])`/m, File.read!(@telemetry_guide)),
          into: MapSet.new(),
          do: event

    assert emitted == documented
  end

  test "the telemetry reference has every metric of Grada.Telemetry.metrics/0" do
    types = %{
      Telemetry.Metrics.Counter => "counter",
      Telemetry.Metrics.Sum => "sum",
      Telemetry.Metrics.LastValue => "last value",
      Telemetry.Metrics.Distribution => "distribution"
    }

    defined =
      for metric <- Grada.Telemetry.metrics(),
          into: MapSet.new(),
          do: {Enum.join(metric.name, "."), types[metric.__struct__], metric.tags}

    documented =
      for [_, name, type, tags] <-
            Regex.scan(
              ~r/^\| `(grada\.[\w.]+)` \| ([\w ]+) \| ([^|]+) \|/m,
              File.read!(@telemetry_guide)
            ),
          into: MapSet.new() do
        tags = for [_, tag] <- Regex.scan(~r/`(\w+)`/, tags), do: String.to_atom(tag)
        {name, type, tags}
      end

    assert defined == documented
  end

  test "the error reasons of the errors guide exist" do
    kafka =
      for [_, atom] <-
            Regex.scan(
              ~r/defp kafka_error\(-?\d+\), do: :(\w+)/,
              File.read!("lib/grada/decode.ex")
            ),
          into: MapSet.new(),
          do: atom

    source = Enum.map_join(Path.wildcard("lib/**/*.ex"), &File.read!/1)

    unknown =
      for line <- String.split(File.read!(@errors_guide), "\n"),
          String.starts_with?(line, "| `"),
          [_, atom] <- Regex.scan(~r/`\{?:(\w+)/, line |> String.split("|") |> Enum.at(1)),
          not MapSet.member?(kafka, atom),
          not String.contains?(source, ":" <> atom),
          uniq: true,
          do: atom

    assert unknown == []
  end
end

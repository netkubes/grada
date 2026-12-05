defmodule Grada.GuidesTest do
  # The Elixir blocks of the guides parse, and their calls to Grada, and to
  # client modules (`use Grada`), are to public functions that exist
  use ExUnit.Case, async: true

  @files Path.wildcard("guides/**/*.{md,cheatmd}") ++
           ["README.md", "examples/cluster_explorer.livemd"]

  # Client modules of the guides' examples
  @clients ~w(MyClient MyApp.Kafka HelloKafka.Client OrderProcessor.Client Explorer
              MyApp.Events MyApp.Audit)

  # Functions `use Grada` defines that are not Grada's with the module first
  @client_only [:handle_record, :handle_records, :after_poll, :on_commit, :group_id]

  defp blocks do
    for file <- @files,
        [_, code] <- Regex.scan(~r/```elixir\n(.*?)```/s, File.read!(file)),
        # a terminal session, not code
        not (code =~ ~r/^\$ /m),
        do: {file, code}
  end

  # iex> sessions: only what was typed
  defp source(code) do
    if code =~ ~r/^\s*iex.*>/m do
      code
      |> String.split("\n")
      |> Enum.filter(&(&1 =~ ~r/^\s*(iex|\.\.\.)[^>]*>/))
      |> Enum.map_join("\n", &String.replace(&1, ~r/^\s*(iex|\.\.\.)[^>]*>\s?/, ""))
    else
      code
    end
  end

  # A keyword list of options, as many config examples are
  defp parse(code) do
    with {:error, _} = error <- Code.string_to_quoted(code),
         {:error, _} <- Code.string_to_quoted("[" <> code <> "]"),
         do: error
  end

  test "every Elixir block parses" do
    failed =
      for {file, code} <- blocks(),
          match?({:error, _}, parse(source(code))),
          do: "#{file}: #{code |> String.split("\n") |> hd()}"

    assert failed == []
  end

  test "calls to Grada and to client modules exist and are public" do
    bad =
      for {file, code} <- blocks(),
          {:ok, ast} <- [parse(source(code))],
          {mod, fun, arity} <- calls(ast),
          problem = check(mod, fun, arity),
          uniq: true,
          do: "#{file}: #{mod}.#{fun}/#{arity} #{problem}"

    assert bad == []
  end

  defp calls(ast) do
    {_, calls} =
      Macro.prewalk(ast, [], fn
        {{:., _, [{:__aliases__, _, parts}, fun]}, _, args} = node, acc when is_list(args) ->
          {node, [{Enum.join(parts, "."), fun, length(args)} | acc]}

        node, acc ->
          {node, acc}
      end)

    calls
  end

  defp check(mod, fun, arity) when mod in @clients do
    if fun in @client_only or visible?(Grada, fun, arity + 1) or visible?(Grada, fun, arity),
      do: nil,
      else: "is not a function of use Grada"
  end

  defp check("Grada" <> _ = mod, fun, arity) do
    module = Module.concat([mod])

    cond do
      not Code.ensure_loaded?(module) -> "module does not exist"
      not exported?(module, fun, arity) -> "does not exist"
      not visible?(module, fun, arity) -> "is hidden"
      true -> nil
    end
  end

  defp check(_mod, _fun, _arity), do: nil

  defp exported?(module, fun, arity),
    do: {fun, arity} in (module.__info__(:functions) ++ module.__info__(:macros))

  # Documented at this arity or a higher one (defaults)
  defp visible?(module, fun, arity) do
    exported?(module, fun, arity) and
      case Code.fetch_docs(module) do
        {:docs_v1, _, _, _, :hidden, _, _} ->
          false

        {:docs_v1, _, _, _, _, _, docs} ->
          Enum.any?(docs, fn {{_, f, a}, _, _, doc, _} ->
            f == fun and a >= arity and doc != :hidden
          end)

        _ ->
          false
      end
  end
end

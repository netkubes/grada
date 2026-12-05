defmodule Grada.DocsTest do
  # Every function in the docs is documented, and those of the public API
  # have a @spec; a function that is not API is `@doc false`
  use ExUnit.Case, async: true

  @public [
    Grada,
    Grada.Admin,
    Grada.ConsumerRecord,
    Grada.RecordMetadata,
    Grada.Telemetry,
    Grada.Compression,
    Grada.Producer,
    Grada.Consumer,
    Grada.Group.Consumer,
    Grada.Group.Coordinator,
    Grada.Group.Member,
    Grada.Group.Assignor
  ]

  defp modules do
    {:ok, modules} = :application.get_key(:grada, :modules)
    modules
  end

  defp docs(module) do
    {:docs_v1, _, _, _, moduledoc, _, docs} = Code.fetch_docs(module)
    {moduledoc, docs}
  end

  test "every module is documented or hidden" do
    missing = for m <- modules(), match?({:none, _}, docs(m)), do: m
    assert missing == []
  end

  test "every visible function, macro and callback is documented" do
    missing =
      for m <- modules(),
          {moduledoc, docs} = docs(m),
          moduledoc != :hidden,
          {{kind, name, arity}, _, _, :none, _} <- docs,
          kind in [:function, :macro, :callback],
          do: "#{inspect(m)}.#{name}/#{arity}"

    assert missing == []
  end

  test "every type of the public API is documented" do
    missing =
      for m <- @public,
          {_, docs} = docs(m),
          {{:type, name, arity}, _, _, :none, _} <- docs,
          do: "#{inspect(m)}.#{name}/#{arity}"

    assert missing == []
  end

  test "every documented function of the public API has a @spec" do
    missing =
      for m <- @public,
          {_, docs} = docs(m),
          {:ok, specs} = Code.Typespec.fetch_specs(m),
          specced = MapSet.new(specs, &elem(&1, 0)),
          {{:function, name, arity}, _, _, doc, _} <- docs,
          doc not in [:hidden, :none],
          # child_spec/1 of `use GenServer`
          name != :child_spec,
          # a spec of the highest arity covers the defaults
          not Enum.any?(arity..(arity + 3), &MapSet.member?(specced, {name, &1})),
          do: "#{inspect(m)}.#{name}/#{arity}"

    assert missing == []
  end
end

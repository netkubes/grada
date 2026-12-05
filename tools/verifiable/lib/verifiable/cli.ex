defmodule Verifiable.CLI do
  @moduledoc "Entry point used by `bin/verifiable-producer` and `bin/verifiable-consumer`."

  def main(tool, argv) do
    # already started under `mix run`; a release `eval` only loads the code
    {:ok, _} = Application.ensure_all_started(:verifiable)

    case tool do
      :producer -> Verifiable.Producer.main(argv)
      :consumer -> Verifiable.Consumer.main(argv)
    end
  end

  @doc "Arguments passed by the release wrappers (`rel/bin/*`), \\x01-separated."
  def release_argv do
    System.get_env("VERIFIABLE_ARGV", "") |> String.split("\x01", trim: true)
  end
end

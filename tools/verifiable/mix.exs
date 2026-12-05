defmodule Verifiable.MixProject do
  use Mix.Project

  # Grada implementation of Kafka's VerifiableProducer / VerifiableConsumer
  # (kafkatest system tests, test/kafkatest). Not part of the hex package.
  def project do
    [
      app: :verifiable,
      version: "0.1.0",
      elixir: "~> 1.18",
      start_permanent: Mix.env() == :prod,
      # share grada's deps and lock: same codec versions, no extra fetch
      deps_path: "../../deps",
      lockfile: "../../mix.lock",
      deps: deps(),
      # self-contained build (ERTS included) for kafkatest nodes:
      # MIX_ENV=prod mix release, then rel/bin/* (see README.md)
      releases: [
        verifiable: [include_executables_for: [:unix], steps: [:assemble, &copy_wrappers/1]]
      ]
    ]
  end

  def application do
    [extra_applications: [:logger]]
  end

  defp copy_wrappers(release) do
    for name <- ~w(verifiable-producer verifiable-consumer) do
      target = Path.join([release.path, "bin", name])
      File.cp!(Path.join("rel/bin", name), target)
      File.chmod!(target, 0o755)
    end

    release
  end

  defp deps do
    [
      {:grada, path: "../.."},
      {:crc32cer, "~> 0.1.10"},
      {:snappyer, "~> 1.2"},
      {:lz4b, "~> 0.0.13"},
      {:ezstd, "~> 1.2"}
    ]
  end
end

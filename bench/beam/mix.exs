defmodule BeamBench.MixProject do
  use Mix.Project

  # Benchmark driver for BEAM clients: Grada, brod and kafka_ex (bench/README.md)
  def project do
    [app: :beam_bench, version: "0.1.0", elixir: "~> 1.18", deps: deps()]
  end

  def application, do: [extra_applications: [:logger]]

  defp deps do
    [
      {:grada, path: "../.."},
      {:crc32cer, "~> 0.1.10 or ~> 1.1"},
      {:snappyer, "~> 1.2"},
      {:lz4b, "~> 0.0.13"},
      {:ezstd, "~> 1.2"},
      {:brod, "~> 4.7"},
      {:kafka_ex, "~> 1.2"}
    ]
  end
end

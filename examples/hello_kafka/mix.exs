defmodule HelloKafka.MixProject do
  use Mix.Project

  def project do
    [
      app: :hello_kafka,
      version: "0.1.0",
      elixir: "~> 1.17",
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  def application do
    [
      extra_applications: [:logger],
      mod: {HelloKafka.Application, []}
    ]
  end

  defp deps do
    [
      # In your own project: {:grada, "~> 0.2"}
      {:grada, path: "../.."}
    ]
  end
end

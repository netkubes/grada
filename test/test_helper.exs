# Integration tests need a broker: see test/integration/docker-compose.yml
Code.require_file("support/fake_broker.exs", __DIR__)
Code.require_file("support/batches.exs", __DIR__)

ExUnit.start(exclude: [:integration, :perf])

# Helper GenServer used by Grada.UtilTest (test .exs files are not compiled).
defmodule Grada.EchoServer do
  use GenServer

  def init(_), do: {:ok, nil}
  def handle_call(:ping, _from, state), do: {:reply, :pong, state}
end

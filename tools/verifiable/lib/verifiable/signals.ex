defmodule Verifiable.Signals do
  @moduledoc """
  Runs a shutdown function on SIGTERM, as kafkatest stops clients
  with a signal and waits for `shutdown_complete`.
  """
  @behaviour :gen_event

  def install(on_shutdown) do
    :persistent_term.put({__MODULE__, :on_shutdown}, on_shutdown)
    :ok = :gen_event.swap_handler(:erl_signal_server, {:erl_signal_handler, []}, {__MODULE__, []})
    :os.set_signal(:sigterm, :handle)
    :ok
  end

  @impl true
  def init(_), do: {:ok, nil}

  @impl true
  def handle_event(signal, state) when signal == :sigterm do
    spawn(fn -> :persistent_term.get({__MODULE__, :on_shutdown}).() end)
    {:ok, state}
  end

  def handle_event(_signal, state), do: {:ok, state}

  @impl true
  def handle_call(_request, state), do: {:ok, :ok, state}
end

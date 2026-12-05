defmodule OrderProcessor.RebalanceLogger do
  @moduledoc """
  Logs the partitions this node gets and gives up in each rebalance (the
  `rebalance_listener` of `subscribe/3`, Java's `ConsumerRebalanceListener`).
  """
  use GenServer

  require Logger

  def start_link(_opts), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @impl true
  def init(nil), do: {:ok, nil}

  @impl true
  def handle_info({:grada_rebalance, _member, event, partitions}, state) do
    partitions = Enum.map_join(partitions, " ", fn {_topic, p} -> p end)
    Logger.info("#{event}: #{partitions}")
    {:noreply, state}
  end
end

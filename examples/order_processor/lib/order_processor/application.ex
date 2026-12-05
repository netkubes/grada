defmodule OrderProcessor.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    children = [
      OrderProcessor.Ledger,
      OrderProcessor.RebalanceLogger,
      {OrderProcessor.Client,
       bootstrap_servers: [System.get_env("KAFKA_BOOTSTRAP", "localhost:9092")],
       group_id: OrderProcessor.Client.group_id()},
      # after the client: joins the group, and leaves it when stopped
      %{
        id: :group_member,
        start:
          {OrderProcessor, :start_member,
           [[auto_offset_reset: :earliest, rebalance_listener: OrderProcessor.RebalanceLogger]]}
      }
    ]

    Supervisor.start_link(children, strategy: :one_for_one, name: OrderProcessor.Supervisor)
  end
end

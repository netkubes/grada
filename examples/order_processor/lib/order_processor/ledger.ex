defmodule OrderProcessor.Ledger do
  @moduledoc """
  The orders this node processed, by id, and the total of each customer.
  An order seen again (after a rebalance) is not counted twice. A real
  service would keep this in its database, in the same transaction as the
  order's effects.
  """
  use GenServer

  @table __MODULE__

  def start_link(_opts), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @doc "Records an order: `:new`, or `:duplicate` if it was already recorded."
  def record(%{"id" => id, "customer" => customer, "amount" => amount}) do
    if :ets.insert_new(@table, {{:order, id}}) do
      :ets.update_counter(@table, {:total, customer}, amount, {{:total, customer}, 0})
      :new
    else
      :duplicate
    end
  end

  def processed?(id), do: :ets.member(@table, {:order, id})

  def count, do: :ets.select_count(@table, [{{{:order, :_}}, [], [true]}])

  def totals, do: Map.new(:ets.match(@table, {{:total, :"$1"}, :"$2"}), &List.to_tuple/1)

  @impl true
  def init(nil) do
    :ets.new(@table, [:named_table, :public, :set, write_concurrency: true])
    {:ok, nil}
  end
end

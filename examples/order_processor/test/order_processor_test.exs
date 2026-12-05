defmodule OrderProcessorTest do
  use ExUnit.Case

  @tag timeout: 120_000
  test "every order placed is processed once and committed" do
    orders = OrderProcessor.place_orders(500)

    assert eventually(fn -> Enum.all?(orders, &OrderProcessor.Ledger.processed?(&1.id)) end)

    # the group caught up: the offsets after those orders are committed
    assert eventually(fn ->
             {:ok, lag} = OrderProcessor.lag()
             map_size(lag) > 0 and Enum.all?(lag, fn {_, %{lag: lag}} -> lag == 0 end)
           end)

    # an order delivered again is not counted twice
    order = hd(orders)
    assert :duplicate = OrderProcessor.Ledger.record(JSON.decode!(JSON.encode!(order)))
  end

  # The member joins the group at start: the first assignment takes a moment
  defp eventually(fun, tries \\ 300) do
    cond do
      fun.() -> true
      tries == 0 -> false
      true -> Process.sleep(100) && eventually(fun, tries - 1)
    end
  end
end

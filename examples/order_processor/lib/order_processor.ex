defmodule OrderProcessor do
  @moduledoc """
  A service that processes the orders of the `orders` topic as a member of
  the `order-processor` consumer group: run it on several nodes and they
  share the partitions.
  """

  @topic "orders"

  def topic, do: @topic

  @doc """
  Starts this node's group member, once the topic exists. A child of
  `OrderProcessor.Application`.
  """
  def start_member(opts) do
    case OrderProcessor.Client.create_topic(@topic, num_partitions: 6) do
      :ok -> :ok
      {:error, :topic_already_exists} -> :ok
    end

    OrderProcessor.Client.subscribe([@topic], opts)
  end

  @doc """
  Places `count` random orders, with `send/4`: batched, without waiting for
  each acknowledgement. The customer is the key, so the orders of a
  customer stay in order, in one partition.
  """
  def place_orders(count) do
    for _ <- 1..count do
      order = %{
        id: Base.encode16(:crypto.strong_rand_bytes(8), case: :lower),
        customer: "customer-#{:rand.uniform(20)}",
        amount: :rand.uniform(10_000)
      }

      :ok = OrderProcessor.Client.send(@topic, JSON.encode!(order), key: order.customer)
      order
    end
  end

  @doc "How far behind the group is, per partition."
  def lag do
    Grada.Admin.list_consumer_group_lag(OrderProcessor.Client, OrderProcessor.Client.group_id())
  end
end

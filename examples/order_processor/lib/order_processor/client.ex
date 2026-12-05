defmodule OrderProcessor.Client do
  @moduledoc """
  The Kafka client. Records arrive a batch at a time (`handle_records/3`),
  and their offsets are committed after them (`after_poll/3`): if this node
  stops before a commit, the next owner of the partition gets those records
  again (at least once), and the ledger ignores the orders it already has.
  """
  use Grada

  require Logger

  @group_id "order-processor"

  def group_id, do: @group_id

  @impl true
  def handle_records(_topic, _partition, records) do
    for %Grada.ConsumerRecord{value: value} <- records do
      value |> JSON.decode!() |> OrderProcessor.Ledger.record()
    end

    :ok
  end

  # After the records of a fetch: commit the offset after them
  @impl true
  def after_poll(_topic, _partition, _next_offset), do: :commit

  @impl true
  def on_commit(topic, partition, offset, {:error, reason}),
    do: Logger.warning("commit of #{topic}:#{partition}@#{offset} failed: #{inspect(reason)}")

  def on_commit(_topic, _partition, _offset, :ok), do: :ok
end

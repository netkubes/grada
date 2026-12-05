defmodule Verifiable.Client do
  @moduledoc "Grada service used by the Verifiable tools."
  use Grada

  @impl true
  def handle_record(record), do: Verifiable.Consumer.handle_record(record)

  @impl true
  def after_poll(topic, partition, next_offset),
    do: Verifiable.Consumer.after_poll(topic, partition, next_offset)

  @impl true
  def on_commit(topic, partition, offset, result),
    do: Verifiable.Consumer.on_commit(topic, partition, offset, result)
end

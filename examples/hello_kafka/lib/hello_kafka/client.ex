defmodule HelloKafka.Client do
  @moduledoc """
  The Kafka client: its connections, producers and consumers. Records of
  the partitions it consumes arrive at `handle_record/1`.
  """
  use Grada

  require Logger

  @impl true
  def handle_record(%Grada.ConsumerRecord{} = record) do
    Logger.info(
      "#{record.topic}:#{record.partition}@#{record.offset} #{record.key}: #{record.value}"
    )

    HelloKafka.Inbox.add(record.value)
    :ok
  end
end

defmodule HelloKafka do
  @moduledoc """
  Sends greetings to the `greetings` topic. `HelloKafka.Client` consumes
  them back into `HelloKafka.Inbox`.
  """

  @topic "greetings"

  def topic, do: @topic

  @doc "Creates the topic, with 3 partitions."
  def create_topic do
    case HelloKafka.Client.create_topic(@topic, num_partitions: 3) do
      :ok -> :ok
      {:error, :topic_already_exists} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  @doc """
  Sends a greeting for `name` and waits for Kafka to acknowledge it.
  The name is the key: greetings for the same name go to the same partition.
  """
  def greet(name) do
    HelloKafka.Client.send_sync(@topic, "Hello, #{name}!", key: name)
  end
end

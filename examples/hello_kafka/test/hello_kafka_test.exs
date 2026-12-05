defmodule HelloKafkaTest do
  use ExUnit.Case

  setup_all do
    :ok = HelloKafka.create_topic()
  end

  test "a greeting is sent, consumed and fetched" do
    name = "test-#{System.unique_integer([:positive])}"
    greeting = "Hello, #{name}!"

    assert {:ok, %Grada.RecordMetadata{partition: partition, offset: offset}} =
             HelloKafka.greet(name)

    # the consumer of its partition puts it in the inbox
    assert eventually(fn -> greeting in HelloKafka.Inbox.all() end)

    assert {:ok, [{^offset, ^name, ^greeting, _} | _]} =
             HelloKafka.Client.fetch(HelloKafka.topic(), partition, offset)
  end

  # The consumers start with the next metadata refresh after the topic
  # exists (create_topic/3 refreshes it)
  defp eventually(fun, tries \\ 100) do
    cond do
      fun.() -> true
      tries == 0 -> false
      true -> Process.sleep(100) && eventually(fun, tries - 1)
    end
  end
end

defmodule HelloKafka.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    children = [
      HelloKafka.Inbox,
      {HelloKafka.Client,
       bootstrap_servers: [System.get_env("KAFKA_BOOTSTRAP", "localhost:9092")],
       # consume every partition of the topic, from its first record
       assign: [[topic: HelloKafka.topic(), start_at: :earliest]]}
    ]

    Supervisor.start_link(children, strategy: :one_for_one, name: HelloKafka.Supervisor)
  end
end

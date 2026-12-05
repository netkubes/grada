# Your First Grada App

In this tutorial you build `hello_kafka`, a small application that sends
greetings to a Kafka topic and consumes them back. On the way you start a
broker, define a client, create a topic, produce with `send_sync/4`,
consume with the `assign` config, and read a partition with `fetch/5`.

It takes about 15 minutes. The finished project is in
[`examples/hello_kafka`](https://github.com/netkubes/grada/tree/main/examples/hello_kafka).

You need Elixir 1.17 or later and Docker.

## 1. Start Kafka

The Grada repository has a
[Compose file](https://github.com/netkubes/grada/blob/main/examples/docker-compose.yml)
with one Kafka broker on `localhost:9092`. Download it and start it:

```bash
curl -O https://raw.githubusercontent.com/netkubes/grada/main/examples/docker-compose.yml
docker compose up -d --wait
```

(The tutorial uses Kafka 4.1; Grada is tested on 3.8 and 4.1. With another
address, set `KAFKA_BOOTSTRAP=host:port` when you run the app.)

## 2. Create the project

```bash
mix new hello_kafka --sup
cd hello_kafka
```

Add Grada to the dependencies in `mix.exs`:

```elixir
defp deps do
  [
    {:grada, "~> 0.2"}
  ]
end
```

and fetch it with `mix deps.get`.

## 3. Define the client

A client is a module that calls `use Grada`. It names one client of a
cluster, with its producers and consumers, and receives the records its
consumers read. Create `lib/hello_kafka/client.ex`:

```elixir
defmodule HelloKafka.Client do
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
```

`handle_record/1` is called for each record, in offset order within a
partition. Returning `:ok` means the record was processed.

The records go to an inbox, so you can look at them later. Create
`lib/hello_kafka/inbox.ex`:

```elixir
defmodule HelloKafka.Inbox do
  use Agent

  def start_link(_opts), do: Agent.start_link(fn -> [] end, name: __MODULE__)

  def add(greeting), do: Agent.update(__MODULE__, &[greeting | &1])

  def all, do: Agent.get(__MODULE__, &Enum.reverse/1)
end
```

## 4. Start it with the application

The client is a supervisor child, started with its config. In
`lib/hello_kafka/application.ex`:

```elixir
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
```

`bootstrap_servers` is where the client finds the cluster. `assign` lists
partitions to consume without a consumer group (Java's `assign()`): here
every partition of `greetings`, from the beginning. The
[Configuration Reference](../configuration-reference.md) has every other
option.

## 5. Send greetings

Create `lib/hello_kafka.ex`, the application's API:

```elixir
defmodule HelloKafka do
  @topic "greetings"

  def topic, do: @topic

  def create_topic do
    case HelloKafka.Client.create_topic(@topic, num_partitions: 3) do
      :ok -> :ok
      {:error, :topic_already_exists} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  def greet(name) do
    HelloKafka.Client.send_sync(@topic, "Hello, #{name}!", key: name)
  end
end
```

`use Grada` gave `HelloKafka.Client` the functions of `Grada` without their
first argument: `HelloKafka.Client.create_topic(topic, opts)` is
`Grada.create_topic(HelloKafka.Client, topic, opts)`.

Start the application in IEx and create the topic:

```elixir
$ iex -S mix
iex> HelloKafka.create_topic()
:ok
```

Until the topic exists, the client logs `Could not start consumer for
greetings: topic not found` at each metadata refresh; that stops once it is
created. The consumers of `assign` start with the next metadata, which
`create_topic/3` refreshes. Now send a greeting:

```elixir
iex> HelloKafka.greet("Ada")
{:ok, %Grada.RecordMetadata{topic: "greetings", partition: 0, offset: 0, timestamp: 1793199806195}}

[info] greetings:0@0 Ada: Hello, Ada!
```

`send_sync/4` returns once Kafka has the record, with where it went: its
partition and offset. The key (`"Ada"`) chose the partition, so every
greeting for Ada goes to the same one and keeps its order. A moment later
the consumer of that partition logged it.

Send a few more:

```elixir
iex> Enum.each(~w(Grace Alan Linus), &HelloKafka.greet/1)
:ok
iex> HelloKafka.Inbox.all()
["Hello, Ada!", "Hello, Grace!", "Hello, Alan!", "Hello, Linus!"]
```

The inbox may list them in another order: each partition is consumed in
order, but the three partitions are consumed at the same time.

`send_sync/4` waits for each record. To send many, `send/4` returns at
once and batches records together, which is much faster; see
[Producing](../producing.md).

## 6. Read a partition

`fetch/5` reads records of a partition from an offset, once, without a
consumer. Useful in tools and tests:

```elixir
iex> HelloKafka.Client.fetch("greetings", 0, 0)
{:ok,
 [
   {0, "Ada", "Hello, Ada!", %{attributes: 0, headers: [], timestamp: 1793199806195}},
   {1, "Alan", "Hello, Alan!", %{attributes: 0, headers: [], timestamp: 1793199811402}}
 ]}

iex> HelloKafka.Client.end_offsets("greetings")
{:ok, %{0 => 2, 1 => 1, 2 => 1}}
```

`end_offsets/3` gives the offset the next record of each partition will
get: here, with nothing deleted yet, how many records each has.

## 7. Restart

Stop IEx and start it again. The consumers start from the beginning again
(`start_at: :earliest`), so the inbox gets every greeting again. To
continue where it stopped, a consumer needs a consumer group that commits
its position: the next tutorial,
[A Consumer Group Service](consumer-group-service.md).

## What you learned

* A client module (`use Grada`) is a supervisor child with its config, and
  receives records in `handle_record/1`.
* `send_sync/4` sends a record and returns its partition and offset; the
  key chooses the partition.
* `assign` consumes partitions without a group; `fetch/5` reads them once.

To check the project, its test sends a greeting and waits for it in the
inbox:

```bash
mix test
```

# Testing Your App

How to test an application that uses Grada: its callbacks without Kafka,
its producing behind a boundary you can replace, and the whole flow against
a real broker.

## Callbacks are plain functions

The callbacks of a client module are functions of a record: test them by
calling them, without Kafka or processes.

```elixir
defmodule MyClientTest do
  use ExUnit.Case, async: true

  test "an order record is stored" do
    record = %Grada.ConsumerRecord{
      topic: "orders",
      partition: 0,
      offset: 42,
      key: "customer-1",
      value: ~s({"id": "o-1", "amount": 100})
    }

    assert :ok = MyClient.handle_record(record)
    assert MyApp.Orders.get("o-1")
  end

  test "commits after every fetch" do
    assert :commit = MyClient.after_poll("orders", 0, 43)
  end
end
```

Keep the work in your own modules (`MyApp.Orders.process/1`) and the
callbacks thin, and most tests do not even need records.

## Producing behind a boundary

Code that sends records is easier to test when it calls your module, not
Grada directly:

```elixir
defmodule MyApp.Events do
  @callback publish(topic :: String.t(), key :: String.t(), value :: binary) :: :ok | {:error, term}

  def publish(topic, key, value), do: impl().publish(topic, key, value)

  defp impl, do: Application.get_env(:my_app, :events, MyApp.Events.Kafka)
end

defmodule MyApp.Events.Kafka do
  @behaviour MyApp.Events

  @impl true
  def publish(topic, key, value) do
    with {:ok, _metadata} <- MyClient.send_sync(topic, value, key: key), do: :ok
  end
end
```

In unit tests, set `config :my_app, :events, MyApp.EventsMock` in
`config/test.exs`, with [Mox](https://hexdocs.pm/mox) (or a module that
sends the events to the test process), and assert on what was published.

## Against a real broker

The rest is best tested against Kafka: partitioning, offsets, commits and
rebalances. A broker in Docker starts in seconds; the repository's
`examples/docker-compose.yml` is one:

```bash
docker compose -f examples/docker-compose.yml up -d --wait
```

Tag those tests and leave them out of the default run:

```elixir
# test/test_helper.exs
ExUnit.start(exclude: [:kafka])
```

```bash
mix test --include kafka
```

### Start a client per test

```elixir
defmodule MyClientIntegrationTest do
  use ExUnit.Case

  @moduletag :kafka

  setup do
    start_supervised!(
      {MyClient,
       bootstrap_servers: ["localhost:9092"],
       # small waits: tests see records sooner
       linger_ms: 1,
       fetch_max_wait_ms: 100}
    )

    :ok
  end
end
```

If your application already starts the client, use it instead, or give
the test its own client module (another `use Grada` module) so both do not
clash.

### A topic per test

Topics left by other tests and runs hold records and committed offsets
that confuse assertions. Create a topic with a unique name:

```elixir
defp new_topic(partitions \\ 1) do
  topic = "test-#{System.unique_integer([:positive])}"
  :ok = MyClient.create_topic(topic, num_partitions: partitions)
  topic
end
```

`create_topic/3` waits (up to its `:metadata_wait`, 5 s) until every
partition has a leader that answers, so the topic can be used at once. Use a unique `group_id` per test too.

### Wait for what consumers do

Consumers run in their own processes. Have the callback tell the test, for
example through a registered process or `:persistent_term`, and wait with
`assert_receive`:

```elixir
# in the client module, only when a test asked for it
@impl true
def handle_record(record) do
  if pid = :persistent_term.get({__MODULE__, :test_pid}, nil), do: send(pid, {:record, record})
  MyApp.Orders.process(record.value)
end
```

```elixir
test "a sent record is consumed" do
  :persistent_term.put({MyClient, :test_pid}, self())
  topic = new_topic()
  {:ok, _pid} = Grada.Consumer.start(MyClient, topic, 0, start_at: :earliest)

  {:ok, _} = MyClient.send_sync(topic, "hello", key: "k")

  assert_receive {:record, %Grada.ConsumerRecord{value: "hello"}}, 10_000
end
```

Without a hook in the callback, wait for its effect instead: poll until
the order is in the database, with a deadline.

### Groups

Members join with `subscribe/3`. `rebalance_listener: self()` tells the
test when the assignment arrives, and `auto_offset_reset: :earliest` makes
a new group read what was sent before it joined:

```elixir
test "the group consumes and commits" do
  topic = new_topic(3)
  group = "test-group-#{System.unique_integer([:positive])}"

  {:ok, member} =
    MyClient.subscribe([topic],
      group_id: group,
      auto_offset_reset: :earliest,
      rebalance_listener: self()
    )

  assert_receive {:grada_rebalance, ^member, :partitions_assigned, [_, _, _]}, 30_000

  for i <- 1..10, do: {:ok, _} = MyClient.send_sync(topic, "#{i}", key: "#{i}")

  # committed by after_poll returning :commit (or by auto-commit within 5 s)
  assert eventually(fn ->
           {:ok, lag} = Grada.Admin.list_consumer_group_lag(MyClient, group)
           map_size(lag) == 3 and Enum.all?(lag, fn {_, %{lag: lag}} -> lag == 0 end)
         end)

  :ok = MyClient.unsubscribe(member)
end

defp eventually(fun, tries \\ 100) do
  cond do
    fun.() -> true
    tries == 0 -> false
    true -> Process.sleep(100) && eventually(fun, tries - 1)
  end
end
```

A broker started for tests should set
`KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0`, or every first join waits 3
seconds.

## In CI

Start the broker before the tests, as in a GitHub Actions job:

```yaml
- run: docker compose -f examples/docker-compose.yml up -d --wait
- run: mix test --include kafka
```

Grada's own CI does this for its integration tests and examples (see
[Test Suite](../testing/test-suite.md)).

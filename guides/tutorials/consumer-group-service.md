# A Consumer Group Service

In this tutorial you build `order_processor`, a service that processes the
orders of a topic as a member of a consumer group. You run it on two nodes
and watch them share the partitions, stop one and watch the other take
over, and see why no order is lost or counted twice.

It builds on [Your First Grada App](first-app.md). The finished project is
in [`examples/order_processor`](https://github.com/netkubes/grada/tree/main/examples/order_processor).

## Consumer groups in one paragraph

Members of a group (same `group_id`) subscribe to topics, and Kafka
assigns each partition to one member. When a member joins or leaves, the
group *rebalances*: partitions move between members. Members *commit* the
offset they processed up to, so the next owner of a partition continues
from there. A record processed but not committed yet is delivered again to
the next owner: delivery is *at least once*, and the processing must
tolerate a repeat.

## 1. The client

Start Kafka as in the first tutorial, create the project
(`mix new order_processor --sup`, with Grada in its deps; it uses Elixir
1.18's `JSON` module, or use `Jason` on 1.17), and define the client in
`lib/order_processor/client.ex`:

```elixir
defmodule OrderProcessor.Client do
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
```

Three callbacks this time:

* `handle_records/3` gets the records of a partition a batch at a time,
  like the records of a Java `poll()`. (Without it, `handle_record/1` gets
  them one by one.)
* `after_poll/3` runs after the records of each fetch. Returning `:commit`
  commits the offset after them at once, like Java's `commitSync()`.
  Committing here, once per fetch, is much cheaper than per record.
  (Without it, a member still commits its position every
  `auto_commit_interval_ms`, 5 seconds, and when it stops, as Java's
  `enable.auto.commit`; committing at once means fewer records delivered
  again after a crash.)
* `on_commit/4` tells how each commit went, automatic ones included.

Because the commit comes *after* the records are processed, a crash in
between means they are processed again by whoever gets the partition
next. That is at-least-once delivery.

## 2. Processing that tolerates repeats

The ledger records each order once, by its id, and keeps a total per
customer. In `lib/order_processor/ledger.ex`:

```elixir
defmodule OrderProcessor.Ledger do
  use GenServer

  @table __MODULE__

  def start_link(_opts), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  def record(%{"id" => id, "customer" => customer, "amount" => amount}) do
    if :ets.insert_new(@table, {{:order, id}}) do
      :ets.update_counter(@table, {:total, customer}, amount, {{:total, customer}, 0})
      :new
    else
      :duplicate
    end
  end

  def processed?(id), do: :ets.member(@table, {:order, id})

  def count, do: :ets.select_count(@table, [{{{:order, :_}}, [], [true]}])

  def totals, do: Map.new(:ets.match(@table, {{:total, :"$1"}, :"$2"}), &List.to_tuple/1)

  @impl true
  def init(nil) do
    :ets.new(@table, [:named_table, :public, :set, write_concurrency: true])
    {:ok, nil}
  end
end
```

An order delivered twice finds its id already there and is skipped. A real
service would do the same with its database: store the order id with the
order's effects, in one transaction, and ignore ids it has.

## 3. Joining the group

`subscribe/3` joins the group and starts a consumer for each partition the
member gets. The topic must exist first, so `lib/order_processor.ex`
creates it before subscribing:

```elixir
defmodule OrderProcessor do
  @topic "orders"

  def topic, do: @topic

  def start_member(opts) do
    case OrderProcessor.Client.create_topic(@topic, num_partitions: 6) do
      :ok -> :ok
      {:error, :topic_already_exists} -> :ok
    end

    OrderProcessor.Client.subscribe([@topic], opts)
  end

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

  def lag do
    Grada.Admin.list_consumer_group_lag(OrderProcessor.Client, OrderProcessor.Client.group_id())
  end
end
```

`place_orders/1` uses `send/4`, which batches records and returns without
waiting for Kafka: thousands of orders take milliseconds. The customer is
the key, so a customer's orders stay in one partition, in order.

The member is a supervisor child after the client, in
`lib/order_processor/application.ex`:

```elixir
children = [
  OrderProcessor.Ledger,
  OrderProcessor.RebalanceLogger,
  {OrderProcessor.Client,
   bootstrap_servers: [System.get_env("KAFKA_BOOTSTRAP", "localhost:9092")],
   group_id: OrderProcessor.Client.group_id()},
  # after the client: joins the group, and leaves it when stopped
  %{
    id: :group_member,
    start:
      {OrderProcessor, :start_member,
       [[auto_offset_reset: :earliest, rebalance_listener: OrderProcessor.RebalanceLogger]]}
  }
]
```

Two options of `subscribe/3`:

* `auto_offset_reset: :earliest`: a partition the group never committed
  starts at its first record (the default, `:latest`, would skip the
  orders placed before the group existed).
* `rebalance_listener`: a process that gets `{:grada_rebalance, member,
  :partitions_assigned | :partitions_revoked, partitions}` on each
  rebalance, Java's `ConsumerRebalanceListener`. Here it logs them:

```elixir
defmodule OrderProcessor.RebalanceLogger do
  use GenServer

  require Logger

  def start_link(_opts), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  @impl true
  def init(nil), do: {:ok, nil}

  @impl true
  def handle_info({:grada_rebalance, _member, event, partitions}, state) do
    partitions = Enum.map_join(partitions, " ", fn {_topic, p} -> p end)
    Logger.info("#{event}: #{partitions}")
    {:noreply, state}
  end
end
```

## 4. One node

Start the first node, named so you can start another later:

```text
$ iex --sname a -S mix
[info] partitions_assigned: 0 1 2 3 4 5
```

(Grada's own info lines, such as `Grada.Group.Consumer "order-processor"
generation=1 assignments=6`, are left out here.)

The only member gets the six partitions. Place some orders and look at the
ledger:

```elixir
iex(a@host)> OrderProcessor.place_orders(1000)
iex(a@host)> OrderProcessor.Ledger.count()
1000
iex(a@host)> OrderProcessor.Ledger.totals()
%{"customer-1" => 251920, "customer-2" => 263118, ...}
iex(a@host)> OrderProcessor.lag()
{:ok, %{{"orders", 0} => %{committed: 160, end_offset: 160, lag: 0}, ...}}
```

`lag/0` asks the brokers how far behind the group's committed offsets are:
0 everywhere, every order is processed and committed.

## 5. A second node

In another terminal, in the same directory:

```text
$ iex --sname b -S mix
[info] partitions_assigned: 3 4 5
```

and node `a` logs:

```text
[info] partitions_revoked: 0 1 2 3 4 5
[info] partitions_assigned: 0 1 2
```

The group rebalanced: each node has three partitions now (which half each
gets depends on their member ids). Node `b` started
its partitions at the offsets `a` committed, so it does not process their
orders again. Place orders from either node, and each processes those of
its partitions:

```elixir
iex(b@host)> OrderProcessor.place_orders(1000)
iex(b@host)> OrderProcessor.Ledger.count()
517
```

(Each node has its own ledger here, in memory: `b` counts only what it
processed. A shared database would count them all.)

## 6. A node stops

Stop node `b` with `System.stop()`. It leaves the group as its application
stops, and `a` takes its partitions back at once:

```text
[info] partitions_revoked: 0 1 2
[info] partitions_assigned: 0 1 2 3 4 5
```

`a` continues them from the offsets `b` committed. Orders `b` processed
after its last commit, if any, are delivered to `a` again, and the ledger
skips those it has. A node that crashes, or is halted (`Ctrl+C` twice),
does not leave: the group waits for its session to expire
(`session_timeout_ms`, 30 seconds) before moving its partitions.

## 7. What a node is doing

`status/1` shows the member and its partitions as this node sees them,
with each partition's position and lag:

```elixir
iex(a@host)> OrderProcessor.Client.status().consumers.partitions
[
  %{topic: "orders", partition: 0, position: 340, high_watermark: 340, lag: 0,
    last_committed: 340, group_id: "order-processor", generation_id: 3, ...},
  ...
]
```

and the brokers' view of the whole group:

```elixir
iex(a@host)> Grada.Admin.describe_consumer_groups(OrderProcessor.Client, ["order-processor"])
{:ok, %{"order-processor" => %{state: "Stable", members: [%{assignment: [...], ...}], ...}}}
```

See [Monitoring](../monitoring.md) for metrics and alerts.

## What you learned

* `subscribe/3` joins a consumer group; the group spreads the partitions
  over its members and moves them when members come and go.
* Returning `:commit` from `after_poll/3` commits after processing: at
  least once, so processing must tolerate repeats, for example by id.
* A member under a supervisor leaves the group when it stops; one that
  crashes is replaced after the session timeout.

The project's test places 500 orders and checks that each is processed
once and that the group's lag goes to 0. Stop the IEx nodes first: the test
joins the same group, and orders processed by another node never reach its
ledger.

```bash
mix test
```

[Offsets & Consumer Groups](../offsets-and-groups.md) goes further: committed offsets without a
group, assignors, cooperative rebalancing and static membership.

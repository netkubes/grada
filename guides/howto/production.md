# Running in Production

A checklist for a service that uses Grada: connecting securely,
supervising the client, shutting down without losing records, deploying
consumer groups, and watching it run.

## Connecting

* **Several bootstrap servers.** The client needs one to answer at start;
  list two or three, so one being down does not stop it:

  ```elixir
  bootstrap_servers: System.fetch_env!("KAFKA_BOOTSTRAP")
  ```

  (a comma-separated string works, as Java's `bootstrap.servers`)

* **TLS with verification.** `security_protocol: :ssl` (or `:sasl_ssl`)
  verifies the broker's certificate against the OS CA store by default.
  For a private CA, pass it in `socket_opts` (`cacertfile: "/etc/kafka/ca.pem"`):
  it replaces the OS store.
  Do not ship `ssl_verify: false`. See [TLS & Security](../tls.md).
* **Credentials from the environment**, read in `config/runtime.exs`, never
  in `config.exs` or the code:

  ```elixir
  config :my_app, MyClient,
    bootstrap_servers: System.fetch_env!("KAFKA_BOOTSTRAP"),
    security_protocol: :sasl_ssl,
    sasl_mechanism: "SCRAM-SHA-512",
    sasl_username: System.fetch_env!("KAFKA_USERNAME"),
    sasl_password: System.fetch_env!("KAFKA_PASSWORD")
  ```

  with `use Grada, otp_app: :my_app` in the client module. For OAUTHBEARER,
  `sasl_oauthbearer_token: {MyApp.Tokens, :fetch, []}` is called for each
  new connection, so tokens can rotate.
* **A `client_id` per service.** Brokers log it and apply quotas by it:
  `client_id: "billing"`.

## Supervising

Start the client before what uses it, and group members after the client:

```elixir
children = [
  MyApp.Repo,
  {MyClient, Application.fetch_env!(:my_app, MyClient)},
  %{id: :orders_member, start: {MyClient, :subscribe, [["orders"], [group_id: "billing"]]}},
  MyAppWeb.Endpoint
]
```

The client does not crash when Kafka is unreachable at start: it keeps
retrying its first metadata with backoff, and `send/4` returns an error
meanwhile. A member stopped by its supervisor leaves its group at once, so
the others take its partitions without waiting for its session timeout.

## Shutting down without losing records

Records queued with `send/4` and not acknowledged yet are in memory. Stop
the producers before the supervision tree goes down: `prep_stop/1` runs
before it, and `Grada.Producer.stop_all/1` pauses the producers and waits,
up to 30 seconds, until what they hold is sent:

```elixir
defmodule MyApp.Application do
  use Application

  @impl true
  def prep_stop(state) do
    # stop taking requests first (an endpoint, a queue), then:
    Grada.Producer.stop_all(MyClient)
    state
  end
end
```

Give the release enough time to stop: the shutdown timeout of the
deployment (Kubernetes' `terminationGracePeriodSeconds`, 30 s by default)
must cover it.

Group members commit their position when they stop (`enable_auto_commit`,
on by default), and every `auto_commit_interval_ms` before that, so
stopping them loses nothing: whoever takes their partitions continues from
the last commit, and processes again the records after it. Consumers of
the `assign` config commit only when a callback returns `:commit`.

## Consumer groups and deploys

* **Static membership for rolling deploys.** A member that restarts leaves
  and rejoins, and every restart rebalances the group. With
  `group_instance_id` (a stable name per instance: the pod name of a
  StatefulSet, a host name), a member that comes back within
  `session_timeout_ms` gets its partitions back with no rebalance:

  ```elixir
  MyClient.subscribe(["orders"],
    group_id: "billing",
    group_instance_id: System.fetch_env!("POD_NAME"),
    session_timeout_ms: 45_000
  )
  ```

  A static member does not leave when it stops: its partitions wait for
  it, up to the session timeout.
* **Cooperative rebalancing.** With `partition_assignment_strategy:
  ["cooperative-sticky"]` on every member, a rebalance only moves the
  partitions that change owner, and the others keep consuming. The
  default, `["range", "cooperative-sticky"]` as Java, uses range (the first
  one every member supports) and lets a group switch with two rolling
  restarts: first add cooperative-sticky everywhere, then remove range.
* **Partitions bound the members.** A group has at most as many busy
  members as its topics have partitions; plan partitions for the
  parallelism you will need, since adding them later moves keys to other
  partitions.
* **Slow processing.** A partition whose callback does not return for
  `max_poll_interval_ms` (5 minutes) makes its member rejoin the group.
  Raise it if a batch can legitimately take longer.

## Producer settings

The defaults are the safe ones, and the Java client's: `acks: :all` with
`enable_idempotence: true`, so an acknowledged record survives a broker
failure. A retry of the same epoch keeps its sequence numbers. An epoch
bump can append again a batch stored under the previous epoch. On the
topics, use
`replication.factor` 3 and `min.insync.replicas` 2: with `acks: :all`, a
record is then acknowledged once every in-sync replica has it, and refused
(`:not_enough_replicas`, retried) while fewer than two are in sync.

`delivery_timeout_ms` (2 minutes) is how long a record may wait for its
acknowledgement through leader elections and broker restarts; Kafka's
elections take about 10 seconds (see
[Fault Injection](../testing/fault-injection.md)).

## Memory

The client's memory is mostly two bounded buffers, plus what your
callbacks hold:

| | Bound | Default |
|---|---|---|
| Records not acknowledged yet | `buffer_memory` | 32 MB |
| Records fetched, not processed yet | `fetch_max_bytes` | 50 MB |

Size the container for both, plus the BEAM and your application. Lower them
for small containers; see [Performance Tuning](performance-tuning.md).

## Watching it

* **Metrics**: `Grada.Telemetry.metrics/0` to Prometheus or LiveDashboard,
  with `measure/1` from a `:telemetry_poller` ([Monitoring](../monitoring.md)).
  Alert on:
  * dropped batches: `grada_producer_batch_count{result="error"}` growing;
  * lag: `grada_consumer_fetch_lag` growing for minutes, or
    `Grada.Admin.list_consumer_group_lag/2` from outside the service;
  * failed connections: `grada_connection_connect_count{result="error"}`;
  * a full producer buffer: `grada_client_producer_buffered_bytes` close
    to `buffer_memory`.
* **Health checks**: `status/1` asks the client's own processes, without
  requests to the brokers, so it is cheap enough for a readiness probe:
  brokers with connections, no partition stuck `retrying`.

  ```elixir
  def ready? do
    status = MyClient.status()
    Enum.any?(status.brokers, fn {_id, broker} -> broker.connections != [] end) and
      Enum.all?(status.producers.partitions, &(Map.get(&1, :retrying, 0) == 0))
  end
  ```

* **Logs**: Grada logs retries and recoveries as warnings, and what it gave
  up on as errors.

## Several clusters

Each cluster is its own client module, with its own config:

```elixir
defmodule MyApp.Events do
  use Grada, otp_app: :my_app
end

defmodule MyApp.Audit do
  use Grada, otp_app: :my_app
end
```

Put `bootstrap_servers` in each module's config, not in `config :grada`,
which every client shares. See [Configuration](../configuration.md).

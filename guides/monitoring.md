# Monitoring

Grada gives three views of a running client, from the cheapest to the
most detailed:

1. **`:telemetry` events**, one per batch, request or delivery (never per
   record), for metrics and logs
2. **Gauges**: `Grada.Telemetry.measure/1`, read from shared counters, for
   a `:telemetry_poller`
3. **`status/1`**: what every producer, consumer, connection and group
   member of the client is doing now, for dashboards and health checks

None of them sends requests to the brokers. To ask the cluster (group lag,
log dirs, configs) use `Grada.Admin`; see
[Administration](administration.md).

## Events

Grada emits events for producer batches, retries and requests, consumer
deliveries and commits, group assignments, connections, requests of any
API, metadata refreshes and throttling. The
[Telemetry Reference](telemetry.md) lists each with its measurements and
metadata.

For example, to log every failed connection:

```elixir
defmodule MyClientLog do
  require Logger

  def attach,
    do: :telemetry.attach("grada-connect", [:grada, :connection, :connect], &__MODULE__.handle/4, nil)

  def handle(_event, %{duration: d}, %{broker: {host, port}, result: {:error, reason}}, _) do
    ms = System.convert_time_unit(d, :native, :millisecond)
    Logger.warning("Kafka #{host}:#{port} unreachable after #{ms} ms: #{inspect(reason)}")
  end

  def handle(_event, _measurements, _metadata, _config), do: :ok
end
```

A module function as handler, not an anonymous one: `:telemetry` calls it
faster and logs no "local function" notice.

## Metrics: Prometheus, LiveDashboard, StatsD

With the optional `:telemetry_metrics` dependency, `Grada.Telemetry.metrics/0`
returns `Telemetry.Metrics` definitions of those events, which any reporter
takes: counters of batches, records and bytes per topic, histograms of
request latency per API, lag per partition, connection counts per broker,
and the gauges of `measure/1`.

```elixir
# mix.exs
{:telemetry_metrics, "~> 1.0"},
{:telemetry_poller, "~> 1.0"},
{:telemetry_metrics_prometheus, "~> 1.1"}
```

```elixir
children = [
  {MyClient, bootstrap_servers: ["kafka:9092"]},
  {:telemetry_poller, measurements: [{Grada.Telemetry, :measure, [MyClient]}], period: 10_000},
  {TelemetryMetricsPrometheus, metrics: Grada.Telemetry.metrics()}
]
```

Prometheus then scrapes `/metrics` (port 9568 by default):

```text
grada_producer_batch_records{result="ok",service="MyClient",topic="orders"} 1250000
grada_consumer_fetch_lag{partition="3",service="MyClient",topic="orders"} 12
grada_connection_request_duration_bucket{api="produce",result="ok",service="MyClient",le="5"} 9312
grada_client_producer_buffered_bytes{service="MyClient"} 81920
```

With Phoenix, pass the same list to LiveDashboard:

```elixir
live_dashboard "/dashboard", metrics: {Grada.Telemetry, :metrics}
```

Tags are strings: `service` is the client module, `result` is `"ok"` or
`"error"`, `broker` is `"host:port"` and `api` the lowercase API name. Pick
or change metrics from the list as with any `Telemetry.Metrics` list (for
example, drop the per-partition lag with many partitions).

`lag` is the consumer's distance to the high watermark of its **last
delivery** (Java's `records-lag`): a consumer stuck in its callbacks gets no
new deliveries, so its lag stops changing. The group's lag as the brokers
see it is `Grada.Admin.list_consumer_group_lag/2`.

## Status

`MyClient.status()` (`Grada.status/1`) asks the client's own processes, at
once and with a 5 second limit each:

```elixir
%{
  service: MyClient,
  bootstrap_servers: ["kafka-1:9092"],
  paused: %{producers: false, consumers: false},
  brokers: %{
    1 => %{host: "kafka-1", port: 9092, connections: [:fetcher, :shared, {:sender, {0, -1}}]}
  },
  producers: %{
    buffer_memory: 33_554_432,
    buffered_bytes: 16_384,
    partitions: [
      %{topic: "orders", partition: 0, broker_id: 1, open_bytes: 120, ready: 0,
        in_flight: 1, retrying: 0, waiting: 0, producer_id: 7, next_sequence: 1042}
    ]
  },
  consumers: %{
    fetch_max_bytes: 52_428_800,
    buffered_bytes: 0,
    partitions: [
      %{topic: "orders", partition: 0, broker_id: 1, position: 1042, high_watermark: 1042,
        lag: 0, last_committed: 1042, group_id: "billing", generation_id: 3, paused: false}
    ]
  },
  groups: [
    %{group_id: "billing", topics: ["orders"], member_id: "grada-…", generation_id: 3,
      group_instance_id: nil, assignment: [{"orders", 0}]}
  ]
}
```

It works as a health check: a broker without connections, a partition with
batches `retrying`, producers `waiting` for buffer room, or a lag that keeps
growing all show there.

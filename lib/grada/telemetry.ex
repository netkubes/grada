# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Telemetry do
  @moduledoc """
  `:telemetry` events, one per request or batch (never per record), so
  attaching handlers costs little and not attaching them costs nothing more
  than a lookup per batch.

  Durations are in `:native` time units (`System.convert_time_unit/3`).
  Every event's metadata has `:service`; `result` is `:ok` or `{:error,
  reason}`.

  | Event | When |
  |---|---|
  | `[:grada, :producer, :batch]` | a batch acknowledged or dropped |
  | `[:grada, :producer, :retry]` | a partition producer starts a retry round |
  | `[:grada, :producer, :request]` | a Produce request answered or failed |
  | `[:grada, :consumer, :fetch]` | a partition consumer processed a Fetch response |
  | `[:grada, :consumer, :commit]` | an offset commit |
  | `[:grada, :group, :assigned]` | a group member got its assignment |
  | `[:grada, :connection, :connect]` | a connection opened or failed |
  | `[:grada, :connection, :close]` | a connection closed |
  | `[:grada, :connection, :request]` | a request of any API answered or timed out |
  | `[:grada, :metadata]` | a metadata refresh |
  | `[:grada, :throttle]` | a broker throttled the client (quotas) |
  | `[:grada, :client]` | the gauges of `measure/1` |

  Their measurements and metadata are in the
  [Telemetry Reference](telemetry.html).

  ## Gauges

  `measure/1` emits `[:grada, :client]`, for `:telemetry_poller`:

      {:telemetry_poller, measurements: [{Grada.Telemetry, :measure, [MyClient]}], period: 10_000}

  `Grada.status/1` has the same and more, per partition.

  ## Metrics

  With the optional `:telemetry_metrics` dependency, `metrics/0` lists
  `Telemetry.Metrics` definitions of these events for any reporter
  (Prometheus with `TelemetryMetricsPrometheus`, `Phoenix.LiveDashboard`,
  StatsD...):

      children = [
        {TelemetryMetricsPrometheus, metrics: Grada.Telemetry.metrics()},
        {:telemetry_poller, measurements: [{Grada.Telemetry, :measure, [MyClient]}], period: 10_000}
      ]

  Their tags are strings: `service` without `Elixir.`, `result` `"ok"` or
  `"error"`, `broker` `"host:port"`.

  ## Example

      :telemetry.attach("log-retries", [:grada, :producer, :retry], fn _event, m, meta, _ ->
        Logger.warning("retrying \#{m.batches} batches of \#{meta.topic}: \#{inspect(meta.error)}")
      end, nil)
  """

  @doc false
  def execute(event, measurements, metadata),
    do: :telemetry.execute([:grada | event], measurements, metadata)

  @doc """
  Emits `[:grada, :client]` with the client's gauges (see above), from its
  shared counters and process registry: no process is called.
  """
  @spec measure(Grada.service_id()) :: :ok
  def measure(service_id) do
    measurements = %{
      producer_buffered_bytes: :atomics.get(Grada.Config.producers(service_id), 2),
      consumer_buffered_bytes: :atomics.get(Grada.Config.consumers(service_id), 1),
      producers: length(Grada.Producer.get_all(service_id)),
      consumers: length(Grada.Consumer.get_all(service_id)),
      connections: Enum.count(Grada.Connection.get_all(), &(elem(&1, 0) == service_id))
    }

    execute([:client], measurements, %{service: service_id})
  end

  if Code.ensure_loaded?(Telemetry.Metrics) do
    # Qualified calls: an import would need the module even when it is missing
    alias Telemetry.Metrics

    # Prometheus histogram buckets, in milliseconds
    @buckets [1, 2, 5, 10, 25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000]

    @doc """
    `Telemetry.Metrics` definitions of Grada's events (needs the optional
    `:telemetry_metrics` dependency), durations in milliseconds.
    """
    @spec metrics() :: [Telemetry.Metrics.t()]
    def metrics() do
      ms = [unit: {:native, :millisecond}, reporter_options: [buckets: @buckets]]

      [
        # producer
        Metrics.counter("grada.producer.batch.count", tags(:service, :topic, :result)),
        Metrics.sum("grada.producer.batch.records", tags(:service, :topic, :result)),
        Metrics.sum("grada.producer.batch.bytes", tags(:service, :topic, :result)),
        Metrics.distribution(
          "grada.producer.batch.latency_ms",
          [reporter_options: [buckets: @buckets]] ++ tags(:service, :topic)
        ),
        Metrics.sum("grada.producer.retry.batches", tags(:service, :topic)),
        Metrics.distribution(
          "grada.producer.request.duration",
          ms ++ tags(:service, :broker_id, :result)
        ),
        # consumer
        Metrics.sum("grada.consumer.fetch.records", tags(:service, :topic)),
        Metrics.sum("grada.consumer.fetch.bytes", tags(:service, :topic)),
        Metrics.last_value("grada.consumer.fetch.lag", tags(:service, :topic, :partition)),
        Metrics.distribution(
          "grada.consumer.commit.duration",
          ms ++ tags(:service, :group_id, :result)
        ),
        Metrics.counter("grada.group.assigned.count", tags(:service, :group_id)),
        Metrics.last_value("grada.group.assigned.assigned", tags(:service, :group_id)),
        # connections and metadata
        Metrics.counter("grada.connection.connect.count", tags(:service, :broker, :result)),
        Metrics.counter("grada.connection.close.count", tags(:service, :broker)),
        Metrics.distribution(
          "grada.connection.request.duration",
          ms ++ tags(:service, :api, :result)
        ),
        Metrics.sum("grada.connection.request.response_bytes", tags(:service, :api)),
        Metrics.distribution("grada.metadata.duration", ms ++ tags(:service, :result)),
        Metrics.sum("grada.throttle.throttle_ms", tags(:service, :api)),
        # gauges (measure/1)
        Metrics.last_value("grada.client.producer_buffered_bytes", tags(:service)),
        Metrics.last_value("grada.client.consumer_buffered_bytes", tags(:service)),
        Metrics.last_value("grada.client.producers", tags(:service)),
        Metrics.last_value("grada.client.consumers", tags(:service)),
        Metrics.last_value("grada.client.connections", tags(:service))
      ]
    end

    defp tags(tag), do: [tags: [tag], tag_values: &tag_values/1]
    defp tags(t1, t2), do: [tags: [t1, t2], tag_values: &tag_values/1]
    defp tags(t1, t2, t3), do: [tags: [t1, t2, t3], tag_values: &tag_values/1]
  end

  @doc false
  # Metadata as tag strings
  def tag_values(metadata) do
    Map.new(metadata, fn
      {:service, service} -> {:service, service |> inspect() |> String.trim_leading("Elixir.")}
      {:result, :ok} -> {:result, "ok"}
      {:result, _error} -> {:result, "error"}
      {:broker, {host, port}} -> {:broker, "#{host}:#{port}"}
      {:api, api} -> {:api, api |> to_string() |> String.downcase()}
      other -> other
    end)
  end
end

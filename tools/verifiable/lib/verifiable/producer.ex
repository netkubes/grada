defmodule Verifiable.Producer do
  @moduledoc """
  Grada version of Kafka's `VerifiableProducer` (kafkatest).

  Sends `--max-messages` sequential values ("0", "1", … or "prefix.0", …) at
  up to `--throughput` messages/s and reports every ack as
  `producer_send_success` (with partition and offset) or
  `producer_send_error`.
  """

  alias Verifiable.{Config, Events}

  @switches [
    topic: :string,
    bootstrap_server: :string,
    broker_list: :string,
    max_messages: :integer,
    throughput: :integer,
    acks: :string,
    producer_config: :string,
    command_config: :string,
    value_prefix: :integer,
    repeating_keys: :integer,
    message_create_time: :integer
  ]


  def main(argv) do
    {opts, _rest, _invalid} = OptionParser.parse(normalize(argv), switches: @switches)
    topic = opts[:topic] || raise "missing --topic"
    max = Keyword.get(opts, :max_messages, -1)
    throughput = Keyword.get(opts, :throughput, -1)

    props = Config.properties(opts[:command_config] || opts[:producer_config])
    acks = Config.acks(opts[:acks] || Map.get(props, "acks", "-1"))
    options = Config.grada_options(props) |> Keyword.put(:acks, acks)

    # sent, acked, failed
    counters = :counters.new(3, [:atomics])
    started = System.monotonic_time(:millisecond)

    Verifiable.Signals.install(fn -> finish(counters, throughput, started, 0) end)

    :ok = Config.start_client(Config.servers(opts), options)
    :ok = Config.wait_topic(topic)
    Events.emit("startup_complete")

    # As Java's tool: send(record, callback), so a stuck partition does not
    # hold back the others. Callbacks arrive here as messages.
    sent =
      values(max, opts[:value_prefix], opts[:repeating_keys])
      |> throttle(throughput)
      |> Enum.reduce(0, fn record, sent ->
        send_one(topic, record, opts, counters)
        drain(counters, 0)
        sent + 1
      end)

    await(counters, sent)
    finish(counters, throughput, started, 0)
  end

  defp send_one(topic, {key, value}, opts, counters) do
    :counters.add(counters, 1, 1)
    send_opts = [key: key, callback: {self(), {:sent, topic, key, value}}]
    send_opts = if ts = opts[:message_create_time], do: [timestamp: ts] ++ send_opts, else: send_opts

    case Verifiable.Client.send(topic, value, send_opts) do
      :ok -> :ok
      {:error, error} -> emit_result({:sent, topic, key, value}, {:error, error}, counters)
    end
  end

  # Callbacks received so far (waiting up to `timeout` ms for one)
  defp drain(counters, timeout) do
    receive do
      {{:sent, _, _, _} = tag, result} ->
        emit_result(tag, result, counters)
        drain(counters, 0)
    after
      timeout -> :ok
    end
  end

  # Every sent record has a callback (success or error)
  defp await(counters, sent) do
    if :counters.get(counters, 2) + :counters.get(counters, 3) < sent do
      drain(counters, 100)
      await(counters, sent)
    end
  end

  # Java tools use `--producer.config`; OptionParser wants underscores
  defp normalize(argv), do: Enum.map(argv, &String.replace(&1, ~r/^--producer\.config$/, "--producer-config"))

  defp values(max, prefix, repeating_keys) do
    counter = if max < 0, do: Stream.iterate(0, &(&1 + 1)), else: 0..(max - 1)//1

    Stream.map(counter, fn i ->
      value = if prefix, do: "#{prefix}.#{i}", else: Integer.to_string(i)
      key = if repeating_keys, do: Integer.to_string(rem(i, repeating_keys)), else: nil
      {key, value}
    end)
  end

  # As Java's ThroughputThrottler: keep the average rate at `throughput`
  defp throttle(stream, throughput) when throughput <= 0, do: stream

  defp throttle(stream, throughput) do
    start = System.monotonic_time(:microsecond)

    stream
    |> Stream.with_index()
    |> Stream.map(fn {item, i} ->
      target = start + div(i * 1_000_000, throughput)
      wait = target - System.monotonic_time(:microsecond)
      if wait > 1_000, do: Process.sleep(div(wait, 1_000))
      item
    end)
  end

  defp emit_result({:sent, topic, key, value}, result, counters) do
    case result do
      {:ok, %Grada.RecordMetadata{partition: partition, offset: offset}} ->
        :counters.add(counters, 2, 1)

        Events.emit("producer_send_success", %{
          "key" => key,
          "value" => value,
          "topic" => topic,
          "partition" => partition,
          "offset" => if(offset == :unknown, do: -1, else: offset)
        })

      {:error, error} ->
        :counters.add(counters, 3, 1)

        Events.emit("producer_send_error", %{
          "exception" => "Grada.Error",
          "message" => inspect(error),
          "topic" => topic,
          "key" => key,
          "value" => value
        })
    end
  end

  defp finish(counters, throughput, started, status) do
    if :persistent_term.get({__MODULE__, :finished}, false) == false do
      :persistent_term.put({__MODULE__, :finished}, true)
      sent = :counters.get(counters, 1)
      acked = :counters.get(counters, 2)
      elapsed = max(System.monotonic_time(:millisecond) - started, 1)

      Events.emit("shutdown_complete")

      Events.emit("tool_data", %{
        "sent" => sent,
        "acked" => acked,
        "target_throughput" => throughput,
        "avg_throughput" => sent * 1000 / elapsed
      })

      System.halt(status)
    end
  end
end

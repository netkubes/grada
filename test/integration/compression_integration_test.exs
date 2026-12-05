defmodule Grada.IntegrationClient do
  use Grada
end

defmodule Grada.CompressionIntegrationTest do
  # Interop with the Java client shipped in the broker image, per codec.
  # Run with:
  #
  #     docker compose -f test/integration/docker-compose.yml up -d --wait
  #     mix test --only integration
  use ExUnit.Case, async: false

  @moduletag :integration
  @moduletag :capture_log
  @moduletag timeout: 300_000

  alias Grada.IntegrationClient, as: Client

  @compose Path.expand("docker-compose.yml", __DIR__)
  @servers ["localhost:19092"]
  @codecs [:gzip, :snappy, :lz4, :zstd]

  setup_all do
    start_supervised!({Client, bootstrap_servers: @servers})
    eventually(fn -> match?({:ok, _, _}, Client.update_metadata()) end)
    :ok
  end

  describe "Java producer -> Grada" do
    for codec <- @codecs do
      test "#{codec} with v2 record batches" do
        codec = unquote(codec)
        topic = new_topic(codec)
        expected = java_produce(topic, codec, 50)

        assert expected == grada_read(Client, topic, length(expected))
      end
    end

  end

  describe "Grada producer -> Java consumer" do
    for codec <- @codecs do
      test "#{codec} with v2 record batches" do
        codec = unquote(codec)
        topic = new_topic(codec)
        expected = grada_produce(Client, topic, codec, 20)

        assert expected == java_consume(topic, length(expected))
        assert expected == grada_read(Client, topic, length(expected))
      end
    end

    test "batched producer with compression_type and linger" do
      topic = new_topic(:batched)
      configure(Client, compression_type: :zstd, linger_ms: 50)

      try do
        expected = for i <- 1..200, do: {"k#{i}", "batched #{i}"}

        expected
        |> Task.async_stream(
          fn {k, v} -> {:ok, _} = Client.send_sync(topic, v, key: k, partition: 0) end,
          max_concurrency: 50
        )
        |> Stream.run()

        assert Enum.sort(expected) == Enum.sort(java_consume(topic, length(expected)))
      after
        configure(Client, [])
      end
    end
  end

  ## Helpers

  defp new_topic(codec) do
    topic = "grada-#{codec}-#{System.os_time(:millisecond)}-#{System.unique_integer([:positive])}"
    # create_topic refreshes Client's metadata
    :ok = Client.create_topic(topic, num_partitions: 1)
    assert {:ok, %{0 => 0}} = Client.end_offsets(topic)
    topic
  end

  defp java_produce(topic, codec, n) do
    expected = for i <- 1..n, do: {"k#{i}", "java #{codec} #{i}"}
    input = Enum.map_join(expected, "", fn {k, v} -> "#{k}:#{v}\n" end)

    kafka!(
      "printf '%s' #{shell_quote(input)} | /opt/kafka/bin/kafka-console-producer.sh " <>
        "--bootstrap-server localhost:9092 --topic #{topic} " <>
        "--producer-property compression.type=#{codec} --producer-property linger.ms=100 " <>
        "--property parse.key=true --property key.separator=:"
    )

    expected
  end

  defp java_consume(topic, n) do
    out =
      kafka!(
        "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 " <>
          "--topic #{topic} --from-beginning --max-messages #{n} --timeout-ms 30000 " <>
          "--property print.key=true --property key.separator=:"
      )

    for line <- String.split(out, "\n", trim: true), String.contains?(line, ":") do
      [k, v] = String.split(line, ":", parts: 2)
      {k, v}
    end
  end

  defp grada_produce(client, topic, codec, n) do
    expected = for i <- 1..n, do: {"k#{i}", "grada #{codec} #{i}"}

    # compression_type is per service; producers read it when they start,
    # and every test uses a new topic (so a new producer)
    configure(client, compression_type: codec)

    try do
      for {{k, v}, i} <- Enum.with_index(expected) do
        assert {:ok, %Grada.RecordMetadata{partition: 0, offset: ^i}} =
                 client.send_sync(topic, v, key: k, partition: 0)
      end
    after
      configure(client, [])
    end

    expected
  end

  defp grada_read(client, topic, n) do
    eventually(fn ->
      case Grada.fetch_all(client, topic, 0, 0) do
        msgs when is_list(msgs) and length(msgs) >= n -> true
        _ -> false
      end
    end)

    for {_offset, k, v, _meta} <- Grada.fetch_all(client, topic, 0, 0), do: {k, v}
  end

  defp configure(client, extra),
    do: Grada.Config.put_config(client, [bootstrap_servers: @servers] ++ extra)

  defp kafka!(cmd) do
    {out, status} =
      System.cmd("docker", ["compose", "-f", @compose, "exec", "-T", "kafka", "sh", "-c", cmd],
        stderr_to_stdout: true
      )

    assert status == 0, out
    out
  end

  defp shell_quote(s), do: "'" <> String.replace(s, "'", "'\\''") <> "'"

  defp eventually(fun, tries \\ 60) do
    cond do
      fun.() ->
        :ok

      tries == 0 ->
        flunk("condition not met")

      true ->
        Process.sleep(500)
        eventually(fun, tries - 1)
    end
  end
end

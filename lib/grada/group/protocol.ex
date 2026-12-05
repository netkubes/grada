# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Group.Protocol do
  @moduledoc """
  Classic Kafka **consumer** group protocol payloads.

  Encodes and decodes the opaque bytes embedded in JoinGroup member metadata
  (`ConsumerProtocolSubscription`) and SyncGroup assignments
  (`ConsumerProtocolAssignment`). Matches the shape brod uses for
  `protocol_type = "consumer"`.

  Used by `Grada.Group.Coordinator`; not typically called from applications.
  """

  # Kafka classic consumer group protocol payloads (embedded as opaque bytes
  # in JoinGroup / SyncGroup).

  @version 0

  @doc """
  Encode ConsumerProtocolSubscription for JoinGroup protocol metadata: v0,
  or v2 with the partitions this member owns and their generation
  (cooperative rebalancing, KIP-429).
  """
  def encode_subscription(topics, user_data \\ <<>>, owned \\ nil, generation \\ -1)
      when is_list(topics) do
    topics_bin =
      topics
      |> Enum.map(&kafka_string/1)
      |> then(&kafka_array/1)

    user = kafka_bytes(user_data || <<>>)

    case owned do
      nil ->
        <<@version::signed-integer-16, topics_bin::binary, user::binary>>

      owned ->
        <<2::signed-integer-16, topics_bin::binary, user::binary,
          encode_topic_partitions(owned)::binary, generation::signed-integer-32>>
    end
  end

  @doc """
  Decode ConsumerProtocolSubscription bytes from JoinGroup members (v0-v3,
  as Java sends them; fields of later versions are ignored):
  `%{version, topics, user_data, owned, generation}`, `owned` as
  `[{topic, [partition]}]`.
  """
  def decode_subscription(<<version::signed-integer-16, rest::binary>>) do
    {n, rest} = kafka_array_header(rest)
    {topics, rest} = decode_string_array(n, rest, [])
    {user_data, rest} = kafka_bytes_decode(rest)

    {owned, rest} =
      if version >= 1 and rest != <<>> do
        {pc, rest} = kafka_array_header(rest)
        decode_topic_partitions(pc, rest, [])
      else
        {[], rest}
      end

    generation =
      case {version >= 2, rest} do
        {true, <<g::signed-integer-32, _::binary>>} -> g
        _ -> -1
      end

    {:ok,
     %{
       version: version,
       topics: topics,
       user_data: user_data,
       owned: owned,
       generation: generation
     }}
  rescue
    _ -> {:error, :invalid_subscription}
  end

  def decode_subscription(_), do: {:error, :invalid_subscription}

  @doc """
  Encode ConsumerProtocolAssignment for SyncGroup member assignment.

  `topic_partitions` is a list of `{topic, [partition]}`.
  """
  def encode_assignment(topic_partitions, user_data \\ <<>>)
      when is_list(topic_partitions) do
    user = kafka_bytes(user_data || <<>>)

    <<@version::signed-integer-16, encode_topic_partitions(topic_partitions)::binary,
      user::binary>>
  end

  defp encode_topic_partitions(topic_partitions) do
    topic_partitions
    |> Enum.map(fn {topic, partitions} ->
      parts = partitions |> Enum.map(&<<&1::signed-integer-32>>) |> then(&kafka_array/1)
      <<kafka_string(topic)::binary, parts::binary>>
    end)
    |> then(&kafka_array/1)
  end

  @doc "Decode ConsumerProtocolAssignment bytes from SyncGroup response."
  def decode_assignment(<<version::signed-integer-16, rest::binary>>) do
    {n, rest} = kafka_array_header(rest)
    {topics, rest} = decode_topic_partitions(n, rest, [])
    {user_data, _later_versions} = kafka_bytes_decode(rest)

    {:ok,
     %{
       version: version,
       topic_partitions: topics,
       user_data: user_data
     }}
  rescue
    _ -> {:error, :invalid_assignment}
  end

  def decode_assignment(<<>>), do: {:ok, %{version: 0, topic_partitions: [], user_data: <<>>}}
  def decode_assignment(nil), do: {:ok, %{version: 0, topic_partitions: [], user_data: <<>>}}
  def decode_assignment(_), do: {:error, :invalid_assignment}

  # --- binary helpers (Kafka wire, not flexible versions) ---

  defp kafka_string(str) when is_binary(str) do
    <<byte_size(str)::signed-integer-16, str::binary>>
  end

  defp kafka_bytes(bin) when is_binary(bin) do
    <<byte_size(bin)::signed-integer-32, bin::binary>>
  end

  defp kafka_array(list) when is_list(list) do
    body = IO.iodata_to_binary(list)
    <<length(list)::signed-integer-32, body::binary>>
  end

  defp kafka_array_header(<<len::signed-integer-32, rest::binary>>), do: {len, rest}

  defp kafka_bytes_decode(<<-1::signed-integer-32, rest::binary>>), do: {nil, rest}

  defp kafka_bytes_decode(<<len::signed-integer-32, rest::binary>>) do
    <<bin::binary-size(^len), rest2::binary>> = rest
    {bin, rest2}
  end

  defp decode_string_array(0, rest, acc), do: {Enum.reverse(acc), rest}

  defp decode_string_array(n, <<len::signed-integer-16, rest::binary>>, acc) when n > 0 do
    <<str::binary-size(^len), rest2::binary>> = rest
    decode_string_array(n - 1, rest2, [str | acc])
  end

  defp decode_topic_partitions(0, rest, acc), do: {Enum.reverse(acc), rest}

  defp decode_topic_partitions(n, <<tlen::signed-integer-16, rest::binary>>, acc) when n > 0 do
    <<topic::binary-size(^tlen), rest2::binary>> = rest
    {pc, rest3} = kafka_array_header(rest2)
    {parts, rest4} = decode_int32_array(pc, rest3, [])
    decode_topic_partitions(n - 1, rest4, [{topic, parts} | acc])
  end

  defp decode_int32_array(0, rest, acc), do: {Enum.reverse(acc), rest}

  defp decode_int32_array(n, <<p::signed-integer-32, rest::binary>>, acc) when n > 0 do
    decode_int32_array(n - 1, rest, [p | acc])
  end
end

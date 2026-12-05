defmodule Grada.TestBatches do
  @moduledoc false
  # Record batches and Fetch responses for decoder tests. v2 batches are
  # built with the producer's own encoder; legacy magic-1 message sets (no
  # longer produced by Grada, but still found in old logs) are built here.
  import Grada.Requests

  # v2 record batch with base offset 0, as Grada.Producer sends it
  def v2(msgs, codec \\ :none) do
    [req_message(timestamp: first_ts) | _] = msgs

    records =
      for {req_message(key: k, value: v, timestamp: ts, headers: h), i} <- Enum.with_index(msgs) do
        {record, _size} = Grada.Encode.record(i, ts - first_ts, k, v, h)
        record
      end

    max_ts = msgs |> Enum.map(&req_message(&1, :timestamp)) |> Enum.max()

    Grada.Encode.record_batch(records, length(msgs), first_ts, max_ts, codec, nil, {-1, -1}, -1)
    |> IO.iodata_to_binary()
  end

  # Magic-1 message set: one message per record, or a compressed wrapper
  # holding them with relative offsets 0..n-1
  def legacy(msgs, :none) do
    for {msg, i} <- Enum.with_index(msgs), into: <<>>, do: message(req_message(msg, offset: i))
  end

  def legacy(msgs, codec) do
    inner = for {msg, i} <- Enum.with_index(msgs), into: <<>>, do: message(req_message(msg, offset: i))
    {:ok, value} = Grada.Compression.compress(codec, inner)
    max_ts = msgs |> Enum.map(&req_message(&1, :timestamp)) |> Enum.max()

    message(
      req_message(
        offset: length(msgs) - 1,
        attributes: Grada.Compression.codec_id(codec),
        key: nil,
        value: value,
        timestamp: max_ts
      )
    )
  end

  defp message(req_message(offset: offset, attributes: attrs, key: k, value: v, timestamp: ts)) do
    body = <<1::8, attrs::8, ts::signed-64, bytes(k)::binary, bytes(v)::binary>>
    crc = :erlang.crc32(body)
    <<offset::64, byte_size(body) + 4::32, crc::32, body::binary>>
  end

  defp bytes(nil), do: <<-1::signed-32>>
  defp bytes(bin), do: <<byte_size(bin)::32, bin::binary>>

  # Decoded Fetch v10 response for topic "t", partition 0
  def fetch(records) do
    partition =
      <<0::32, 0::16, 10::64, 10::64, 0::64, -1::32, byte_size(records)::32, records::binary>>

    resp = <<0::32, 0::16, 0::32, 1::32, 1::16, "t", 1::32, partition::binary>>
    %{"t" => %{0 => result}} = Grada.Decode.response(1, 10, resp)
    result
  end
end

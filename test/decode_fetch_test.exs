defmodule Grada.DecodeFetchTest do
  use ExUnit.Case, async: true

  @moduletag :capture_log

  import Bitwise
  import Grada.Requests

  alias Grada.Compression

  # Fetch v7+ responses are built by hand here (independent of Grada.Encode).
  # Legacy message sets can still be returned by v4+ fetches from old logs.

  @topic "t"

  describe "legacy message sets" do
    test "uncompressed magic 0 and magic 1" do
      set = [legacy(0, 5, 0, nil, "k0", "v0"), legacy(1, 6, 0, 1_000, nil, "v1")]

      %{messages: msgs, next_offset: 7} = fetch(7, set)
      assert [{5, "k0", "v0", nil}, {6, nil, "v1", 1_000}] == simple(msgs)
    end

    for codec <- [:gzip, :snappy, :lz4] do
      test "magic 1 #{codec} wrapper uses relative inner offsets" do
        codec = unquote(codec)
        inner = for i <- 0..2, into: <<>>, do: legacy(1, i, 0, 100 + i, "k#{i}", "v#{i}")
        {:ok, comp} = Compression.compress(codec, inner)
        # wrapper offset is the absolute offset of the last inner message
        wrapper = legacy(1, 42, Compression.codec_id(codec), 999, nil, comp)

        %{messages: msgs, next_offset: 43} = fetch(7, [wrapper])

        assert [{40, "k0", "v0", 100}, {41, "k1", "v1", 101}, {42, "k2", "v2", 102}] ==
                 simple(msgs)
      end
    end

    test "magic 1 wrapper with LogAppendTime stamps all inner messages" do
      inner = for i <- 0..1, into: <<>>, do: legacy(1, i, 0, 1, "k", "v#{i}")
      {:ok, comp} = Compression.compress(:gzip, inner)
      wrapper = legacy(1, 11, bor(1, 8), 777, nil, comp)

      %{messages: msgs} = fetch(7, [wrapper])
      assert [{10, _, "v0", 777}, {11, _, "v1", 777}] = simple(msgs)
    end

    test "magic 0 gzip wrapper uses absolute inner offsets" do
      inner = for i <- 7..8, into: <<>>, do: legacy(0, i, 0, nil, nil, "v#{i}")
      {:ok, comp} = Compression.compress(:gzip, inner)

      %{messages: msgs} = fetch(7, [legacy(0, 8, 1, nil, nil, comp)])
      assert [{7, nil, "v7", nil}, {8, nil, "v8", nil}] == simple(msgs)
    end

    test "magic 0 lz4 is rejected as unsupported" do
      {:ok, comp} = Compression.compress(:lz4, legacy(0, 0, 0, nil, nil, "v"))

      assert %{error: :unsupported_compression_type, messages: []} =
               fetch(7, [legacy(0, 0, 3, nil, nil, comp)])
    end
  end

  describe "v2 record batches" do
    for codec <- [:none, :gzip, :snappy, :lz4, :zstd] do
      test "#{codec}" do
        recs = for i <- 0..2, do: {i, "k#{i}", "v#{i}", [{"h", "#{i}"}]}
        batch = batch(100, recs, codec: unquote(codec), first_ts: 5_000)

        %{messages: msgs, next_offset: 103} = fetch(7, [batch])

        assert [{100, "k0", "v0", 5_000}, {101, "k1", "v1", 5_001}, {102, "k2", "v2", 5_002}] ==
                 simple(msgs)

        assert [req_message(headers: [{"h", "0"}]) | _] = msgs
      end
    end

    test "legacy and v2 entries in the same response" do
      set = [legacy(1, 0, 0, 1, "a", "1"), batch(1, [{0, "b", "2", []}], codec: :zstd)]
      %{messages: msgs} = fetch(7, set)
      assert [{0, "a", "1", 1}, {1, "b", "2", _}] = simple(msgs)
    end

    test "a consumer gets every entry as Grada.ConsumerRecord, legacy ones too" do
      {:ok, comp} = Compression.compress(:gzip, legacy(1, 0, 0, 7, "k1", "v1"))

      records =
        IO.iodata_to_binary([
          legacy(0, 0, 0, nil, "k0", "v0"),
          legacy(1, 1, 1, 999, nil, comp),
          batch(2, [{0, nil, "v2", [{"h", "x"}]}, {1, "k3", nil, []}], first_ts: 50)
        ])

      fold = fn msgs, acc -> {:cont, acc ++ msgs} end
      {:ok, msgs, 4} = Grada.Decode.fold_records(records, [], [], fold, {"orders", 3})

      assert [
               %Grada.ConsumerRecord{offset: 0, key: "k0", value: "v0", timestamp: nil},
               %Grada.ConsumerRecord{offset: 1, key: "k1", value: "v1", timestamp: 7},
               %Grada.ConsumerRecord{
                 offset: 2,
                 key: nil,
                 value: "v2",
                 headers: [{"h", "x"}],
                 timestamp: 50
               },
               %Grada.ConsumerRecord{offset: 3, key: "k3", value: nil, headers: []}
             ] = msgs

      assert Enum.all?(msgs, &match?(%Grada.ConsumerRecord{topic: "orders", partition: 3}, &1))
    end

    test "null keys, values and header values" do
      %{messages: [msg]} = fetch(7, [batch(0, [{0, nil, nil, [{"h", nil}]}])])
      assert req_message(key: nil, value: nil, headers: [{"h", nil}]) = msg
    end

    test "LogAppendTime uses max_timestamp for every record" do
      batch = batch(0, [{0, "k", "a", []}, {1, "k", "b", []}], log_append: 9_999, first_ts: 1)
      %{messages: msgs} = fetch(7, [batch])
      assert [{0, _, _, 9_999}, {1, _, _, 9_999}] = simple(msgs)
    end

    test "trailing partial entry is ignored" do
      full = batch(0, [{0, "k", "v", []}])
      partial = binary_part(batch(1, [{0, "k", "v", []}]), 0, 20)

      %{messages: [_], next_offset: 1} = fetch(7, [full, partial])
    end
  end

  describe "transactions" do
    test "control batches are skipped but advance next_offset" do
      set = [batch(0, [{0, "k", "v", []}], pid: 7, txn: true), control(1, 7, :commit)]
      %{messages: msgs, next_offset: 2} = fetch(7, set)
      assert [{0, "k", "v", _}] = simple(msgs)

      assert %{messages: [], next_offset: 2} = fetch(7, [control(1, 7, :commit)])
    end

    test "aborted transactions are filtered (read_committed)" do
      set = [
        batch(0, [{0, "k", "aborted", []}], pid: 7, txn: true),
        batch(1, [{0, "k", "kept", []}], pid: 8, txn: true),
        control(2, 7, :abort),
        control(3, 8, :commit),
        # same producer, new transaction after the abort marker
        batch(4, [{0, "k", "later", []}], pid: 7, txn: true)
      ]

      %{messages: msgs, next_offset: 5} = fetch(7, set, aborted: [{7, 0}])
      assert ["kept", "later"] == for(req_message(value: v) <- msgs, do: v)
    end
  end

  describe "errors" do
    test "undecodable batch with nothing before it is a partition error" do
      bad = batch(0, [{0, "k", "v", []}], codec: :gzip, corrupt: true)
      assert %{error: :invalid_message, messages: []} = fetch(7, [bad])
    end

    test "messages before an undecodable batch are kept" do
      good = batch(0, [{0, "k", "v", []}])
      bad = batch(1, [{0, "k", "v", []}], codec: :gzip, corrupt: true)

      result = fetch(7, [good, bad])
      refute Map.has_key?(result, :error)
      assert %{messages: [_], next_offset: 1} = result
    end

    test "broker error is reported" do
      assert %{error: :offset_out_of_range} = fetch(7, [], error: 1)
    end
  end

  ## Builders

  defp fetch(vsn, entries, opts \\ []) do
    records = IO.iodata_to_binary(entries)
    error = Keyword.get(opts, :error, 0)
    aborted = Keyword.get(opts, :aborted, [])

    aborted_bin = for {pid, first} <- aborted, into: <<>>, do: <<pid::64, first::64>>

    partition =
      <<0::32, error::16, 1_000::64, 1_000::64, 0::64, length(aborted)::32, aborted_bin::binary,
        byte_size(records)::32, records::binary>>

    topics = <<1::32, byte_size(@topic)::16, @topic::binary, 1::32, partition::binary>>

    resp = <<0::32, 0::16, 0::32, topics::binary>>

    %{@topic => %{0 => result}} = Grada.Decode.response(1, vsn, resp)
    result
  end

  defp legacy(magic, offset, attrs, ts, key, value) do
    ts_bin = if magic == 1, do: <<ts::64>>, else: <<>>
    body = <<magic::8, attrs::8, ts_bin::binary, bytes(key)::binary, bytes(value)::binary>>
    crc = :erlang.crc32(body)
    <<offset::64, byte_size(body) + 4::32, crc::32, body::binary>>
  end

  defp bytes(nil), do: <<-1::signed-32>>
  defp bytes(b), do: <<byte_size(b)::32, b::binary>>

  defp control(offset, pid, type) do
    type = if type == :abort, do: 0, else: 1

    batch(offset, [{0, <<0::16, type::16>>, <<0::16, 0::32>>, []}],
      pid: pid,
      txn: true,
      control: true
    )
  end

  defp batch(base_offset, recs, opts \\ []) do
    codec = Keyword.get(opts, :codec, :none)
    first_ts = Keyword.get(opts, :first_ts, 1_000)
    pid = Keyword.get(opts, :pid, -1)

    records =
      IO.iodata_to_binary(
        for {delta, key, value, headers} <- recs do
          hs =
            for {hk, hv} <- headers,
                do: [varint(byte_size(hk)), hk, vbytes(hv)]

          body = [
            <<0>>,
            varint(delta),
            varint(delta),
            vbytes(key),
            vbytes(value),
            varint(length(headers)),
            hs
          ]

          body = IO.iodata_to_binary(body)
          [varint(byte_size(body)), body]
        end
      )

    {:ok, records} = Compression.compress(codec, records)
    records = if opts[:corrupt], do: "garbage" <> records, else: records

    attrs =
      Compression.codec_id(codec)
      |> bor(if opts[:log_append], do: 8, else: 0)
      |> bor(if opts[:txn], do: 16, else: 0)
      |> bor(if opts[:control], do: 32, else: 0)

    last_delta = length(recs) - 1
    max_ts = Keyword.get(opts, :log_append, first_ts + last_delta)

    crc_body =
      <<attrs::16, last_delta::32, first_ts::64, max_ts::64, pid::signed-64, 0::16, -1::signed-32,
        length(recs)::32, records::binary>>

    body = <<0::32, 2::8, crc32cer(crc_body)::32, crc_body::binary>>
    <<base_offset::64, byte_size(body)::32, body::binary>>
  end

  defp vbytes(nil), do: varint(-1)
  defp vbytes(b), do: [varint(byte_size(b)), b]

  defp varint(i), do: uvarint(bxor(bsl(i, 1), bsr(i, 63)))
  defp uvarint(i) when i < 128, do: <<i>>
  defp uvarint(i), do: <<bor(band(i, 127), 128)>> <> uvarint(bsr(i, 7))

  defp simple(msgs) do
    for req_message(offset: o, key: k, value: v, timestamp: ts) <- msgs, do: {o, k, v, ts}
  end
end

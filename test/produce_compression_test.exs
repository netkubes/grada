defmodule Grada.ProduceCompressionTest do
  use ExUnit.Case, async: true

  import Grada.Requests
  alias Grada.TestBatches

  @msgs [
    req_message(key: "k0", value: "v0", timestamp: 1_000, headers: [{"h", "0"}]),
    req_message(key: nil, value: :binary.copy("v1", 1_000), timestamp: 1_005),
    req_message(key: "k2", value: nil, timestamp: 1_002)
  ]

  describe "v2 record batch" do
    for codec <- [:none, :gzip, :snappy, :lz4, :zstd] do
      test "#{codec} round trips through the fetch decoder" do
        records = TestBatches.v2(@msgs, unquote(codec))

        assert <<_::64, _::32, _::32, 2::8, _::32, attrs::16, _::binary>> = records
        assert Bitwise.band(attrs, 7) == Grada.Compression.codec_id(unquote(codec))

        %{messages: msgs, next_offset: 3} = TestBatches.fetch(records)
        assert simple(msgs) == simple(@msgs)
        assert [req_message(offset: 0, headers: [{"h", "0"}]) | _] = msgs
      end
    end

    test "max_timestamp is the largest record timestamp" do
      records = TestBatches.v2(@msgs)
      <<_::64, _::32, _::32, 2::8, _::32, _::16, _::32, first::64, max::64, _::binary>> = records
      assert {first, max} == {1_000, 1_005}
    end
  end

  describe "legacy message set (magic 1) in a fetch" do
    for codec <- [:none, :gzip, :snappy, :lz4] do
      test "#{codec} is decoded" do
        %{messages: msgs, next_offset: 3} = TestBatches.fetch(TestBatches.legacy(@msgs, unquote(codec)))
        assert simple(msgs) == simple(@msgs)
      end
    end
  end

  describe "validate_compression/1" do
    test "accepts available codecs" do
      for codec <- [:none, :gzip, :snappy, :lz4, :zstd] do
        assert :ok = Grada.Config.validate_compression(%{compression_type: codec})
      end

      assert :ok = Grada.Config.validate_compression(%{})
    end

    test "accepts levels in each codec's range, or nil" do
      config = %{compression_gzip_level: 9, compression_lz4_level: 12, compression_zstd_level: 1}
      assert :ok = Grada.Config.validate_compression(config)
      assert :ok = Grada.Config.validate_compression(%{compression_zstd_level: nil})
    end

    test "rejects levels out of range" do
      for {key, level} <- [compression_gzip_level: 10, compression_lz4_level: -1] ++
                            [compression_zstd_level: 0, compression_zstd_level: "3"] do
        assert_raise ArgumentError, ~r/invalid #{key}/, fn ->
          Grada.Config.validate_compression(%{key => level})
        end
      end
    end

    test "rejects unknown codecs" do
      assert_raise ArgumentError, ~r/invalid compression_type/, fn ->
        Grada.Config.validate_compression(%{compression_type: :brotli})
      end
    end
  end

  defp simple(msgs) do
    for req_message(key: k, value: v, timestamp: ts) <- msgs, do: {k, v, ts}
  end
end

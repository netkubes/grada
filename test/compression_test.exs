defmodule Grada.CompressionTest do
  use ExUnit.Case, async: true

  doctest Grada.Compression

  alias Grada.Compression

  @payloads [
    "",
    "hello",
    :binary.copy("kafka ", 10_000),
    :crypto.strong_rand_bytes(100_000)
  ]

  describe "codec ids" do
    test "round trip" do
      for codec <- [:none | Compression.codecs()] do
        assert Compression.codec_name(Compression.codec_id(codec)) == codec
      end

      assert Compression.codec_name(7) == {:unknown, 7}
    end
  end

  describe "availability" do
    test "all codecs are available in the test env" do
      for codec <- Compression.codecs(), do: assert(Compression.available?(codec))
    end

    test "unknown codec is not available" do
      refute Compression.available?(:brotli)
      assert {:error, {:codec_unavailable, :brotli}} = Compression.compress(:brotli, "x")
    end

    test "unknown codec id fails to decompress" do
      assert {:error, {:unknown_codec, 6}} = Compression.decompress(6, "x")
    end
  end

  describe "round trip" do
    for codec <- [:none, :gzip, :snappy, :lz4, :zstd] do
      test "#{codec}" do
        codec = unquote(codec)

        for data <- @payloads do
          assert {:ok, comp} = Compression.compress(codec, data)
          assert {:ok, ^data} = Compression.decompress(Compression.codec_id(codec), comp)
        end
      end
    end

    test "accepts iodata and levels" do
      for {codec, level} <- [gzip: 9, lz4: 9, zstd: 19] do
        assert {:ok, comp} = Compression.compress(codec, ["ab", ["c" | "d"]], level: level)
        assert {:ok, "abcd"} = Compression.decompress(codec, comp)
      end
    end
  end

  describe "snappy" do
    test "writes xerial framing with 32 KiB blocks" do
      data = :binary.copy("x", 70_000)
      {:ok, comp} = Compression.compress(:snappy, data)
      assert <<130, "SNAPPY", 0, 1::32, 1::32, rest::binary>> = comp
      assert length(chunks(rest)) == 3
    end

    test "reads raw (unframed) snappy" do
      {:ok, raw} = :snappyer.compress("raw snappy block")
      assert {:ok, "raw snappy block"} = Compression.decompress(2, raw)
    end

    test "truncated xerial chunk is an error" do
      {:ok, comp} = Compression.compress(:snappy, "hello world")
      truncated = binary_part(comp, 0, byte_size(comp) - 2)
      assert {:error, {:corrupt, :snappy, _}} = Compression.decompress(2, truncated)
    end
  end

  describe "lz4" do
    test "uses independent 64 KiB blocks" do
      {:ok, comp} = Compression.compress(:lz4, "hello")
      assert {:frame_info, 4, 1, 0, 0, _, 0, 0} = :lz4b_frame.read_frame_info(comp)
    end
  end

  describe "zstd" do
    test "reads frames without content size (as the Java client writes them)" do
      data = :binary.copy("zstd ", 50_000)
      ctx = :ezstd.create_compression_context(64 * 1024)
      frame = IO.iodata_to_binary(:ezstd.compress_streaming_end(ctx, data))
      assert {:ok, ^data} = Compression.decompress(4, frame)
    end

    test "rejects empty, truncated, and corrupt zstd frames" do
      assert {:error, {:corrupt, :zstd, _}} = Compression.decompress(:zstd, <<>>)

      {:ok, normal} = Compression.compress(:zstd, :binary.copy("kafka ", 5_000))
      trunc_normal = binary_part(normal, 0, byte_size(normal) - 1)
      assert {:error, {:corrupt, :zstd, _}} = Compression.decompress(:zstd, trunc_normal)

      ctx = :ezstd.create_compression_context(64 * 1024)
      stream = IO.iodata_to_binary(:ezstd.compress_streaming_end(ctx, :binary.copy("zstd ", 50_000)))
      trunc_stream = binary_part(stream, 0, byte_size(stream) - 1)
      assert {:error, {:corrupt, :zstd, _}} = Compression.decompress(:zstd, trunc_stream)

      half_stream = binary_part(stream, 0, div(byte_size(stream), 2))
      assert {:error, {:corrupt, :zstd, _}} = Compression.decompress(:zstd, half_stream)
    end

    test "reads concatenated valid zstd frames" do
      {:ok, a} = Compression.compress(:zstd, "hello ")
      {:ok, b} = Compression.compress(:zstd, "world")
      assert {:ok, "hello world"} = Compression.decompress(:zstd, a <> b)
    end
  end

  describe "corrupt input" do
    test "returns errors, never raises" do
      for id <- 1..4 do
        assert {:error, {:corrupt, _, _}} = Compression.decompress(id, "not compressed data")
      end
    end
  end

  defp chunks(<<>>), do: []
  defp chunks(<<len::32, c::binary-size(len), rest::binary>>), do: [c | chunks(rest)]
end

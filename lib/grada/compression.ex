# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Compression do
  @moduledoc """
  Compression codecs for Kafka message sets and record batches.

  | Codec     | id | Implementation                      |
  |-----------|----|-------------------------------------|
  | `:gzip`   | 1  | OTP `:zlib` (always available)      |
  | `:snappy` | 2  | optional `snappyer` NIF             |
  | `:lz4`    | 3  | optional `lz4b` NIF (LZ4 frame, GPL-3.0) |
  | `:zstd`   | 4  | optional `ezstd` NIF                |

  Snappy data is written with xerial framing (as the Java client does) and read
  either framed or raw. LZ4 frames use independent 64 KiB blocks without content
  size, which the Java `KafkaLZ4BlockInputStream` accepts.

  Grada uses the codec of `compression_type` to write batches, and reads
  any codec whose dependency is loaded. Availability is detected once, at
  application start.

  ## Examples

      iex> Grada.Compression.available?(:gzip)
      true
      iex> Grada.Compression.dependency(:zstd)
      :ezstd

  See the [Compression](compression.html) guide.
  """

  # The codecs are optional dependencies: an application without them
  # compiles Grada without warnings
  @compile {:no_warn_undefined, [:snappyer, :lz4b_frame, :ezstd]}

  @typedoc "A `compression_type`."
  @type codec :: :none | :gzip | :snappy | :lz4 | :zstd

  @codecs [:gzip, :snappy, :lz4, :zstd]

  # xerial snappy-java framing
  @xerial_magic <<130, "SNAPPY", 0>>
  @xerial_block 32 * 1024

  # lz4b #compress_options{frameinfo = #frame_info{}}: 64 KiB independent blocks,
  # no content checksum, no content size, no block checksum
  @lz4_max64kb 4
  @lz4_block_independent 1

  # Wire id (attribute bits 0-2) for a codec
  @doc false
  @spec codec_id(codec) :: 0..4
  def codec_id(:none), do: 0
  def codec_id(:gzip), do: 1
  def codec_id(:snappy), do: 2
  def codec_id(:lz4), do: 3
  def codec_id(:zstd), do: 4

  # Codec for a wire id
  @doc false
  @spec codec_name(integer) :: codec | {:unknown, integer}
  def codec_name(0), do: :none
  def codec_name(1), do: :gzip
  def codec_name(2), do: :snappy
  def codec_name(3), do: :lz4
  def codec_name(4), do: :zstd
  def codec_name(id), do: {:unknown, id}

  @doc """
  Codecs supported by Grada besides `:none`, available or not.

  ## Examples

      iex> Grada.Compression.codecs()
      [:gzip, :snappy, :lz4, :zstd]
  """
  @spec codecs() :: [codec]
  def codecs(), do: @codecs

  # Detects available codecs and stores the result in :persistent_term;
  # called by Grada.Application.start/2
  @doc false
  @spec detect() :: :ok
  def detect() do
    for codec <- @codecs do
      :persistent_term.put({__MODULE__, codec}, loaded?(codec))
    end

    :ok
  end

  @doc """
  Whether a codec can be used: `:none` and `:gzip` always, the others when
  their optional dependency (`dependency/1`) is loaded.

  ## Examples

      iex> Grada.Compression.available?(:none)
      true
      iex> Grada.Compression.available?(:brotli)
      false
  """
  @spec available?(codec) :: boolean
  def available?(:none), do: true

  def available?(codec) when codec in @codecs,
    do: :persistent_term.get({__MODULE__, codec}, false)

  def available?(_codec), do: false

  @doc """
  The optional dependency to add to `mix.exs` for a codec, `nil` when it
  needs none.

  ## Examples

      iex> Grada.Compression.dependency(:lz4)
      :lz4b
      iex> Grada.Compression.dependency(:gzip)
      nil
  """
  @spec dependency(codec) :: atom | nil
  def dependency(:snappy), do: :snappyer
  def dependency(:lz4), do: :lz4b
  def dependency(:zstd), do: :ezstd
  def dependency(_codec), do: nil

  defp loaded?(:gzip), do: true
  defp loaded?(:snappy), do: nif_loaded?(:snappyer, :compress, 1)
  defp loaded?(:lz4), do: nif_loaded?(:lz4b_frame, :compress, 2)
  defp loaded?(:zstd), do: nif_loaded?(:ezstd, :compress, 2)

  defp nif_loaded?(mod, fun, arity) do
    Code.ensure_loaded?(mod) and function_exported?(mod, fun, arity) and nif_works?(mod)
  end

  # Modules load even when the .so is missing; the first call would then fail
  defp nif_works?(:snappyer), do: match?({:ok, _}, safe(fn -> :snappyer.compress("x") end))
  defp nif_works?(:lz4b_frame), do: match?({:ok, _}, safe(fn -> :lz4b_frame.compress("x") end))
  defp nif_works?(:ezstd), do: is_binary(safe(fn -> :ezstd.compress("x", 1) end))

  defp safe(fun) do
    fun.()
  rescue
    e -> {:error, e}
  catch
    c, e -> {:error, {c, e}}
  end

  @doc """
  Compresses `data` with `codec`.

  Options:

  * `:level` — compression level (gzip 0-9, lz4 0-12, zstd 1-22); codec default if omitted

  Returns `{:error, {:codec_unavailable, codec}}` without its dependency.
  It never raises.

  ## Examples

      iex> {:ok, packed} = Grada.Compression.compress(:gzip, "hello hello hello", level: 9)
      iex> Grada.Compression.decompress(:gzip, packed)
      {:ok, "hello hello hello"}
  """
  @spec compress(codec, iodata, keyword) :: {:ok, binary} | {:error, term}
  def compress(codec, data, opts \\ [])

  def compress(:none, data, _opts), do: {:ok, IO.iodata_to_binary(data)}

  def compress(codec, data, opts) do
    case available?(codec) do
      true ->
        case safe(fn -> do_compress(codec, IO.iodata_to_binary(data), opts[:level]) end) do
          {:ok, bin} when is_binary(bin) -> {:ok, bin}
          {:error, reason} -> {:error, {:compress_failed, codec, reason}}
          other -> {:error, {:compress_failed, codec, other}}
        end

      false ->
        {:error, {:codec_unavailable, codec}}
    end
  end

  defp do_compress(:gzip, bin, nil), do: {:ok, :zlib.gzip(bin)}

  defp do_compress(:gzip, bin, level) do
    z = :zlib.open()

    try do
      # 16 + 15 window bits -> gzip wrapper
      :ok = :zlib.deflateInit(z, level, :deflated, 31, 8, :default)
      out = :zlib.deflate(z, bin, :finish)
      :ok = :zlib.deflateEnd(z)
      {:ok, IO.iodata_to_binary(out)}
    after
      :zlib.close(z)
    end
  end

  defp do_compress(:snappy, bin, _level), do: xerial_compress(bin)

  defp do_compress(:lz4, bin, level) do
    frame_info = {:frame_info, @lz4_max64kb, @lz4_block_independent, 0, 0, 0, 0, 0}
    opts = {:compress_options, frame_info, level || 0, 0, 0, 0, 0}
    :lz4b_frame.compress(bin, opts)
  end

  defp do_compress(:zstd, bin, level) do
    case :ezstd.compress(bin, level || 3) do
      out when is_binary(out) -> {:ok, out}
      error -> error
    end
  end

  @doc """
  Decompresses `data` written with a codec, given as an atom or as its
  wire id (the attribute bits of a batch). See `compress/3`.
  """
  @spec decompress(integer | codec, binary) :: {:ok, binary} | {:error, term}
  def decompress(codec_id, data) when is_integer(codec_id),
    do: decompress(codec_name(codec_id), data)

  def decompress(:none, data), do: {:ok, data}

  def decompress({:unknown, id}, _data), do: {:error, {:unknown_codec, id}}

  def decompress(codec, data) do
    case available?(codec) do
      true ->
        case safe(fn -> do_decompress(codec, data) end) do
          {:ok, bin} when is_binary(bin) -> {:ok, bin}
          {:error, reason} -> {:error, {:corrupt, codec, reason}}
          other -> {:error, {:corrupt, codec, other}}
        end

      false ->
        {:error, {:codec_unavailable, codec}}
    end
  end

  defp do_decompress(:gzip, bin), do: {:ok, :zlib.gunzip(bin)}

  defp do_decompress(:snappy, @xerial_magic <> <<_ver::32, _compat::32, rest::binary>>),
    do: xerial_decompress(rest, [])

  defp do_decompress(:snappy, bin), do: :snappyer.decompress(bin)

  defp do_decompress(:lz4, bin), do: :lz4b_frame.decompress(bin)

  defp do_decompress(:zstd, bin) do
    case :ezstd.decompress(bin) do
      out when is_binary(out) -> {:ok, out}
      _error -> zstd_stream_decompress(bin)
    end
  end

  # Fallback for frames ezstd:decompress/1 cannot size up front
  defp zstd_stream_decompress(bin) do
    ctx = :ezstd.create_decompression_context(128 * 1024)

    case :ezstd.decompress_streaming(ctx, bin) do
      {:error, _} = error -> error
      out -> {:ok, IO.iodata_to_binary(out)}
    end
  end

  defp xerial_compress(bin) do
    chunks = xerial_chunks(bin, [])

    case Enum.find(chunks, &match?({:error, _}, &1)) do
      nil ->
        body = for {:ok, c} <- chunks, do: [<<byte_size(c)::32>>, c]
        {:ok, IO.iodata_to_binary([@xerial_magic, <<1::32, 1::32>> | body])}

      error ->
        error
    end
  end

  defp xerial_chunks(<<>>, acc), do: Enum.reverse(acc)

  defp xerial_chunks(<<block::binary-size(@xerial_block), rest::binary>>, acc),
    do: xerial_chunks(rest, [:snappyer.compress(block) | acc])

  defp xerial_chunks(block, acc), do: Enum.reverse([:snappyer.compress(block) | acc])

  defp xerial_decompress(<<>>, acc), do: {:ok, IO.iodata_to_binary(Enum.reverse(acc))}

  defp xerial_decompress(<<len::32, chunk::binary-size(len), rest::binary>>, acc) do
    case :snappyer.decompress(chunk) do
      {:ok, out} -> xerial_decompress(rest, [out | acc])
      error -> error
    end
  end

  defp xerial_decompress(_truncated, _acc), do: {:error, :truncated_xerial_chunk}
end

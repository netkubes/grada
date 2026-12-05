defmodule Grada.PropertyTest do
  # Property-style tests with seeded :rand generators (no stream_data dep)
  use ExUnit.Case, async: true

  @moduletag :capture_log

  import Bitwise
  import Grada.Requests

  alias Grada.Compression
  alias Grada.TestBatches

  @runs 200

  setup do
    seed = :erlang.phash2(make_ref())
    :rand.seed(:exsss, {seed, seed, seed})
    %{seed: seed}
  end

  describe "produce encode -> fetch decode" do
    test "random batches round trip for every codec", %{seed: seed} do
      for run <- 1..@runs do
        codec = Enum.random([:none, :gzip, :snappy, :lz4, :zstd])
        msgs = random_messages()

        records = TestBatches.v2(msgs, codec)
        %{messages: decoded, next_offset: next} = TestBatches.fetch(records)

        expected = for {m, i} <- Enum.with_index(msgs), do: simple(m, i)
        got = for {d, _} <- Enum.with_index(decoded), do: simple(d, nil)

        assert got == expected, "seed=#{seed} run=#{run} codec=#{codec}"
        assert next == length(msgs)
      end
    end

    test "legacy magic-1 batches round trip (compressed and not)", %{seed: seed} do
      for run <- 1..@runs do
        codec = Enum.random([:none, :gzip, :snappy, :lz4])
        msgs = random_messages() |> Enum.map(&req_message(&1, headers: []))

        %{messages: decoded} = TestBatches.fetch(TestBatches.legacy(msgs, codec))
        got = for d <- decoded, do: {req_message(d, :key), req_message(d, :value)}
        expected = for m <- msgs, do: {req_message(m, :key), req_message(m, :value)}
        assert got == expected, "seed=#{seed} run=#{run} codec=#{codec}"
      end
    end
  end

  describe "truncated and corrupt fetch responses" do
    test "a response cut at any byte keeps the complete batches only" do
      msgs = for i <- 1..3, do: req_message(key: "k#{i}", value: "v#{i}", timestamp: 1_000)
      one = TestBatches.v2(msgs, :none)
      two = rebase(TestBatches.v2(msgs, :lz4), 3)
      records = one <> two

      for cut <- 0..byte_size(records) do
        %{messages: decoded} = TestBatches.fetch(binary_part(records, 0, cut))
        n = length(decoded)

        cond do
          cut < byte_size(one) -> assert n == 0, "cut=#{cut}"
          cut < byte_size(records) -> assert n == 3, "cut=#{cut}"
          true -> assert n == 6
        end
      end
    end

    test "random bytes never hang the decoder", %{seed: seed} do
      for run <- 1..@runs do
        garbage = :crypto.strong_rand_bytes(:rand.uniform(300))
        task = Task.async(fn -> safe_decode(garbage) end)
        assert Task.yield(task, 1_000) != nil, "seed=#{seed} run=#{run} hung"
      end
    end

    test "flipped bytes inside a batch are detected by the CRC", %{seed: seed} do
      msgs = for i <- 1..5, do: req_message(key: "k", value: "value-#{i}", timestamp: 1)
      records = TestBatches.v2(msgs, :none)

      for run <- 1..@runs do
        # past base offset, length, leader epoch, magic and the CRC itself
        pos = 21 + :rand.uniform(byte_size(records) - 22)
        <<pre::binary-size(^pos), b, post::binary>> = records
        corrupt = <<pre::binary, bxor(b, 1 + :rand.uniform(254)), post::binary>>
        assert {:raised, _} = safe_decode_records(corrupt), "seed=#{seed} run=#{run} pos=#{pos}"
      end
    end
  end

  describe "primitives" do
    test "varint/zigzag round trip over the int64 range", %{seed: seed} do
      for _ <- 1..2_000 do
        n = random_int64()
        bin = zigzag_varint(n)
        assert {^n, <<>>} = Grada.Decode.varint(bin), "seed=#{seed} n=#{n}"
      end
    end

    test "CRC32-C fallback agrees with the NIF on random data" do
      for _ <- 1..@runs do
        data = :crypto.strong_rand_bytes(:rand.uniform(4_096))
        assert crc32c(data) == crc32cer(data)
      end
    end

    test "every codec round trips random data" do
      for _ <- 1..@runs, codec <- Compression.codecs() do
        data = random_bytes(:rand.uniform(20_000))
        {:ok, comp} = Compression.compress(codec, data)
        assert {:ok, ^data} = Compression.decompress(codec, comp)
      end
    end

    test "murmur2 partition is always in range" do
      for _ <- 1..2_000 do
        n = :rand.uniform(256)
        key = :crypto.strong_rand_bytes(:rand.uniform(40))
        assert Grada.Producer.key_partition(n, key) in 0..(n - 1)
      end
    end
  end

  ## Generators

  defp random_messages() do
    for _ <- 1..:rand.uniform(30) do
      req_message(
        key: Enum.random([nil, "", random_bytes(:rand.uniform(20))]),
        value:
          Enum.random([nil, "", random_bytes(:rand.uniform(2_000)), String.duplicate("a", 5_000)]),
        timestamp: 1_700_000_000_000 + :rand.uniform(1_000_000),
        headers:
          for(
            _ <- 0..:rand.uniform(3)//1,
            do: {"h#{:rand.uniform(9)}", Enum.random([nil, "x", ""])}
          )
          |> Enum.take(:rand.uniform(4) - 1)
      )
    end
  end

  defp random_bytes(n) do
    # Half random (incompressible), half repetitive
    if :rand.uniform(2) == 1,
      do: :crypto.strong_rand_bytes(n),
      else: String.duplicate(<<:rand.uniform(255)>>, n)
  end

  defp random_int64() do
    case :rand.uniform(4) do
      1 -> :rand.uniform(1 <<< 62) - (1 <<< 61)
      2 -> Enum.random([0, -1, 1, (1 <<< 62) - 1, -(1 <<< 62)])
      _ -> :rand.uniform(100_000) - 50_000
    end
  end

  defp zigzag_varint(n) do
    z = bxor(bsl(n, 1), bsr(n, 63)) &&& 0xFFFFFFFFFFFFFFFF
    uvarint(z)
  end

  defp uvarint(i) when i < 128, do: <<i>>
  defp uvarint(i), do: <<bor(band(i, 127), 128)>> <> uvarint(bsr(i, 7))

  ## Helpers

  defp simple(m, _i) do
    req_message(key: k, value: v, timestamp: ts, headers: h) = m
    {k, v, ts, h}
  end

  defp rebase(<<_base::64, rest::binary>>, base), do: <<base::64, rest::binary>>

  defp safe_decode(bin) do
    Grada.Decode.response(1, 10, bin)
  rescue
    e -> {:raised, e}
  end

  defp safe_decode_records(records) do
    TestBatches.fetch(records)
  rescue
    e -> {:raised, e}
  end
end

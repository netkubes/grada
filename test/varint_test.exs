defmodule Grada.VarintTest do
  use ExUnit.Case, async: true

  alias Grada.Decode

  describe "varint/1 decoding (zigzag)" do
    test "single byte" do
      assert Decode.varint(<<0>>) == {0, ""}
      assert Decode.varint(<<1>>) == {-1, ""}
      assert Decode.varint(<<2>>) == {1, ""}
      assert Decode.varint(<<3>>) == {-2, ""}
    end

    test "multi byte" do
      # 0x96 0x01 -> varint payload 150 -> zigzag 75
      assert Decode.varint(<<150, 1>>) == {75, ""}
    end

    test "returns remaining binary" do
      assert {_value, rest} = Decode.varint(<<2, 99, 100>>)
      assert rest == <<99, 100>>
    end

    test "round-trips through Encode varint" do
      for n <- [0, 1, -1, 2, -2, 63, 64, -64, 127, -128, 300, -300, 4096, -4096] do
        encoded = grada_encode_varint(n)
        assert {^n, ""} = Decode.varint(encoded)
      end
    end
  end

  test "Encode.varint/1 matches the reference zigzag varint at every byte boundary" do
    import Bitwise

    values =
      for bits <- 0..62, delta <- [-1, 0, 1], sign <- [1, -1], do: sign * (bsl(1, bits) + delta)

    for n <- values do
      assert Grada.Encode.varint(n) == reference_varint(n), "n=#{n}"
      assert {^n, ""} = Decode.varint(Grada.Encode.varint(n))
    end
  end

  defp grada_encode_varint(int), do: Grada.Encode.varint(int)

  # Reference: zigzag, then 7 bits per byte
  defp reference_varint(int) do
    import Bitwise
    zigzag = bxor(bsl(int, 1), bsr(int, 63)) &&& 0xFFFFFFFFFFFFFFFF
    :erlang.list_to_binary(enc_varint(zigzag))
  end

  defp enc_varint(i) when i <= 127, do: [i]

  defp enc_varint(i) do
    import Bitwise
    [128 + band(i, 127) | enc_varint(bsr(i, 7))]
  end
end

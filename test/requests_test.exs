defmodule Grada.RequestsTest do
  use ExUnit.Case, async: true

  import Grada.Requests

  describe "crc32c/1 (pure Elixir fallback)" do
    # Reference vectors for CRC-32C (Castagnoli), poly 0x1EDC6F41.
    test "known vectors" do
      assert crc32c("") == 0
      assert crc32c(<<1>>) == 2_685_849_682
      assert crc32c("123456789") == 3_808_858_755
      assert crc32c(<<2>>) == 3_007_718_310
    end

    test "empty and single-byte edge cases" do
      assert is_integer(crc32c(<<0>>))
      assert crc32c(<<0>>) in 0..0xFFFFFFFF
    end

    test "matches the crc32cer NIF when available" do
      # The NIF is the preferred implementation; the fallback must agree with it.
      for data <- ["", "a", "hello world", "123456789", :binary.copy(<<7>>, 1024)] do
        assert crc32c(data) == crc32cer(data)
      end
    end

    test "is deterministic and order-sensitive" do
      assert crc32c("abc") == crc32c("abc")
      refute crc32c("abc") == crc32c("cba")
    end
  end
end

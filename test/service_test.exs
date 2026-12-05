defmodule Grada.ServiceTest do
  use ExUnit.Case, async: true

  alias Grada.Service

  describe "initial_retry_delay/1" do
    test "exponential backoff capped at 30s" do
      assert Service.initial_retry_delay(0) == 1_000
      assert Service.initial_retry_delay(1) == 2_000
      assert Service.initial_retry_delay(2) == 4_000
      assert Service.initial_retry_delay(3) == 8_000
      assert Service.initial_retry_delay(4) == 16_000
      assert Service.initial_retry_delay(5) == 30_000
      assert Service.initial_retry_delay(6) == 30_000
      assert Service.initial_retry_delay(100) == 30_000
    end
  end
end

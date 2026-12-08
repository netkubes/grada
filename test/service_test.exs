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

  describe "normalize_broker_list/1" do
    test "parses host:port, host, bracketed IPv6, and bare IPv6 strings" do
      assert Service.normalize_broker_list([
               "kafka.local:9093",
               "kafka.local",
               "[::1]:9094",
               "[::1]",
               "::1"
             ]) == [
               %{host: "kafka.local", port: 9093},
               %{host: "kafka.local", port: 9092},
               %{host: "::1", port: 9094},
               %{host: "::1", port: 9092},
               %{host: "::1", port: 9092}
             ]
    end
  end
end

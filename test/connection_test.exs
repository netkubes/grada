defmodule Grada.ConnectionTest do
  use ExUnit.Case, async: true

  alias Grada.Connection

  describe "ssl_socket_opts/3" do
    test "defaults to verify_peer with system CAs and SNI" do
      opts = Connection.ssl_socket_opts(%{ssl_verify: true}, "kafka.example.com", [])

      assert Keyword.get(opts, :verify) == :verify_peer
      assert Keyword.get(opts, :secure_renegotiate) == true
      assert is_list(Keyword.get(opts, :cacerts))
      assert Keyword.get(opts, :server_name_indication) == ~c"kafka.example.com"
      refute Keyword.has_key?(opts, :reuse_sessions)
      # packet framing from socket_opts/0
      assert Keyword.get(opts, :packet) == 4
    end

    test "ssl_verify: false disables peer verification" do
      opts = Connection.ssl_socket_opts(%{ssl_verify: false}, "kafka.example.com", [])

      assert Keyword.get(opts, :verify) == :verify_none
      refute Keyword.has_key?(opts, :cacerts)
      refute Keyword.has_key?(opts, :server_name_indication)
    end

    test "user socket_opts override defaults" do
      opts =
        Connection.ssl_socket_opts(%{ssl_verify: true}, "kafka.example.com",
          verify: :verify_none,
          depth: 2
        )

      assert Keyword.get(opts, :verify) == :verify_none
      assert Keyword.get(opts, :depth) == 2
    end

    test "a cacertfile replaces the OS store, which ssl would let override it" do
      opts =
        Connection.ssl_socket_opts(%{ssl_verify: true}, "kafka.example.com",
          cacertfile: "/etc/kafka/ca.pem"
        )

      assert Keyword.get(opts, :cacertfile) == "/etc/kafka/ca.pem"
      refute Keyword.has_key?(opts, :cacerts)
      assert Keyword.get(opts, :verify) == :verify_peer
    end

    test "missing host skips SNI" do
      opts = Connection.ssl_socket_opts(%{}, nil, [])
      refute Keyword.has_key?(opts, :server_name_indication)
    end

    test "default config (no ssl_verify key) still verifies" do
      opts = Connection.ssl_socket_opts(%{}, "broker", [])
      assert Keyword.get(opts, :verify) == :verify_peer
    end

    test "IPv4 and IPv6 literal hosts omit SNI (RFC 6066)" do
      opts_v4 = Connection.ssl_socket_opts(%{ssl_verify: true}, "127.0.0.1", verify: :verify_none)
      refute Keyword.has_key?(opts_v4, :server_name_indication)
      refute Keyword.has_key?(opts_v4, :cacerts)

      opts_v6 = Connection.ssl_socket_opts(%{ssl_verify: true}, "::1", verify: :verify_none)
      refute Keyword.has_key?(opts_v6, :server_name_indication)
    end
  end

  describe "get_ips/1" do
    test "resolves localhost to at least one address" do
      ips = Connection.get_ips("localhost")
      assert is_list(ips)
      assert length(ips) >= 1
    end

    test "unknown host returns empty list" do
      assert Connection.get_ips("this-host-definitely-does-not-exist.invalid") == []
    end
  end
end

defmodule Grada.ConfigTest do
  use ExUnit.Case, async: false

  defmodule OtpAppClient do
    use Grada, otp_app: :grada_config_test
  end

  setup do
    on_exit(fn -> Application.delete_env(:grada_config_test, OtpAppClient) end)
  end

  test "options in the otp_app's environment apply, below the child's own" do
    Application.put_env(:grada_config_test, OtpAppClient,
      client_id: "from-otp-app",
      linger_ms: 50
    )

    Grada.Config.put_config(OtpAppClient, linger_ms: 7)
    config = Grada.Config.get_config(OtpAppClient)
    assert config.client_id == "from-otp-app"
    assert config.linger_ms == 7
  end

  test "a child without options takes them all from the environment" do
    Application.put_env(:grada_config_test, OtpAppClient, client_id: "only-env")

    Grada.Config.put_config(OtpAppClient, [])
    assert Grada.Config.get_config(OtpAppClient).client_id == "only-env"
  end

  test "socket_opts preserves nested Erlang TLS/TCP option lists and tuples verbatim" do
    opts = [
      :inet6,
      {:raw, 6, 18, <<1::32>>},
      customize_hostname_check: [match_fun: :public_key.pkix_verify_hostname_match_fun(:https)],
      signature_algs: [{:sha256, :ecdsa}, {:sha256, :rsa}]
    ]

    Grada.Config.put_config(OtpAppClient, socket_opts: opts)
    assert Grada.Config.get_config(OtpAppClient).socket_opts == opts
  end

  test "put_config and get_config work with synthetic service ids without use Grada" do
    id = :"Elixir.Grada.ConfigTest.Synthetic#{System.unique_integer([:positive])}"
    Grada.Config.put_config(id, client_id: "managed-broadway", linger_ms: 12)
    cfg = Grada.Config.get_config(id)
    assert cfg.client_id == "managed-broadway"
    assert cfg.linger_ms == 12
  end
end

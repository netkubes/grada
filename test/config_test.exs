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
end

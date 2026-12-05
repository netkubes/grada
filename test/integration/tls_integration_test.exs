defmodule Grada.IntegrationTlsClient do
  use Grada
end

defmodule Grada.TlsIntegrationTest do
  # SSL listener on localhost:19093 with a test CA (test/integration/gen-certs.sh)
  use ExUnit.Case, async: false

  @moduletag :integration
  @moduletag :capture_log

  alias Grada.IntegrationTlsClient, as: Client

  @ca Path.expand("certs/ca.pem", __DIR__)

  defp start(opts) do
    start_supervised!(
      {Client, [bootstrap_servers: ["localhost:19093"], security_protocol: :ssl] ++ opts}
    )
  end

  defp ca_der() do
    [{:Certificate, der, _}] = @ca |> File.read!() |> :public_key.pem_decode()
    der
  end

  test "peer and hostname verification against the broker's CA" do
    start(socket_opts: [cacerts: [ca_der()]])
    assert {:ok, _, _} = Client.update_metadata()

    topic = "tls-#{System.os_time(:millisecond)}"
    :ok = Client.create_topic(topic, num_partitions: 1)

    assert {:ok, %Grada.RecordMetadata{offset: 0}} =
             Client.send_sync(topic, "secret", partition: 0)

    assert {:ok, [{0, nil, "secret", _}]} = Client.fetch(topic, 0, 0)
  end

  test "an unknown CA is rejected by default (OS CA store)" do
    start([])
    assert {:error, _} = Client.update_metadata()
  end

  test "ssl_verify: false accepts the self-signed chain" do
    start(ssl_verify: false)
    assert {:ok, _, _} = Client.update_metadata()
  end
end

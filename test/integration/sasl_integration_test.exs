defmodule Grada.IntegrationSaslClient do
  use Grada
end

defmodule Grada.SaslIntegrationTest do
  # SASL_PLAINTEXT on localhost:19094 and SASL_SSL on localhost:19095
  # (docker-compose.yml, jaas.conf); SCRAM users are created here
  use ExUnit.Case, async: false

  @moduletag :integration
  @moduletag :capture_log

  alias Grada.IntegrationSaslClient, as: Client

  @ca Path.expand("certs/ca.pem", __DIR__)

  setup_all do
    for mechanism <- ["SCRAM-SHA-256", "SCRAM-SHA-512"] do
      {_, 0} =
        System.cmd("docker", [
          "exec",
          "grada-kafka-test",
          "/opt/kafka/bin/kafka-configs.sh",
          "--bootstrap-server",
          "localhost:9092",
          "--alter",
          "--add-config",
          "#{mechanism}=[iterations=4096,password=bob-secret]",
          "--entity-type",
          "users",
          "--entity-name",
          "bob"
        ])
    end

    # SCRAM credentials reach the broker through the metadata log
    Process.sleep(1_000)
    :ok
  end

  defp start(opts) do
    defaults = [bootstrap_servers: ["localhost:19094"], security_protocol: :sasl_plaintext]
    start_supervised!({Client, defaults ++ opts})
  end

  defp round_trip() do
    assert {:ok, _, _} = Client.update_metadata()
    topic = "sasl-#{System.os_time(:millisecond)}-#{System.unique_integer([:positive])}"
    :ok = Client.create_topic(topic, num_partitions: 1)
    assert {:ok, %Grada.RecordMetadata{offset: 0}} = Client.send_sync(topic, "secret", partition: 0)
    assert {:ok, [{0, nil, "secret", _}]} = Client.fetch(topic, 0, 0)
  end

  test "PLAIN" do
    start(sasl_mechanism: "PLAIN", sasl_username: "alice", sasl_password: "alice-secret")
    round_trip()
  end

  test "SCRAM-SHA-256" do
    start(sasl_mechanism: "SCRAM-SHA-256", sasl_username: "bob", sasl_password: "bob-secret")
    round_trip()
  end

  test "SCRAM-SHA-512 over TLS" do
    [{:Certificate, ca, _}] = @ca |> File.read!() |> :public_key.pem_decode()

    start(
      bootstrap_servers: ["localhost:19095"],
      security_protocol: :sasl_ssl,
      socket_opts: [cacerts: [ca]],
      sasl_mechanism: "SCRAM-SHA-512",
      sasl_username: "bob",
      sasl_password: "bob-secret"
    )

    round_trip()
  end

  test "OAUTHBEARER (unsecured token)" do
    start(sasl_mechanism: "OAUTHBEARER", sasl_oauthbearer_token: {__MODULE__, :token, ["admin"]})
    round_trip()
  end

  test "a wrong password is rejected" do
    start(sasl_mechanism: "SCRAM-SHA-256", sasl_username: "bob", sasl_password: "wrong")
    assert {:error, _} = Client.update_metadata()
  end

  test "a mechanism the listener does not enable is rejected" do
    start(sasl_mechanism: "GSSAPI", sasl_username: "bob", sasl_password: "x")
    assert {:error, _} = Client.update_metadata()
  end

  # An unsigned JWT, as Kafka's OAuthBearerUnsecuredLoginModule makes
  def token(sub) do
    now = System.os_time(:second)
    header = Base.url_encode64(~s({"alg":"none"}), padding: false)
    claims = Base.url_encode64(~s({"sub":"#{sub}","iat":#{now},"exp":#{now + 3600}}), padding: false)
    {:ok, "#{header}.#{claims}."}
  end
end

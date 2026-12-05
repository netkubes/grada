# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Sasl do
  @moduledoc """
  SASL authentication of a new connection (`security_protocol: :sasl_plaintext`
  or `:sasl_ssl`), before any other request: SaslHandshake, then one or two
  SaslAuthenticate exchanges for the mechanism.

  Mechanisms (`sasl_mechanism`, named as in Java):

  * `"PLAIN"` and `"SCRAM-SHA-256"` / `"SCRAM-SHA-512"` (RFC 5802, 7677) with
    `sasl_username` and `sasl_password`
  * `"OAUTHBEARER"` (RFC 7628) with `sasl_oauthbearer_token: {module,
    function, args}`, called for each new connection; it returns `{:ok,
    token}` or `{:error, reason}`

  The broker may limit the session (`connections.max.reauth.ms`, or the
  token's lifetime): `authenticate/3` returns its lifetime, and
  `Grada.Connection` closes the connection before it ends (its users
  connect and authenticate again).

  See the [Configuration](configuration.html) guide.
  """
  import Grada.Requests

  # Correlation ids of the SASL requests; nothing else is in flight yet
  @trace_id 1

  @doc """
  Authenticates on `socket` (passive, `packet: 4`) when the security protocol
  uses SASL: `{:ok, session_lifetime_ms}` (0 when the session does not end)
  or `{:error, reason}`.
  """
  @spec authenticate(module, term, map) :: {:ok, non_neg_integer} | {:error, term}
  def authenticate(mod, socket, %{security_protocol: protocol} = config)
      when protocol in [:sasl_plaintext, :sasl_ssl] do
    mechanism = Map.get(config, :sasl_mechanism, "PLAIN")
    timeout = Map.get(config, :request_timeout_ms, 30_000)
    client_id = Map.get(config, :client_id, "grada")
    exchange = &request(mod, socket, &1, &2, timeout, client_id)

    case exchange.(req_sasl_handshake(mechanism: mechanism), 1) do
      {:ok, _} ->
        mechanism(mechanism, config, exchange)

      {:error, {:unsupported_sasl_mechanism, %{mechanisms: m}}} ->
        {:error, {:unsupported_sasl_mechanism, m}}

      {:error, error} ->
        {:error, error}
    end
  end

  def authenticate(_mod, _socket, _config), do: {:ok, 0}

  defp mechanism("PLAIN", config, exchange) do
    %{sasl_username: user, sasl_password: password} = credentials(config)
    authenticate_bytes(<<0, user::binary, 0, password::binary>>, exchange)
  end

  defp mechanism("SCRAM-SHA-256", config, exchange), do: scram(:sha256, config, exchange)
  defp mechanism("SCRAM-SHA-512", config, exchange), do: scram(:sha512, config, exchange)

  defp mechanism("OAUTHBEARER", config, exchange) do
    {mod, fun, args} = Map.fetch!(config, :sasl_oauthbearer_token)

    case apply(mod, fun, args) do
      {:ok, token} -> authenticate_bytes("n,,\x01auth=Bearer #{token}\x01\x01", exchange)
      {:error, reason} -> {:error, {:sasl_oauthbearer_token, reason}}
    end
  end

  defp mechanism(other, _config, _exchange), do: {:error, {:unsupported_sasl_mechanism, other}}

  defp scram(digest, config, exchange) do
    %{sasl_username: user, sasl_password: password} = credentials(config)
    nonce = Base.encode64(:crypto.strong_rand_bytes(24))
    {first, client} = scram_first(user, nonce)

    with {:ok, %{auth_bytes: server_first}} <- send_bytes(first, exchange),
         {:ok, final, server_signature} <- scram_final(digest, password, client, server_first),
         {:ok, %{auth_bytes: server_final} = reply} <- send_bytes(final, exchange),
         :ok <- scram_verify(server_final, server_signature) do
      {:ok, reply.session_lifetime_ms}
    end
  end

  @doc false
  # SCRAM client-first message and the state for scram_final/4
  def scram_first(user, nonce) do
    bare = "n=#{scram_name(user)},r=#{nonce}"
    {"n,," <> bare, %{bare: bare, nonce: nonce}}
  end

  @doc false
  # Client-final message for the server-first one, and the server signature
  # the server-final message must carry
  def scram_final(digest, password, %{bare: bare, nonce: nonce}, server_first) do
    attrs = scram_attrs(server_first)

    with %{"r" => server_nonce, "s" => salt, "i" => iterations} <- attrs,
         true <- String.starts_with?(server_nonce, nonce) || {:error, :sasl_scram_nonce} do
      salted =
        :crypto.pbkdf2_hmac(
          digest,
          password,
          Base.decode64!(salt),
          String.to_integer(iterations),
          hash_size(digest)
        )

      client_key = :crypto.mac(:hmac, digest, salted, "Client Key")
      stored_key = :crypto.hash(digest, client_key)
      without_proof = "c=biws,r=#{server_nonce}"
      auth_message = "#{bare},#{server_first},#{without_proof}"
      signature = :crypto.mac(:hmac, digest, stored_key, auth_message)
      proof = :crypto.exor(client_key, signature)
      server_key = :crypto.mac(:hmac, digest, salted, "Server Key")
      server_signature = :crypto.mac(:hmac, digest, server_key, auth_message)
      {:ok, "#{without_proof},p=#{Base.encode64(proof)}", server_signature}
    else
      {:error, reason} -> {:error, reason}
      _ -> {:error, {:sasl_scram, server_first}}
    end
  end

  @doc false
  def scram_verify(server_final, server_signature) do
    case scram_attrs(server_final) do
      %{"v" => v} ->
        if Base.decode64!(v) == server_signature,
          do: :ok,
          else: {:error, :sasl_scram_server_signature}

      %{"e" => error} ->
        {:error, {:sasl_authentication_failed, error}}

      _ ->
        {:error, {:sasl_scram, server_final}}
    end
  end

  defp scram_attrs(message) do
    for attr <- String.split(message, ","),
        [k, v] <- [String.split(attr, "=", parts: 2)],
        into: %{},
        do: {k, v}
  end

  # RFC 5802: "=" and "," in a user name are escaped
  defp scram_name(user), do: user |> String.replace("=", "=3D") |> String.replace(",", "=2C")

  defp hash_size(:sha256), do: 32
  defp hash_size(:sha512), do: 64

  defp credentials(config) do
    case config do
      %{sasl_username: user, sasl_password: password}
      when is_binary(user) and is_binary(password) ->
        config

      _ ->
        raise ArgumentError,
              "SASL #{config[:sasl_mechanism]} needs sasl_username and sasl_password"
    end
  end

  defp authenticate_bytes(auth, exchange) do
    case send_bytes(auth, exchange) do
      {:ok, reply} -> {:ok, reply.session_lifetime_ms}
      {:error, error} -> {:error, error}
    end
  end

  defp send_bytes(auth, exchange), do: exchange.(req_sasl_authenticate(auth_bytes: auth), 1)

  # One request and its response on the socket: {:ok, decoded} or
  # {:error, {error, details}} for a Kafka error
  defp request(mod, socket, request, vsn, timeout, client_id) do
    {api_key, data} = Grada.Encode.request_vsn(@trace_id, request, vsn, client_id)
    # Grada.Connection keeps :inet for TCP sockets (setopts/2)
    mod = if mod == :inet, do: :gen_tcp, else: mod

    with :ok <- mod.send(socket, data),
         {:ok, <<@trace_id::signed-integer-32, body::binary>>} <- mod.recv(socket, 0, timeout) do
      body = if flexible?(api_key, vsn), do: Grada.Decode.skip_header_tags(body), else: body

      case Grada.Decode.response(api_key, vsn, body) do
        %{error: :sasl_authentication_failed, error_message: message} ->
          {:error, {:sasl_authentication_failed, message}}

        %{error: error} = reply ->
          {:error, {error, reply}}

        reply ->
          {:ok, reply}
      end
    end
  end
end

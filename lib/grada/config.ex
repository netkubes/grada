# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Config do
  @moduledoc """
  Per-service configuration stored in `:persistent_term`.

  ## Precedence (later wins)

  1. Application env of `:grada` — **shared** defaults for every service
  2. `otp_app` env for the service module (only if `use Grada, otp_app: :my_app`)
  3. config passed to `start_link/1` / child spec

  Because step 1 is global, multi-cluster deployments should put
  `bootstrap_servers` and `assign` in the per-service start config (or
  `otp_app`), not only in `config :grada, ...`, or every service will
  inherit the same seed brokers.
  """

  require Logger

  # Store service config in persistent_term, once, when the service starts
  # (Grada.ServiceSup): a new config needs a restart of the service
  @doc """
  Merges and stores configuration for `service_id` in `:persistent_term`.

  Called automatically by `Grada.ServiceSup` at service start. Later sources
  win: `:grada` app env → optional `otp_app` env → `config` argument.

  The config is merged only when the service starts: to change it, restart
  the service (`Grada.stop/1`, then start it again).
  """
  def put_config(service_id, config) do
    app_config = Application.get_all_env(:grada) |> source_to_map()

    otp_config =
      case (Code.ensure_loaded?(service_id) and function_exported?(service_id, :__grada__, 1)) &&
             service_id.__grada__(:use_opts)[:otp_app] do
        otp_app when is_atom(otp_app) and not is_nil(otp_app) ->
          Application.get_env(otp_app, service_id, []) |> source_to_map()

        _ ->
          %{}
      end

    srv_config = source_to_map(config)

    config =
      app_config
      |> Grada.Util.normalized_map_merge(otp_config)
      |> Grada.Util.normalized_map_merge(srv_config)

    Logger.debug(fn ->
      "Grada config for #{inspect(service_id)}: app=#{map_size(app_config)} " <>
        "otp=#{map_size(otp_config)} srv=#{map_size(srv_config)} final_keys=#{Map.keys(config) |> Enum.sort() |> inspect()}"
    end)

    :ok = validate_compression(config)

    config_key = resolve_config_key(service_id)
    :persistent_term.put(config_key, config)
    _ = producers(service_id)
    _ = consumers(service_id)
    :ok
  end

  # Keep :socket_opts untouched as an Erlang socket option list so nested
  # keyword lists / tuples (e.g. customize_hostname_check, signature_algs,
  # :inet6, {:raw, ...}) are never turned into maps by Util.to_map/1.
  defp source_to_map(config) do
    {socket_opts, rest} = pop_socket_opts(config)
    map = Grada.Util.to_map(rest)
    if socket_opts == :none, do: map, else: Map.put(map, :socket_opts, socket_opts)
  end

  defp pop_socket_opts(config) when is_map(config) do
    cond do
      Map.has_key?(config, :socket_opts) -> Map.pop(config, :socket_opts)
      Map.has_key?(config, "socket_opts") -> Map.pop(config, "socket_opts")
      true -> {:none, config}
    end
  end

  defp pop_socket_opts(config) when is_list(config) do
    case Keyword.pop(config, :socket_opts, :none) do
      {:none, rest} -> {:none, rest}
      {val, rest} -> {val, rest}
    end
  end

  # The levels each codec accepts (nil: the codec's default)
  @compression_levels [
    compression_gzip_level: 0..9,
    compression_lz4_level: 0..12,
    compression_zstd_level: 1..22
  ]

  @doc """
  Checks `compression_type`: the codec must be known and its optional
  dependency loaded; and the compression levels, `nil` or in their codec's
  range (gzip 0-9, lz4 0-12, zstd 1-22).
  Raises `ArgumentError` otherwise.
  """
  @spec validate_compression(map) :: :ok
  def validate_compression(config) do
    for {key, range} <- @compression_levels,
        level = Map.get(config, key),
        level != nil and not (is_integer(level) and level in range) do
      raise ArgumentError,
            "invalid #{key} #{inspect(level)}, expected nil or an integer in #{inspect(range)}"
    end

    codec = Map.get(config, :compression_type, :none)

    cond do
      codec == :none ->
        :ok

      codec not in Grada.Compression.codecs() ->
        raise ArgumentError,
              "invalid compression_type #{inspect(codec)}, " <>
                "expected one of #{inspect([:none | Grada.Compression.codecs()])}"

      not Grada.Compression.available?(codec) ->
        raise ArgumentError,
              "compression_type #{inspect(codec)} requires the optional " <>
                "#{inspect(Grada.Compression.dependency(codec))} dependency"

      true ->
        :ok
    end
  end

  @doc "Retrieves current config for a service"
  @spec get_config(Grada.service_id()) :: map | nil
  def get_config(service_id) do
    :persistent_term.get(config_key(service_id), nil)
  end

  defp resolve_config_key(service_id) do
    if is_atom(service_id) and Code.ensure_loaded?(service_id) and
         function_exported?(service_id, :__grada__, 1) do
      service_id.__grada__(:config_key)
    else
      {__MODULE__, service_id, :config}
    end
  end

  defp config_key(service_id) do
    if is_atom(service_id) and :erlang.function_exported(service_id, :__grada__, 1) do
      service_id.__grada__(:config_key)
    else
      {__MODULE__, service_id, :config}
    end
  end

  @doc """
  Sets the pause flag for `:producers` or `:consumers` of a service.

  Prefer `Grada.pause/3` from application code; this is the underlying store
  used by that API and by `stop_all/1` helpers.
  """
  def set_paused(service_id, :producers, paused),
    do: :atomics.put(producers(service_id), 1, if(paused == true, do: 1, else: 0))

  def set_paused(service_id, :consumers, paused),
    do: :persistent_term.put({__MODULE__, service_id, :paused, :consumers}, paused == true)

  @doc "Retrieves current paused state for a service, specific for producers or consumers"
  @spec paused?(Grada.service_id(), :producers | :consumers) :: boolean
  def paused?(service_id, :producers), do: :atomics.get(producers(service_id), 1) == 1

  def paused?(service_id, :consumers),
    do: :persistent_term.get({__MODULE__, service_id, :paused, :consumers}, false)

  # The producers' shared state, an atomics created once per service:
  # 1 the pause flag (1 = paused), 2 the bytes of closed batches of every
  # partition (buffer_memory). Partition producers publish it with their
  # buffer, so send/4 reads it without a lookup of its own (Grada.Producer).
  @doc false
  def producers(service_id) do
    key = {__MODULE__, service_id, :producers}

    case :persistent_term.get(key, nil) do
      nil ->
        ref = :atomics.new(2, signed: true)
        :persistent_term.put(key, ref)
        ref

      ref ->
        ref
    end
  end

  # The consumers' shared state, an atomics created once per service: 1 the
  # bytes the fetchers delivered that their consumers have not processed yet
  # (fetch_max_bytes, Grada.Fetcher)
  @doc false
  def consumers(service_id) do
    key = {__MODULE__, service_id, :consumers}

    case :persistent_term.get(key, nil) do
      nil ->
        ref = :atomics.new(1, signed: true)
        :persistent_term.put(key, ref)
        ref

      ref ->
        ref
    end
  end
end

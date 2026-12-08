# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Application do
  @moduledoc """
  OTP application entry point for Grada.

  Starts the two process registries used for discovery:

  * `Grada.ProcReg` — unique keys (`via` names for services, connections, …)
  * `Grada.ProcMeta` — duplicate keys (soft cache of connection/producer pids)

  Also detects whether the optional `crc32cer` NIF is available and stores
  the result in `:persistent_term` under `{Grada.Application, :has_crc32cer}`,
  and which compression codecs can be used (`Grada.Compression.available?/1`).

  Individual Kafka **services** are not started here — the host application
  starts them via `use Grada` child specs.
  """
  use Application

  @application :grada

  @doc false
  def start(_type, _args) do
    # Prefer Code.ensure_loaded? over Application.started_applications — the NIF
    # app may not appear as "started" even when the module is available.
    has_crc32cer =
      Code.ensure_loaded?(:crc32cer) and function_exported?(:crc32cer, :nif, 1) and
        try do
          is_integer(:crc32cer.nif(<<>>))
        rescue
          _ -> false
        catch
          _, _ -> false
        end

    :persistent_term.put({__MODULE__, :has_crc32cer}, has_crc32cer)
    :ok = Grada.Compression.detect()
    # failed connects per broker, for the reconnect backoff (Grada.Connection)
    :ets.new(Grada.Connection, [:named_table, :public, write_concurrency: true])

    children = [
      {Registry, keys: :unique, name: Grada.ProcReg},
      {Registry, keys: :duplicate, name: Grada.ProcMeta}
    ]

    opts = [strategy: :one_for_one, name: Grada.Supervisor]
    {:ok, pid} = Supervisor.start_link(children, opts)
    {:ok, pid}
  end

  @doc false
  def has_crc32cer(), do: :persistent_term.get({__MODULE__, :has_crc32cer})

  @doc false
  def get(key, default \\ nil), do: Application.get_env(@application, key, default)

  @doc false
  def put(key, value), do: Application.put_env(@application, key, value)
end

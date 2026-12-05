# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.ServiceSup do
  @moduledoc """
  Top supervisor for one Grada **service** (one `use Grada` module / cluster).

  On start it merges config via `Grada.Config.put_config/2`, then supervises:

  * `Grada.ConnectionSup`
  * `Grada.Service`
  * `Grada.ProducerSup`
  * `Grada.ConsumerSup`
  """
  use Supervisor

  def child_spec({service_id, config}),
    do: %{
      id: {__MODULE__, service_id},
      start: {__MODULE__, :start_link, [service_id, config]},
      restart: :permanent,
      shutdown: 5000,
      type: :supervisor,
      modules: [__MODULE__]
    }

  # Starts a service supervisor, linked to current process
  @doc false
  @spec start_link(Grada.service_id(), keyword | map) :: {:ok, pid} | {:error, term}
  def start_link(service_id, config \\ []) do
    case get_pid(service_id) do
      nil ->
        Supervisor.start_link(__MODULE__, [service_id, config], name: via(service_id))

      pid ->
        {:error, {:already_started, pid}}
    end
  end

  # Stops a service supervisor started with `start_link/1`
  @doc false
  @spec stop(Grada.service_id()) :: :ok | {:error, term}
  def stop(service_id) do
    case get_pid(service_id) do
      nil -> {:error, :not_started}
      pid -> Supervisor.stop(pid, :normal)
    end
  end

  # gets `pid()` for a the supervisor of a running service
  @doc false
  @spec get_pid(Grada.service_id() | pid) :: pid | nil
  def get_pid(pid) when is_pid(pid), do: pid

  def get_pid(service_id), do: Grada.Util.reg_whereis(id(service_id))

  defp via(service_id), do: Grada.Util.reg_via(id(service_id))

  defp id(service_id), do: {__MODULE__, service_id}

  @impl true
  def init([service_id, config]) do
    Grada.Config.put_config(service_id, Map.new(config))
    Grada.Util.cache_store(__MODULE__, service_id)

    # Stopped in reverse: consumers and producers still have the metadata
    # (Grada.Service) and connections for their last commits and sends
    children = [
      {Grada.ConnectionSup, service_id},
      {Grada.Service, service_id},
      {Grada.ProducerSup, service_id},
      {Grada.ConsumerSup, service_id}
    ]

    Supervisor.init(children, strategy: :one_for_one)
  end
end

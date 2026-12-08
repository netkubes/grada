# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.ProducerSup do
  @moduledoc """
  Dynamic supervisor for the `Grada.Producer` and `Grada.Sender` processes of
  one service.
  """
  use Supervisor

  def child_spec(service_id),
    do: %{
      id: {__MODULE__, service_id},
      start: {__MODULE__, :start_link, [service_id]},
      restart: :permanent,
      shutdown: 5000,
      type: :supervisor,
      modules: [__MODULE__]
    }

  @doc false
  def start_link(service_id),
    do: Supervisor.start_link(__MODULE__, service_id, name: via(service_id))

  @doc false
  @spec get_pid(Grada.service_id() | pid) :: pid | nil
  def get_pid(pid) when is_pid(pid), do: pid

  def get_pid(service_id), do: Grada.Util.reg_whereis(id(service_id))

  @doc false
  @spec get_all() :: [{Grada.service_id(), pid}]
  def get_all(),
    do: for({pid, service_id} <- Grada.Util.cache_values(__MODULE__), do: {service_id, pid})

  @doc false
  def add_child(service_id, child) do
    case get_pid(service_id) do
      pid when is_pid(pid) -> :supervisor.start_child(pid, child)
      nil -> {:error, :not_started}
    end
  end

  defp via(service_id), do: Grada.Util.reg_via(id(service_id))

  defp id(service_id), do: {__MODULE__, service_id}

  @impl true
  def init(service_id) do
    Grada.Util.cache_store(__MODULE__, service_id)
    # Releases bytes still charged by producers that were killed, then drops
    # their :persistent_term entries. No producer runs yet.
    Grada.Producer.unpublish_all(service_id)
    Supervisor.init([], strategy: :one_for_one)
  end
end

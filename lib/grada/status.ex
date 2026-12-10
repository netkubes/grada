# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Status do
  @moduledoc false
  # Grada.status/1: what the client is doing now, from its processes and
  # shared counters, without asking the brokers

  # A process busy for longer (a group member in a rebalance) shows as
  # %{error: :timeout}
  @call_timeout 5_000

  def status(service_id) do
    config = Grada.Config.get_config(service_id)

    brokers =
      case Grada.Service.get_brokers(service_id) do
        {:ok, brokers} -> brokers
        {:error, _} -> %{}
      end

    group_pids =
      (Grada.Group.Consumer.get_all(service_id) ++ Grada.Group.Member.get_all(service_id))
      |> Enum.uniq()

    %{
      service: service_id,
      bootstrap_servers: config.bootstrap_servers,
      paused: %{
        producers: Grada.Config.paused?(service_id, :producers),
        consumers: Grada.Config.paused?(service_id, :consumers)
      },
      brokers: brokers(service_id, brokers),
      producers: producers(service_id, config),
      consumers: consumers(service_id, config),
      groups: calls(group_pids, & &1, &%{pid: &1})
    }
  end

  # Each broker with the connections open to it, by group (:shared,
  # :fetcher, {:sender, {n, acks}}, {:coordinator, group})
  defp brokers(service_id, brokers) do
    connections =
      Enum.group_by(
        for(
          {^service_id, address, group, _pid} <- Grada.Connection.get_all(),
          do: {address, group}
        ),
        &elem(&1, 0),
        &elem(&1, 1)
      )

    Map.new(brokers, fn {id, %{host: host, port: port} = broker} ->
      {id, Map.put(broker, :connections, Enum.sort(Map.get(connections, {host, port}, [])))}
    end)
  end

  defp producers(service_id, config) do
    partitions =
      calls(Grada.Producer.get_all(service_id), &elem(&1, 2), fn {t, p, _} ->
        %{topic: t, partition: p}
      end)

    # closed batches (waiting or in flight) of every partition, and the
    # records of each open batch
    closed = :atomics.get(Grada.Config.producers(service_id), 2)
    open = Enum.sum(for %{open_bytes: bytes} <- partitions, do: bytes)

    %{buffer_memory: config.buffer_memory, buffered_bytes: closed + open, partitions: partitions}
  end

  defp consumers(service_id, config) do
    partitions =
      calls(Grada.Consumer.get_all(service_id), &elem(&1, 2), fn {t, p, _} ->
        %{topic: t, partition: p}
      end)

    %{
      fetch_max_bytes: config.fetch_max_bytes,
      buffered_bytes: :atomics.get(Grada.Config.consumers(service_id), 1),
      partitions: partitions
    }
  end

  # :status of each process at once; one that does not answer in time, or
  # stopped meanwhile, is `failed` with an error
  defp calls(items, pid, failed) do
    items
    |> Task.async_stream(
      fn item ->
        case Grada.Util.safe_call(pid.(item), :status, @call_timeout) do
          {:ok, status} -> status
          {:error, error} -> Map.put(failed.(item), :error, error)
          :process_not_found -> Map.put(failed.(item), :error, :process_not_found)
        end
      end,
      max_concurrency: 64,
      timeout: @call_timeout + 1_000,
      on_timeout: :kill_task
    )
    |> Enum.zip(items)
    |> Enum.map(fn
      {{:ok, status}, _item} -> status
      {{:exit, _}, item} -> Map.put(failed.(item), :error, :timeout)
    end)
  end
end

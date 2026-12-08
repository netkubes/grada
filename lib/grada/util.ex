# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Util do
  @moduledoc """
  Small helpers shared across Grada: registry `via` tuples, soft caches in
  `Grada.ProcMeta`, `safe_call/3`, and map merge utilities used by config.
  """

  @doc false
  def reg_via(key), do: {:via, Registry, {Grada.ProcReg, key}}

  @doc false
  @spec reg_whereis(term) :: pid | nil
  def reg_whereis(key) do
    case Registry.lookup(Grada.ProcReg, key) do
      [{pid, _}] -> pid
      [] -> nil
    end
  end

  @doc false
  @spec cache_store(term, term) :: {:ok, pid} | {:error, {:already_registered, pid}}
  def cache_store(key, value \\ nil),
    do: Registry.register(Grada.ProcMeta, key, value)

  @doc false
  @spec cache_remove(term) :: :ok
  def cache_remove(key), do: Registry.unregister(Grada.ProcMeta, key)

  @doc false
  @spec cache_values(term) :: [{pid, term}]
  def cache_values(key), do: Registry.lookup(Grada.ProcMeta, key)

  @doc false
  @spec cache_count(term) :: integer
  def cache_count(key), do: Registry.count_match(Grada.ProcMeta, key, :_)

  @doc """
    Equivalent to `GenServer.call/3`, but returns `:process_not_found` when the
    called process is not alive and `{:error, :timeout}` when it does not answer
    in time, instead of exiting the caller.

    Other exits are kept
  """
  @spec safe_call(term, term, timeout) :: term | :process_not_found | {:error, :timeout}

  def safe_call(dest, msg, timeout) do
    try do
      GenServer.call(dest, msg, timeout)
    catch
      :exit, {:noproc, _} ->
        :process_not_found

      :exit, {:normal, _} ->
        :process_not_found

      :exit, {:timeout, _} ->
        {:error, :timeout}

      # the callee shut down cleanly or was killed while handling the call:
      # callers retry with a new one; unexpected crashes propagate
      :exit, {reason, {GenServer, :call, _}}
      when reason in [:normal, :shutdown, :killed, :closed] or
             (is_tuple(reason) and elem(reason, 0) == :shutdown) ->
        :process_not_found
    end
  end

  @doc false
  # Where the calling process gets messages that must not wait behind its
  # mailbox: a priority alias (EEP 76, OTP 28), or the pid before OTP 28
  @spec priority_alias() :: reference | pid
  def priority_alias() do
    :erlang.alias([:priority])
  rescue
    ArgumentError -> self()
  end

  @doc false
  # Sends to a priority_alias/0: ahead of the messages already queued
  def send_priority(dest, msg) when is_reference(dest), do: :erlang.send(dest, msg, [:priority])
  def send_priority(dest, msg), do: send(dest, msg)

  @transport_errors [
    :closed,
    :einval,
    :enotconn,
    :epipe,
    :econnrefused,
    :econnreset,
    :econnaborted,
    :etimedout,
    :ehostdown,
    :ehostunreach,
    :enetunreach,
    :enetdown,
    :nxdomain
  ]

  @doc """
    Whether `reason` is a socket/transport failure (the request may succeed on
    another connection or broker)
  """
  @spec transport_error?(term) :: boolean
  def transport_error?(reason), do: reason in @transport_errors

  @doc """
    Converts a possible deep keyword list or map to a map
  """
  @spec to_map(map | list) :: map

  def to_map([]), do: %{}

  def to_map(map) when is_map(map), do: to_map2(map)

  def to_map([{_, _} | _] = list), do: to_map2(list)

  defp to_map2(term) when is_map(term), do: to_map3(Map.to_list(term), [])

  defp to_map2([{_, _} | _] = list), do: to_map3(list, [])

  defp to_map2([]), do: []

  defp to_map2(list) when is_list(list), do: for(t <- list, do: to_map2(t))

  defp to_map2(other), do: other

  defp to_map3([{k, v} | rest], acc), do: to_map3(rest, [{k, to_map2(v)} | acc])

  defp to_map3([], acc), do: Map.new(acc)

  @doc """
    Normalizes a map, updating all keys into atoms, if they exist, otherwise
    they are lived as their original format
  """
  @spec normalize_map(map) :: map

  def normalize_map(map), do: do_normalize_map(map)

  @doc false
  def do_normalize_map(map) when is_map(map) do
    for {key, val} <- map, into: %{} do
      val = do_normalize_map(val)

      cond do
        is_atom(key) ->
          {key, val}

        is_binary(key) ->
          try do
            {String.to_existing_atom(key), val}
          rescue
            _ -> {key, val}
          end

        true ->
          {key, val}
      end
    end
  end

  def do_normalize_map(other), do: other

  @doc """
    Deep merge of two maps

    Keys in first map existing in second one will be replaced
  """
  @spec map_merge(map, map) :: map

  def map_merge(base, update) do
    Map.merge(base, update, &map_merge_resolve/3)
  end

  defp map_merge_resolve(_key, left = %{}, right = %{}), do: map_merge(left, right)
  defp map_merge_resolve(_key, _left, right), do: right

  @doc """
    Normalized deep merge of two maps

    Keys in first map existing in second one will be replaced
    They will be converted first to atoms, if possible
  """
  @spec normalized_map_merge(map, map) :: map

  def normalized_map_merge(base, update),
    do: map_merge(normalize_map(base), normalize_map(update))
end

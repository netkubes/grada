# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Groups do
  @moduledoc """
  Low-level consumer-group protocol helpers.

  Covers list/describe, join/leave/heartbeat, FindCoordinator, and
  OffsetFetch / OffsetCommit. Offset requests are routed to the **group
  coordinator** with a `:persistent_term` cache and invalidate-on-error retry.

  Offset routing powers `start_at: :committed`. Application-level rebalance and
  workers live in `Grada.Group.Coordinator` / `Grada.Group.Consumer`
  (`Grada.subscribe/2`).

  See [Offsets & Consumer Groups](offsets-and-groups.html).
  """

  require Logger
  import Grada.Requests

  # Group operations retry while the coordinator is not ready (a new
  # __consumer_offsets, a moved coordinator), as Java's Admin does
  @coordinator_retries 25
  @coordinator_backoff_ms 200
  @coordinator_errors [
    :group_coordinator_not_available,
    :not_coordinator_for_group,
    :group_load_in_progress
  ]

  ## ===================================================================
  ## Types
  ## ===================================================================

  @type group :: String.t()

  @type member() :: String.t()

  @type protocol() :: String.t()

  @type join_opts() ::
          %{
            heartbeat_timeout: integer
          }

  # Connection used for group-wide requests that any broker can answer
  # (ListGroups, DescribeGroups, FindCoordinator, Join/Leave/Heartbeat).
  defp conn(service_id), do: %{service_id: service_id, group: :shared}

  # OffsetCommit / OffsetFetch MUST go to the consumer-group coordinator.
  # Coordinator broker id is cached in persistent_term per (service, group)
  # and invalidated on :not_coordinator_for_group /
  # :group_coordinator_not_available.
  defp coordinator_key(service_id, group),
    do: {__MODULE__, service_id, :coordinator, group}

  # Calls `fun` again while it fails because the group coordinator is not
  # ready, up to 5 seconds (Grada.Admin, Grada.committed/4)
  @doc false
  def retry_coordinator(fun, tries \\ @coordinator_retries) do
    case fun.() do
      {:error, reason} when tries > 0 ->
        if unwrap(reason) in @coordinator_errors do
          Process.sleep(@coordinator_backoff_ms)
          retry_coordinator(fun, tries - 1)
        else
          {:error, reason}
        end

      result ->
        result
    end
  end

  defp unwrap({:kafka_error, reason}), do: reason
  defp unwrap(reason), do: reason

  @doc false
  def invalidate_coordinator(service_id, group) do
    :persistent_term.erase(coordinator_key(service_id, group))
    :ok
  end

  @doc """
  Send a Kafka request to the group's coordinator broker (with cache + retry).
  Used by `Grada.Group.Coordinator` for Join/Sync/Heartbeat/Leave.
  """
  def send_to_coordinator(service_id, group, req, opts \\ []) do
    with_coordinator(service_id, group, fn conn ->
      conn =
        case Keyword.get(opts, :timeout) do
          nil -> conn
          timeout -> Map.put(conn, :timeout, timeout)
        end

      Grada.Connection.send_request(conn, req)
    end)
  end

  @doc false
  def get_cached_coordinator(service_id, group) do
    case :persistent_term.get(coordinator_key(service_id, group), :none) do
      :none ->
        case get_group_coordinator(service_id, group) do
          {:ok, %{id: id} = data} ->
            :persistent_term.put(coordinator_key(service_id, group), id)
            {:ok, data}

          error ->
            error
        end

      broker_id ->
        {:ok, %{id: broker_id}}
    end
  end

  defp coordinator_conn(service_id, group) do
    case get_cached_coordinator(service_id, group) do
      {:ok, %{id: broker_id}} ->
        {:ok,
         %{
           service_id: service_id,
           broker_id: broker_id,
           group: {:coordinator, group}
         }}

      error ->
        error
    end
  end

  # Run `fun.(conn)` against the group coordinator. On coordinator errors
  # (transport errors or Kafka-level coordinator errors in `{:ok, reply}`),
  # invalidate the cache and retry once with a fresh FindCoordinator.
  defp with_coordinator(service_id, group, fun, retried \\ false) do
    case coordinator_conn(service_id, group) do
      {:ok, conn} ->
        result = fun.(conn)
        stale_reason = stale_result(result, group)

        if stale_reason != nil and not retried do
          Logger.debug(
            "Grada coordinator for group #{inspect(group)} is stale (#{inspect(stale_reason)}); rediscovering"
          )

          invalidate_coordinator(service_id, group)
          with_coordinator(service_id, group, fun, true)
        else
          result
        end

      error ->
        error
    end
  end

  defp stale_result({:error, reason}, _group) do
    if stale_coordinator?(reason), do: reason
  end

  defp stale_result(reply, group) do
    err = coordinator_reply_error(reply, group)
    if err != nil and stale_coordinator?(err), do: err
  end

  defp coordinator_reply_error({:ok, %{error: error}}, _group) when not is_nil(error), do: error

  defp coordinator_reply_error({:ok, resp}, group) when is_map(resp) do
    case Map.get(resp, group) do
      %{error: error} when not is_nil(error) -> error
      error when is_atom(error) and error not in [nil, :ok] -> error
      _ -> nil
    end
  end

  defp coordinator_reply_error(_reply, _group), do: nil

  # The cached coordinator moved, or its broker is gone / unreachable
  defp stale_coordinator?(reason) do
    reason in [
      :not_coordinator_for_group,
      :group_coordinator_not_available,
      {:kafka_error, :not_coordinator_for_group},
      {:kafka_error, :group_coordinator_not_available},
      :broker_id_unknown,
      :no_brokers_found,
      :broker_not_found,
      :timeout,
      :process_not_found
    ] or Grada.Util.transport_error?(reason)
  end

  ## ===================================================================
  ## Public
  ## ===================================================================

  @spec list_groups(Grada.service_id()) ::
          %{group => protocol} | {:error, term()}

  @doc false
  def list_groups(service_id) do
    req = req_list_groups()

    case Grada.Connection.send_request(conn(service_id), req) do
      {:ok, %{error: error}} ->
        {:error, {:kafka_error, error}}

      {:ok, %{groups: groups}} ->
        {:ok, groups}

      {:error, error} ->
        {:error, error}
    end
  end

  @spec describe_group(Grada.service_id(), group) :: %{group => protocol()} | {:error, term()}

  @doc false
  def describe_group(service_id, group) do
    req = req_describe_groups(groups: [group])

    case Grada.Connection.send_request(conn(service_id), req) do
      {:ok, %{^group => %{error: error}}} ->
        {:error, {:kafka_error, error}}

      {:ok, %{^group => group_data}} ->
        {:ok, group_data}

      {:error, error} ->
        {:error, error}
    end
  end

  @spec get_group_coordinator(Grada.service_id(), group) ::
          {:ok, %{id: Grada.broker_id(), host: String.t(), port: integer}} | {:error, term}

  @doc false
  def get_group_coordinator(service_id, group) do
    req = req_group_coordinator(group: group)

    case Grada.Connection.send_request(conn(service_id), req) do
      {:ok, %{error: error}} ->
        {:error, {:kafka_error, error}}

      {:ok, data} ->
        {:ok, data}

      {:error, error} ->
        {:error, error}
    end
  end

  @spec join_group(Grada.service_id(), group, join_opts) :: any

  @doc false
  def join_group(service_id, group, opts) do
    req =
      req_join_group(
        group: group,
        timeout: Map.get(opts, :heartbeat_timeout, 180_000),
        member: "",
        proto_type: "consumer",
        protocols: [
          req_join_group_protocol(
            name: Map.get(opts, :protocol, "my_protocol"),
            metadata: Map.get(opts, :metadata, "my_metadata")
          )
        ]
      )

    Grada.Connection.send_request(conn(service_id), req)
  end

  @spec leave_group(Grada.service_id(), group, member) :: :ok

  @doc false
  def leave_group(service_id, group, member) do
    req = req_leave_group(group: group, member: member)

    case Grada.Connection.send_request(conn(service_id), req) do
      {:ok, %{error: error}} ->
        {:error, {:kafka_error, error}}

      {:ok, _} ->
        :ok

      {:error, error} ->
        {:error, error}
    end
  end

  @doc false
  def heartbeat_group(service_id, group, gen, member) do
    req = req_heartbeat(group: group, generation: gen, member: member)

    case Grada.Connection.send_request(conn(service_id), req) do
      {:ok, %{error: error}} ->
        {:error, {:kafka_error, error}}

      {:ok, _} ->
        :ok

      {:error, error} ->
        {:error, error}
    end
  end

  @doc """
  Fetch the committed offset for a topic-partition from the group coordinator.

  Returns:
  - `{:ok, metadata, offset}` when a committed offset exists
  - `{:ok, :no_offset}` when the group has never committed for this partition
    (Kafka returns offset `-1`, sometimes with `:unknown_topic_or_partition`)
  - `{:error, reason}` on failure
  """
  @spec offset_fetch(Grada.service_id(), group, String.t(), integer) ::
          {:ok, String.t() | nil, integer}
          | {:ok, :no_offset}
          | {:error, term}

  def offset_fetch(service_id, group, topic, partition) do
    req =
      req_offset_fetch(
        group: group,
        topics: [
          req_offset_fetch_topic(name: topic, partitions: [partition])
        ]
      )

    with_coordinator(service_id, group, fn conn ->
      case Grada.Connection.send_request(conn, req) do
        # v2+: an error of the whole group (a coordinator not ready yet)
        {:ok, %{error: error}} when not is_nil(error) ->
          parse_offset_fetch_partition(%{error: error})

        {:ok, %{topics: [%{partitions: [part]}]}} ->
          parse_offset_fetch_partition(part)

        {:ok, other} ->
          {:error, other}

        {:error, error} ->
          {:error, error}
      end
    end)
  end

  # No committed offset: Kafka uses offset -1; some brokers also set
  # :unknown_topic_or_partition on never-committed partitions.
  #
  # Clause order matters: coordinator errors first, then known "empty"
  # cases, then other errors, then success / offset:-1 without error.
  # Exposed for unit tests (`@doc false`).
  @doc false
  def parse_offset_fetch_partition(%{error: :not_coordinator_for_group}),
    do: {:error, :not_coordinator_for_group}

  def parse_offset_fetch_partition(%{error: :group_coordinator_not_available}),
    do: {:error, :group_coordinator_not_available}

  def parse_offset_fetch_partition(%{error: :unknown_topic_or_partition}),
    do: {:ok, :no_offset}

  def parse_offset_fetch_partition(%{error: error}),
    do: {:error, {:kafka_error, error}}

  def parse_offset_fetch_partition(%{offset: -1}),
    do: {:ok, :no_offset}

  def parse_offset_fetch_partition(%{offset: offset, metadata: meta}),
    do: {:ok, meta, offset}

  def parse_offset_fetch_partition(other),
    do: {:error, other}

  @doc """
  Commit an offset for a topic-partition to the group coordinator.

  Group members pass `generation:` and `member:` (Java commits with the
  current generation); without them the commit is made outside any generation,
  which Kafka only accepts while the group has no active members.
  """
  @spec offset_commit(
          Grada.service_id(),
          group,
          String.t(),
          integer,
          integer,
          String.t(),
          keyword
        ) :: :ok | {:error, term}

  def offset_commit(service_id, group, topic, partition, offset, meta, opts \\ []) do
    req =
      req_offset_commit(
        group: group,
        generation: Keyword.get(opts, :generation, -1),
        member: Keyword.get(opts, :member, ""),
        group_instance_id: Keyword.get(opts, :group_instance_id),
        topics: [
          req_offset_commit_topic(
            name: topic,
            partitions: [
              req_offset_commit_partition(
                partition: partition,
                offset: offset,
                metadata: meta
              )
            ]
          )
        ]
      )

    with_coordinator(service_id, group, fn conn ->
      case Grada.Connection.send_request(conn, req) do
        {:ok, [%{name: ^topic, partitions: [%{id: ^partition, error: error}]}]} ->
          case error do
            :not_coordinator_for_group ->
              {:error, :not_coordinator_for_group}

            :group_coordinator_not_available ->
              {:error, :group_coordinator_not_available}

            other ->
              {:error, {:kafka_error, other}}
          end

        {:ok, [%{name: ^topic, partitions: [%{id: ^partition}]}]} ->
          :ok

        {:error, error} ->
          {:error, error}

        other ->
          {:error, other}
      end
    end)
  end

  @doc """
  Fetches committed offsets for multiple `{topic, partition}` pairs in one request
  to the group coordinator.

  Returns `{:ok, %{{topic, partition} => {:ok, offset} | :no_offset | {:error, reason}}}`
  or `{:error, reason}` if the coordinator request itself failed.
  """
  @spec offset_fetch_many(Grada.service_id(), group(), [{String.t(), non_neg_integer()}]) ::
          {:ok,
           %{
             {String.t(), non_neg_integer()} => {:ok, integer()} | :no_offset | {:error, term()}
           }}
          | {:error, term()}
  def offset_fetch_many(_service_id, _group, []), do: {:ok, %{}}

  def offset_fetch_many(service_id, group, topic_partitions) when is_list(topic_partitions) do
    topics_req =
      topic_partitions
      |> Enum.uniq()
      |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
      |> Enum.map(fn {topic, parts} ->
        req_offset_fetch_topic(name: topic, partitions: parts)
      end)

    req = req_offset_fetch(group: group, topics: topics_req)

    with_coordinator(service_id, group, fn conn ->
      case Grada.Connection.send_request(conn, req) do
        {:ok, %{error: error}} when not is_nil(error) ->
          if error in [:not_coordinator_for_group, :group_coordinator_not_available],
            do: {:error, error},
            else: {:error, {:kafka_error, error}}

        {:ok, %{topics: resp_topics}} when is_list(resp_topics) ->
          parse_offset_fetch_many(resp_topics)

        {:ok, other} ->
          {:error, other}

        {:error, error} ->
          {:error, error}
      end
    end)
  end

  defp parse_offset_fetch_many(resp_topics) do
    entries =
      for %{name: topic, partitions: parts} <- resp_topics,
          %{id: partition} = part <- parts do
        {{topic, partition}, parse_offset_fetch_partition(part)}
      end

    case Enum.find_value(entries, fn
           {_tp, {:error, err}}
           when err in [:not_coordinator_for_group, :group_coordinator_not_available] ->
             err

           _ ->
             nil
         end) do
      nil ->
        results =
          Map.new(entries, fn
            {tp, {:ok, _meta, offset}} -> {tp, {:ok, offset}}
            {tp, {:ok, :no_offset}} -> {tp, :no_offset}
            {tp, {:error, reason}} -> {tp, {:error, reason}}
          end)

        {:ok, results}

      stale_err ->
        {:error, stale_err}
    end
  end

  @doc """
  Commits offsets for multiple `{topic, partition}` pairs in one request to the
  group coordinator.

  `offsets` may be a map `%{{topic, partition} => next_offset}` or an enumerable
  of `{{topic, partition}, next_offset}`. Returns
  `{:ok, %{{topic, partition} => :ok | {:error, reason}}}` or `{:error, reason}`.
  """
  @spec offset_commit_many(
          Grada.service_id(),
          group(),
          Enumerable.t(),
          keyword()
        ) ::
          {:ok, %{{String.t(), non_neg_integer()} => :ok | {:error, term()}}}
          | {:error, term()}
  def offset_commit_many(service_id, group, offsets, opts \\ []) do
    entries = Enum.to_list(offsets)

    if entries == [] do
      {:ok, %{}}
    else
      meta = Keyword.get(opts, :metadata, "")

      topics_req =
        entries
        |> Enum.group_by(fn {{topic, _p}, _off} -> topic end, fn {{_t, p}, off} -> {p, off} end)
        |> Enum.map(fn {topic, part_offsets} ->
          parts =
            for {p, off} <- part_offsets do
              req_offset_commit_partition(partition: p, offset: off, metadata: meta)
            end

          req_offset_commit_topic(name: topic, partitions: parts)
        end)

      req =
        req_offset_commit(
          group: group,
          generation: Keyword.get(opts, :generation, -1),
          member: Keyword.get(opts, :member, ""),
          group_instance_id: Keyword.get(opts, :group_instance_id),
          topics: topics_req
        )

      with_coordinator(service_id, group, fn conn ->
        case Grada.Connection.send_request(conn, req) do
          {:ok, resp_topics} when is_list(resp_topics) ->
            parse_offset_commit_many(resp_topics)

          {:error, error} ->
            {:error, error}

          other ->
            {:error, other}
        end
      end)
    end
  end

  defp parse_offset_commit_many(resp_topics) do
    entries =
      for %{name: topic, partitions: parts} <- resp_topics,
          %{id: partition} = part <- parts do
        err = Map.get(part, :error)
        {{topic, partition}, err}
      end

    case Enum.find_value(entries, fn
           {_tp, err}
           when err in [:not_coordinator_for_group, :group_coordinator_not_available] ->
             err

           _ ->
             nil
         end) do
      nil ->
        results =
          Map.new(entries, fn
            {tp, nil} -> {tp, :ok}
            {tp, err} -> {tp, {:error, {:kafka_error, err}}}
          end)

        {:ok, results}

      stale_err ->
        {:error, stale_err}
    end
  end
end

# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Group.Coordinator do
  @moduledoc """
  Consumer-group coordinator process (brod-style).

  Owns the JoinGroup / SyncGroup / Heartbeat / LeaveGroup
  lifecycle for one `(service_id, group_id)` membership. Partition workers
  are **not** started here — that is the job of the `Grada.Group.Member`
  callback module (typically `Grada.Group.Consumer`).

  ## Flow

  1. Discover group coordinator broker
  2. JoinGroup (with consumer protocol subscription)
  3. If leader: run the chosen assignor (`Grada.Group.Assignor`), SyncGroup with all members
  4. SyncGroup → notify member via `assignments_received/4`
  5. Heartbeat on an interval; rebalance on error

  Offsets are committed by the partition workers (`Grada.Consumer`), not here.

  ## Config keys

  * `:session_timeout_ms` — default `30_000`
  * `:rebalance_timeout_ms` — how long the coordinator waits for members to
    rejoin in a rebalance (JoinGroup v1+); default the session timeout
  * `:heartbeat_interval_ms` — default `3_000`
  * `:rejoin_delay_ms` — default `1_000`
  * `:partition_assignment_strategy` — assignors in order of preference,
    as Java's protocol names: `"range"`, `"roundrobin"` and
    `"cooperative-sticky"` (`Grada.Group.Assignor`); default
    `["range", "cooperative-sticky"]`, as Java
  * `:group_instance_id` — static membership (KIP-345): a restarted member
    with the same id gets its partitions back without a rebalance, if it
    returns within the session timeout; it does not leave the group when it
    stops
  """

  use GenServer
  require Logger
  import Grada.Requests

  alias Grada.Group.Protocol
  alias Grada.Group.Assignor

  @protocol_type "consumer"
  @default_session_timeout_ms 30_000
  @default_heartbeat_ms 3_000
  @default_rejoin_delay_ms 1_000
  # As Java 3.x and 4.x
  @default_strategies ["range", "cooperative-sticky"]
  @max_rejoin_delay_ms 10_000

  defstruct [
    :service_id,
    :group_id,
    :topics,
    :member_mod,
    :member_pid,
    :session_timeout_ms,
    :rebalance_timeout_ms,
    :heartbeat_interval_ms,
    :rejoin_delay_ms,
    :strategies,
    :group_instance_id,
    # the strategy the coordinator chose for this generation, and whether
    # the leader keeps the current assignment (a static leader that rejoined)
    protocol: nil,
    # the partitions assigned to this member, [{topic, [partition]}], and the
    # generation of the last completed SyncGroup (KIP-429, -1 before any)
    owned: [],
    owned_generation: -1,
    skip_assignment: false,
    member_id: "",
    leader_id: nil,
    generation_id: -1,
    in_group: false,
    members_meta: %{},
    # the leader's last assignment: {topics, %{topic => partition count}},
    # checked against the metadata (a topic that gained partitions or appeared)
    watched: nil,
    hb_timer: nil,
    stabilize_timer: nil
  ]

  @typedoc false
  @type t :: %__MODULE__{}

  ## ===================================================================
  ## Public API
  ## ===================================================================

  @doc """
  Start a group coordinator linked to the caller.

  `member_mod` must implement `Grada.Group.Member`. `member_pid` receives
  the assignment callbacks.
  """
  @spec start_link(Grada.service_id(), String.t(), [String.t()], module(), pid(), keyword()) ::
          GenServer.on_start()
  def start_link(service_id, group_id, topics, member_mod, member_pid, opts \\ []) do
    GenServer.start_link(
      __MODULE__,
      {service_id, group_id, topics, member_mod, member_pid, opts},
      opts |> Keyword.take([:name])
    )
  end

  @doc """
  Leaves the group (unless it is a static member, `:group_instance_id`)
  and stops the coordinator.
  """
  @spec stop(GenServer.server()) :: :ok
  def stop(coordinator) do
    GenServer.stop(coordinator, :normal, 45_000)
  end

  @doc "Joins the group again (a rebalance), for `reason`."
  @spec rejoin(GenServer.server(), term) :: :ok
  def rejoin(coordinator, reason), do: GenServer.cast(coordinator, {:rejoin, reason})

  @doc "Updates the subscribed topic list and triggers a rejoin when the set changed."
  @spec update_topics(GenServer.server(), [String.t()]) :: :ok
  def update_topics(coordinator, topics) when is_list(topics) do
    GenServer.cast(coordinator, {:update_topics, Enum.map(topics, &to_string/1)})
  end

  ## ===================================================================
  ## gen_server
  ## ===================================================================

  # Join errors that retrying does not fix (a member with another assignor
  # or session timeout than the group's, no ACL, a full group): fatal for
  # this member, as Java's exceptions from poll()
  @fatal_join_errors [
    :inconsistent_group_protocol,
    :invalid_group_id,
    :invalid_session_timeout,
    :group_authorization_failed,
    :group_max_size_reached
  ]

  # Heartbeat errors that end this member's generation: rejoin the group
  @rejoin_errors [:rebalance_in_progress, :illegal_generation, :unknown_member_id]

  defp strategies(strategies) do
    for s <- strategies do
      if s not in Assignor.strategies(),
        do: raise(ArgumentError, "unknown partition_assignment_strategy #{inspect(s)}")

      s
    end
  end

  @impl true
  def init({service_id, group_id, topics, member_mod, member_pid, opts}) do
    session_timeout = Keyword.get(opts, :session_timeout_ms, @default_session_timeout_ms)

    state = %__MODULE__{
      service_id: service_id,
      group_id: group_id,
      topics: Enum.map(topics, &to_string/1),
      member_mod: member_mod,
      member_pid: member_pid,
      session_timeout_ms: session_timeout,
      rebalance_timeout_ms: Keyword.get(opts, :rebalance_timeout_ms, session_timeout),
      heartbeat_interval_ms: Keyword.get(opts, :heartbeat_interval_ms, @default_heartbeat_ms),
      rejoin_delay_ms: Keyword.get(opts, :rejoin_delay_ms, @default_rejoin_delay_ms),
      strategies:
        strategies(Keyword.get(opts, :partition_assignment_strategy, @default_strategies)),
      group_instance_id: Keyword.get(opts, :group_instance_id)
    }

    # its member (the linked caller) stopping, or killed, makes it leave
    # the group and stop (terminate/2)
    Process.flag(:trap_exit, true)
    send(self(), {:stabilize, 0, :init})
    schedule_metadata_check(state)
    {:ok, state}
  end

  @impl true
  def handle_cast({:rejoin, reason}, state) do
    send(self(), {:stabilize, 0, reason})
    {:noreply, state}
  end

  def handle_cast({:update_topics, topics}, state) do
    topics = Enum.uniq(topics)

    cond do
      topics == [] ->
        Logger.warning("Grada group #{inspect(state.group_id)} ignored empty update_topics/2")

        {:noreply, state}

      MapSet.new(topics) == MapSet.new(state.topics) ->
        {:noreply, state}

      true ->
        send(self(), {:stabilize, 0, :topics_updated})
        {:noreply, %{state | topics: topics}}
    end
  end

  @impl true
  def handle_info({:stabilize, attempt, reason}, state) do
    Logger.info(
      "Grada group #{inspect(state.group_id)} stabilize (attempt=#{attempt} reason=#{inspect(reason)})"
    )

    state = cancel_timers(state)
    state = maybe_revoke(state, reason)
    state = maybe_reset_member_id(state, reason)
    state = %{state | in_group: false}

    case do_stabilize(state) do
      {:ok, state} ->
        state = schedule_heartbeat(state)
        {:noreply, state}

      {:error, :fenced_instance_id, state} ->
        fenced(state)

      {:error, error, state} when error in @fatal_join_errors ->
        fatal(state, error)

      # Like the Java client, keep trying while the group or its coordinator
      # is unavailable (broker down, coordinator moving), backing off to 10 s
      {:error, error, state} ->
        Logger.warning(
          "Grada group #{inspect(state.group_id)} join failed: #{inspect(error)}; retrying"
        )

        delay =
          if attempt == 0, do: 0, else: min(state.rejoin_delay_ms * attempt, @max_rejoin_delay_ms)

        timer = Process.send_after(self(), {:stabilize, attempt + 1, error}, delay)
        {:noreply, %{state | stabilize_timer: timer}}
    end
  end

  def handle_info(:heartbeat, state) do
    state = schedule_heartbeat(state)

    if state.in_group do
      case send_heartbeat(state) do
        :ok ->
          {:noreply, state}

        {:error, :fenced_instance_id} ->
          fenced(state)

        {:error, reason} when reason in @rejoin_errors ->
          Logger.warning(
            "Grada group #{inspect(state.group_id)} heartbeat error: #{inspect(reason)}; rebalancing"
          )

          send(self(), {:stabilize, 0, reason})
          {:noreply, %{state | in_group: false}}

        # As Java: a moved or unreachable coordinator does not end the
        # membership (the group is stored in Kafka); the next heartbeat finds
        # the new coordinator, and a session that expired meanwhile comes back
        # as unknown_member_id
        {:error, reason} ->
          Logger.info(
            "Grada group #{inspect(state.group_id)} heartbeat error: #{inspect(reason)}; " <>
              "retrying with the coordinator looked up again"
          )

          Grada.Groups.invalidate_coordinator(state.service_id, state.group_id)
          {:noreply, state}
      end
    else
      {:noreply, state}
    end
  end

  def handle_info({:EXIT, pid, _reason}, %{member_pid: pid} = state),
    do: {:stop, :normal, state}

  # As Java's leader: partitions added to a subscribed topic, or a subscribed
  # topic created after the assignment, start a rebalance so they are assigned
  def handle_info(:check_metadata, state) do
    schedule_metadata_check(state)

    case state.watched do
      {topics, partitions} when state.in_group ->
        current = partition_counts(state.service_id, topics)

        if current != partitions do
          Logger.info(
            "Grada group #{inspect(state.group_id)} partitions changed " <>
              "(#{inspect(partitions)} -> #{inspect(current)}); rebalancing"
          )

          send(self(), {:stabilize, 0, :metadata_changed})
        end

      _ ->
        :ok
    end

    {:noreply, state}
  end

  def handle_info(msg, state) do
    Logger.debug("Grada.Group.Coordinator unexpected info: #{inspect(msg)}")
    {:noreply, state}
  end

  # Another member joined with this group_instance_id: as Java's
  # FencedInstanceIdException, fatal for this member, which gives up its
  # partitions and stops (and, through the links, its subscribe/3 caller)
  defp fenced(state) do
    Logger.error(
      "Grada group #{inspect(state.group_id)} instance #{inspect(state.group_instance_id)} " <>
        "fenced by another member with the same group_instance_id; stopping"
    )

    state = revoke_assignments(state)
    {:stop, {:shutdown, :fenced_instance_id}, %{state | in_group: false}}
  end

  # The member gives up its partitions and stops with the reason (and,
  # through the links, its subscribe/3 caller or supervisor)
  defp fatal(state, error) do
    Logger.error(
      "Grada group #{inspect(state.group_id)} cannot join: #{inspect(error)}; stopping"
    )

    state = revoke_assignments(state)
    {:stop, {:shutdown, error}, %{state | in_group: false}}
  end

  @impl true
  def terminate(_reason, state) do
    _ = leave_group(state)
    :ok
  end

  ## ===================================================================
  ## Stabilize (join + sync)
  ## ===================================================================

  # On errors the state is kept: a member id the coordinator just assigned
  # must be reused, or the next join waits for that member's session to expire
  defp do_stabilize(state) do
    case join_group(state) do
      {:ok, state} ->
        # If the member died while JoinGroup was in flight, skip SyncGroup
        if Process.alive?(state.member_pid) do
          case sync_group(state) do
            {:ok, state} -> {:ok, %{state | in_group: true}}
            {:error, error} -> {:error, error, state}
          end
        else
          {:error, :member_down, state}
        end

      {:error, error, state} ->
        {:error, error, state}
    end
  end

  defp join_group(state) do
    # owned partitions for cooperative rebalancing (v2), as Java: report the
    # generation of the last completed SyncGroup, not an uncompleted JoinGroup
    subscription =
      if "cooperative-sticky" in state.strategies,
        do:
          Protocol.encode_subscription(
            state.topics,
            <<>>,
            state.owned,
            state.owned_generation
          ),
        else: Protocol.encode_subscription(state.topics)

    req =
      req_join_group(
        group: state.group_id,
        timeout: state.session_timeout_ms,
        rebalance_timeout: state.rebalance_timeout_ms,
        member: state.member_id || "",
        group_instance_id: state.group_instance_id,
        proto_type: @protocol_type,
        protocols:
          for(s <- state.strategies, do: req_join_group_protocol(name: s, metadata: subscription))
      )

    case Grada.Groups.send_to_coordinator(state.service_id, state.group_id, req,
           timeout: rebalance_request_timeout(state)
         ) do
      # JoinGroup v4+: a new member first gets its id, then joins with it
      {:ok, %{error: :member_id_required, id: member_id}} when state.member_id != member_id ->
        join_group(%{state | member_id: member_id})

      {:ok, %{error: error}} when not is_nil(error) ->
        {:error, error, state}

      {:ok, %{generation: gen, leader: leader, id: member_id, members_metadata: members_meta} = r} ->
        Logger.info(
          "Grada group #{inspect(state.group_id)} joined generation=#{gen} " <>
            "member=#{inspect(member_id)} leader=#{inspect(leader)} elected=#{leader == member_id} " <>
            "strategy=#{inspect(r.protocol)}"
        )

        state = %{
          state
          | generation_id: gen,
            protocol: r.protocol,
            skip_assignment: r.skip_assignment,
            leader_id: leader,
            member_id: member_id,
            members_meta: members_meta || %{}
        }

        {:ok, state}

      {:error, error} ->
        {:error, error, state}
    end
  end

  defp sync_group(state) do
    {assignments, watched} =
      cond do
        state.leader_id == state.member_id and not state.skip_assignment ->
          build_leader_assignments(state)

        state.leader_id == state.member_id and state.skip_assignment ->
          {[], state.watched || {state.topics, partition_counts(state.service_id, state.topics)}}

        true ->
          {[], nil}
      end

    state = %{state | watched: watched}

    req =
      req_sync_group(
        group: state.group_id,
        generation: state.generation_id,
        member: state.member_id,
        group_instance_id: state.group_instance_id,
        # v5+: checked against the group's, as Java does
        proto_type: @protocol_type,
        protocol: state.protocol,
        assignment: assignments
      )

    case Grada.Groups.send_to_coordinator(state.service_id, state.group_id, req,
           timeout: rebalance_request_timeout(state)
         ) do
      {:ok, %{error: error}} when not is_nil(error) ->
        {:error, error}

      {:ok, reply} ->
        topic_assignments = normalize_assignment(Map.get(reply, :assignment), state)

        with :ok <- notify_assignments_received(state, topic_assignments),
             do: {:ok, owned(state, topic_assignments)}

      {:error, error} ->
        {:error, error}
    end
  end

  # Cooperative (KIP-429): partitions this member gave up move only in the
  # next round, so it joins again right away
  defp owned(state, assignments) do
    owned =
      assignments
      |> Enum.group_by(& &1.topic, & &1.partition)
      |> Enum.map(fn {t, ps} -> {t, Enum.sort(ps)} end)

    given_up =
      for {t, ps} <- state.owned,
          p <- ps,
          not Enum.any?(assignments, &(&1.topic == t and &1.partition == p)),
          do: {t, p}

    if state.protocol == "cooperative-sticky" and given_up != [],
      do: send(self(), {:stabilize, 0, :partitions_given_up})

    %{state | owned: owned, owned_generation: state.generation_id}
  end

  defp build_leader_assignments(state) do
    members_meta = state.members_meta || %{}

    # Each member's subscription: topics, and for cooperative-sticky the
    # partitions it owns and their generation
    member_topics =
      members_meta
      |> Enum.map(fn {member_id, meta_bin} ->
        case Protocol.decode_subscription(meta_bin) do
          {:ok, %{topics: ts, owned: owned, generation: gen}} -> {member_id, ts, owned, gen}
          _ -> {member_id, state.topics, [], -1}
        end
      end)

    # Ensure we include ourselves if members_meta is empty (single member)
    member_topics =
      if member_topics == [] do
        [{state.member_id, state.topics, state.owned, state.generation_id}]
      else
        member_topics
      end

    all_topics =
      member_topics
      |> Enum.flat_map(&elem(&1, 1))
      |> Enum.uniq()

    partitions = partition_counts(state.service_id, all_topics)
    assignment_map = Assignor.assign(state.protocol, member_topics, partitions)

    assignments =
      Enum.map(assignment_map, fn {member_id, topic_parts} ->
        bin = Protocol.encode_assignment(topic_parts)

        req_sync_group_assignment(
          member: member_id,
          assignment: bin
        )
      end)

    {assignments, {all_topics, partitions}}
  end

  defp normalize_assignment(nil, _state), do: []

  defp normalize_assignment(%{topic_partitions: tps}, _state) when is_list(tps) do
    for {topic, partitions} <- tps,
        partition <- partitions do
      %{topic: topic, partition: partition, begin_offset: :undefined}
    end
  end

  defp normalize_assignment(bin, state) when is_binary(bin) do
    case Protocol.decode_assignment(bin) do
      {:ok, decoded} -> normalize_assignment(decoded, state)
      _ -> []
    end
  end

  defp normalize_assignment(%{partitions: partitions} = ass, state)
       when is_list(partitions) do
    # Legacy decode shape (flat partition ids) — treat as first subscribed topic
    topic = List.first(state.topics)

    if topic do
      for p <- partitions do
        %{topic: topic, partition: p, begin_offset: :undefined}
      end
    else
      []
    end
    |> then(fn list ->
      _ = ass
      list
    end)
  end

  defp normalize_assignment(_, _), do: []

  # A member that did not take its assignment must not stay in the group as
  # if it had: the error makes stabilize rejoin (otherwise its partitions
  # would never be consumed)
  defp notify_assignments_received(state, assignments) do
    state.member_mod.assignments_received(
      state.member_pid,
      state.member_id,
      state.generation_id,
      assignments
    )

    :ok
  catch
    kind, reason ->
      Logger.error("assignments_received failed: #{inspect(kind)}:#{inspect(reason)}")
      {:error, :assignment_failed}
  end

  # JoinGroup/SyncGroup are held by the broker until the rebalance completes
  # (up to the rebalance timeout); Java waits rebalance.timeout.ms + 5 s
  defp rebalance_request_timeout(state), do: state.rebalance_timeout_ms + 5_000

  # Errors that end this member's generation: its partitions are lost
  @lost_errors [
    :unknown_member_id,
    :illegal_generation,
    :fenced_instance_id,
    :max_poll_interval_exceeded
  ]

  # Eager rebalance: every partition is given up before joining. Cooperative
  # (KIP-429): the member keeps consuming them, unless it lost its membership.
  defp maybe_revoke(%{protocol: "cooperative-sticky"} = state, reason)
       when reason not in @lost_errors,
       do: state

  defp maybe_revoke(state, _reason), do: revoke_assignments(state)

  defp revoke_assignments(state) do
    try do
      state.member_mod.assignments_revoked(state.member_pid)
    catch
      _, _ -> :ok
    end

    %{state | owned: [], owned_generation: -1}
  end

  ## ===================================================================
  ## Heartbeat / leave
  ## ===================================================================

  defp send_heartbeat(state) do
    req =
      req_heartbeat(
        group: state.group_id,
        generation: state.generation_id,
        member: state.member_id,
        group_instance_id: state.group_instance_id
      )

    case Grada.Groups.send_to_coordinator(state.service_id, state.group_id, req) do
      {:ok, %{error: error}} when not is_nil(error) ->
        {:error, error}

      {:ok, _} ->
        :ok

      {:error, error} ->
        {:error, error}
    end
  end

  defp leave_group(%{member_id: id}) when id in [nil, ""], do: :ok

  # A static member keeps its place for the session timeout (as Java)
  defp leave_group(%{group_instance_id: id}) when id != nil, do: :ok

  defp leave_group(state) do
    req = req_leave_group(group: state.group_id, member: state.member_id)

    case Grada.Groups.send_to_coordinator(state.service_id, state.group_id, req) do
      {:ok, _} -> :ok
      {:error, _} -> :ok
    end
  end

  # As Java: only an unknown member id is dropped; a moved or unavailable
  # coordinator still knows this member (the group state is in Kafka)
  defp maybe_reset_member_id(state, :max_poll_interval_exceeded) do
    _ = leave_group(state)
    %{state | member_id: ""}
  end

  defp maybe_reset_member_id(state, :unknown_member_id) do
    Grada.Groups.invalidate_coordinator(state.service_id, state.group_id)
    %{state | member_id: ""}
  end

  defp maybe_reset_member_id(state, reason)
       when reason in [:not_coordinator_for_group, :group_coordinator_not_available] do
    Grada.Groups.invalidate_coordinator(state.service_id, state.group_id)
    state
  end

  defp maybe_reset_member_id(state, {:error, r}), do: maybe_reset_member_id(state, r)
  defp maybe_reset_member_id(state, _), do: state

  # Partition counts in the cached metadata, refreshing once when any subscribed
  # topic is absent from the service cache (e.g. a shared client whose metadata
  # predated topic creation).
  defp partition_counts(service_id, topics) do
    cached = cached_partition_counts(service_id, topics)

    if map_size(cached) < length(Enum.uniq(topics)) and
         Grada.ServiceSup.get_pid(service_id) != nil do
      _ = Grada.update_metadata(service_id)
      cached_partition_counts(service_id, topics)
    else
      cached
    end
  end

  defp cached_partition_counts(service_id, topics) do
    for topic <- topics,
        {:ok, n} <- [Grada.get_partitions(service_id, topic)],
        into: %{},
        do: {topic, n}
  end

  defp schedule_metadata_check(state) do
    interval =
      case Grada.Config.get_config(state.service_id) do
        %{metadata_max_age_ms: ms} when is_integer(ms) -> ms
        _ -> 30_000
      end

    Process.send_after(self(), :check_metadata, interval)
  end

  defp schedule_heartbeat(state) do
    if state.hb_timer, do: Process.cancel_timer(state.hb_timer)
    t = Process.send_after(self(), :heartbeat, state.heartbeat_interval_ms)
    %{state | hb_timer: t}
  end

  defp cancel_timers(state) do
    if state.hb_timer, do: Process.cancel_timer(state.hb_timer)
    if state.stabilize_timer, do: Process.cancel_timer(state.stabilize_timer)
    %{state | hb_timer: nil, stabilize_timer: nil}
  end
end

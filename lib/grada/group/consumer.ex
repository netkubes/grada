# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Group.Consumer do
  @moduledoc """
  High-level consumer-group consumer (`brod_group_subscriber_v2` style).

  Starts a `Grada.Group.Coordinator` and, for each assigned topic-partition,
  a `Grada.Consumer` worker that uses `start_at: :committed` against the group
  id (so rebalances resume from committed offsets).

  Message handling uses the same callbacks as partition consumers:

  * `service_id.handle_record/1`
  * `service_id.after_poll/3`

  With `enable_auto_commit` (default `true`, as Java), each worker commits
  its position at most every `auto_commit_interval_ms` (default `5_000`)
  after a delivery, and when it stops. When `after_poll` returns `:commit`
  (or `handle_record` does), the worker also commits synchronously
  (OffsetCommit to the group coordinator), so a rebalance resumes from the
  last committed offset.

  Partitions without a committed offset start at the log end by default
  (`auto_offset_reset: :latest`); pass `auto_offset_reset: :earliest` to start
  at the beginning. With `rebalance_listener: pid` (the Java
  `ConsumerRebalanceListener`), that process receives
  `{:grada_rebalance, consumer_pid, :partitions_assigned | :partitions_revoked,
  [{topic, partition}]}` on every rebalance.

  ## Example

      {:ok, pid} =
        Grada.Group.Consumer.start_link(
          MyClient,
          group_id: "orders-cg",
          topics: ["orders", "payments"]
        )
  """

  use GenServer
  require Logger

  @behaviour Grada.Group.Member

  # Java's max.poll.interval.ms default
  @max_poll_interval_ms 300_000
  # Java's auto.commit.interval.ms default
  @auto_commit_interval_ms 5_000

  defstruct [
    :service_id,
    :group_id,
    :topics,
    :coordinator,
    :generation_id,
    :auto_offset_reset,
    :rebalance_listener,
    :group_instance_id,
    :max_poll_interval_ms,
    :rebalance_timeout_ms,
    # nil without enable_auto_commit
    :auto_commit_interval_ms,
    # the partitions of this generation, with or without a worker
    assigned: MapSet.new(),
    # %{ {topic, partition} => pid }
    workers: %{},
    # %{ {topic, partition} => atomics }: when each worker last made progress
    progress: %{},
    member_id: nil
  ]

  ## ===================================================================
  ## API
  ## ===================================================================

  @typedoc "Options of `start_link/2` and `Grada.subscribe/3`."
  @type start_opt ::
          {:group_id, String.t()}
          | {:topics, [String.t()]}
          | {:session_timeout_ms, pos_integer}
          | {:heartbeat_interval_ms, pos_integer}
          | {:enable_auto_commit, boolean}
          | {:auto_commit_interval_ms, pos_integer}
          | {:rebalance_timeout_ms, pos_integer}
          | {:partition_assignment_strategy, [String.t()]}
          | {:group_instance_id, String.t()}
          | {:max_poll_interval_ms, pos_integer}
          | {:auto_offset_reset, :earliest | :latest}
          | {:rebalance_listener, pid}
          | {:rejoin_delay_ms, pos_integer}
          | {:name, GenServer.name()}

  @doc """
  Starts a group member linked to the caller; `Grada.subscribe/3` calls it
  with the service `group_id` as default. Takes the options of
  `Grada.subscribe/3` (among them `:enable_auto_commit`, default `true`, and
  `:auto_commit_interval_ms`, default `5_000`) plus `:topics`, the
  `Grada.Group.Coordinator` ones (`:rebalance_timeout_ms`,
  `:partition_assignment_strategy`, `:group_instance_id`), and
  `:max_poll_interval_ms` (default `300_000`):
  a worker that makes no progress for that long makes the member leave
  and rejoin, as Java's `max.poll.interval.ms`.
  """
  @spec start_link(Grada.service_id(), [start_opt]) :: GenServer.on_start()
  def start_link(service_id, opts) do
    {name_opts, opts} = Keyword.split(opts, [:name])
    GenServer.start_link(__MODULE__, {service_id, opts}, name_opts)
  end

  @doc "Stops the workers and leaves the group, as `Grada.unsubscribe/1`."
  @spec stop(GenServer.server()) :: :ok
  def stop(pid), do: GenServer.stop(pid, :normal)

  @doc false
  def get_workers(pid), do: GenServer.call(pid, :get_workers)

  @doc false
  def get_all(service_id),
    do: for({pid, _group_id} <- Grada.Util.cache_values({__MODULE__, service_id}), do: pid)

  ## ===================================================================
  ## Grada.Group.Member callbacks
  ## ===================================================================

  @impl Grada.Group.Member
  def assignments_received(pid, member_id, generation_id, assignments) do
    GenServer.call(pid, {:assignments_received, member_id, generation_id, assignments}, 60_000)
  end

  @impl Grada.Group.Member
  def assignments_revoked(pid) do
    GenServer.call(pid, :assignments_revoked, 60_000)
  end

  ## ===================================================================
  ## gen_server
  ## ===================================================================

  @impl true
  def init({service_id, opts}) do
    group_id = Keyword.fetch!(opts, :group_id) |> to_string()
    topics = opts |> Keyword.fetch!(:topics) |> Enum.map(&to_string/1)

    if topics == [] do
      {:stop, :no_topics}
    else
      state = %__MODULE__{
        service_id: service_id,
        group_id: group_id,
        topics: topics,
        auto_offset_reset: Keyword.get(opts, :auto_offset_reset, :latest),
        rebalance_listener: Keyword.get(opts, :rebalance_listener),
        group_instance_id: Keyword.get(opts, :group_instance_id),
        max_poll_interval_ms: Keyword.get(opts, :max_poll_interval_ms, @max_poll_interval_ms),
        rebalance_timeout_ms:
          Keyword.get(opts, :rebalance_timeout_ms, Keyword.get(opts, :session_timeout_ms, 10_000)),
        auto_commit_interval_ms:
          if(Keyword.get(opts, :enable_auto_commit, true),
            do: Keyword.get(opts, :auto_commit_interval_ms, @auto_commit_interval_ms)
          )
      }

      # terminate/2 also runs when the supervisor stops this member, so it
      # leaves the group and the others get its partitions at once, not
      # after the session timeout
      Process.flag(:trap_exit, true)
      schedule_poll_check(state)
      # found by Grada.status/1
      Grada.Util.cache_store({__MODULE__, service_id}, group_id)

      coord_opts =
        Keyword.take(opts, [
          :session_timeout_ms,
          :heartbeat_interval_ms,
          :rejoin_delay_ms,
          :rebalance_timeout_ms,
          :partition_assignment_strategy,
          :group_instance_id
        ])

      {:ok, coord} =
        Grada.Group.Coordinator.start_link(
          service_id,
          group_id,
          topics,
          __MODULE__,
          self(),
          coord_opts
        )

      {:ok, %{state | coordinator: coord}}
    end
  end

  @impl true
  def handle_call(:get_workers, _from, state) do
    {:reply, state.workers, state}
  end

  def handle_call(:status, _from, state) do
    status = %{
      group_id: state.group_id,
      topics: state.topics,
      member_id: state.member_id,
      group_instance_id: state.group_instance_id,
      generation_id: state.generation_id,
      assignment: state.workers |> Map.keys() |> Enum.sort()
    }

    {:reply, {:ok, status}, state}
  end

  def handle_call({:assignments_received, member_id, generation_id, assignments}, _from, state) do
    Logger.info(
      "Grada.Group.Consumer #{inspect(state.group_id)} generation=#{generation_id} " <>
        "assignments=#{length(assignments)}"
    )

    # The partitions this member keeps (cooperative rebalance) carry on with
    # the new generation; the others stop, the new ones start
    new_tps = MapSet.new(assignments, &{&1.topic, &1.partition})
    {kept, gone} = Map.split_with(state.workers, fn {tp, _pid} -> MapSet.member?(new_tps, tp) end)
    # those given up commit with the new generation as they stop (auto-commit)
    for {_tp, pid} <- gone, do: Grada.Consumer.set_generation(pid, generation_id, member_id)

    stop_workers(gone, stop_timeout(state))
    if map_size(gone) > 0, do: notify(state, :partitions_revoked, Map.keys(gone))

    for {_tp, pid} <- kept,
        do: Grada.Consumer.set_generation(pid, generation_id, member_id)

    added =
      for %{topic: t, partition: p} = a <- assignments, not Map.has_key?(kept, {t, p}), do: a

    {workers, progress} =
      Enum.reduce(added, {kept, Map.take(state.progress, Map.keys(kept))}, fn assignment, acc ->
        %{topic: topic, partition: partition} = assignment
        {workers, progress} = acc
        tp = {topic, partition}
        ref = :atomics.new(1, signed: true)
        :atomics.put(ref, 1, System.monotonic_time(:millisecond))

        case start_worker(state, generation_id, member_id, topic, partition, ref) do
          {:ok, pid} ->
            {Map.put(workers, tp, pid), Map.put(progress, tp, ref)}

          {:error, reason} ->
            Logger.error("Failed to start group worker #{topic}:#{partition}: #{inspect(reason)}")
            restart_later(tp, generation_id, 0)
            acc
        end
      end)

    notify(state, :partitions_assigned, Enum.map(added, &{&1.topic, &1.partition}))

    Grada.Telemetry.execute(
      [:group, :assigned],
      %{assigned: length(added), revoked: map_size(gone)},
      %{service: state.service_id, group_id: state.group_id, generation_id: generation_id}
    )

    state = %{state | workers: workers, progress: progress, assigned: new_tps}
    {:reply, :ok, %{state | generation_id: generation_id, member_id: member_id}}
  end

  def handle_call(:assignments_revoked, _from, state) do
    Logger.info("Grada.Group.Consumer #{inspect(state.group_id)} assignments revoked")
    # No call back into the coordinator here: it is blocked waiting for this
    # reply. Workers commit their own offsets (:commit) before they stop.
    revoked = MapSet.to_list(state.assigned)
    state = stop_all_workers(state)
    # as Java, nothing to report before the first generation
    if state.generation_id != nil, do: notify(state, :partitions_revoked, revoked)
    {:reply, :ok, %{state | generation_id: nil, progress: %{}, assigned: MapSet.new()}}
  end

  @impl true
  # A worker that stopped by itself (it crashed, or Grada.Consumer.stop/2) is
  # started again while its partition is assigned here: the partition stays
  # this member's in the group, and nobody else would consume it
  def handle_info({:DOWN, _ref, :process, pid, reason}, state) do
    {down, workers} = Map.split_with(state.workers, fn {_tp, w} -> w == pid end)

    if not Grada.Config.paused?(state.service_id, :consumers) do
      for {tp, _} <- down do
        Logger.warning(
          "Grada.Group.Consumer worker #{inspect(tp)} (#{inspect(pid)}) down: #{inspect(reason)}; " <>
            "starting it again"
        )

        restart_later(tp, state.generation_id, 0)
      end
    end

    {:noreply, %{state | workers: workers, progress: Map.drop(state.progress, Map.keys(down))}}
  end

  def handle_info({:restart_worker, {topic, partition} = tp, generation_id, attempt}, state) do
    if generation_id == state.generation_id and MapSet.member?(state.assigned, tp) and
         not Map.has_key?(state.workers, tp) and
         not Grada.Config.paused?(state.service_id, :consumers) do
      ref = :atomics.new(1, signed: true)
      :atomics.put(ref, 1, System.monotonic_time(:millisecond))

      case start_worker(state, generation_id, state.member_id, topic, partition, ref) do
        {:ok, pid} ->
          state = %{
            state
            | workers: Map.put(state.workers, tp, pid),
              progress: Map.put(state.progress, tp, ref)
          }

          {:noreply, state}

        {:error, reason} ->
          Logger.error(
            "Failed to start group worker #{topic}:#{partition}: #{inspect(reason)}; retrying"
          )

          restart_later(tp, generation_id, attempt + 1)
          {:noreply, state}
      end
    else
      {:noreply, state}
    end
  end

  # As Java's max.poll.interval.ms: a worker stuck in its callbacks for
  # that long is stopped and this member joins again; the rebalance gives
  # the partition to a new worker, here or in another member
  def handle_info(:check_poll, state) do
    now = System.monotonic_time(:millisecond)

    stuck =
      for {tp, ref} <- state.progress,
          now - :atomics.get(ref, 1) > state.max_poll_interval_ms,
          do: tp

    state =
      if stuck != [] do
        Logger.warning(
          "Grada.Group.Consumer #{inspect(state.group_id)} #{inspect(stuck)} made no progress " <>
            "in max_poll_interval_ms (#{state.max_poll_interval_ms}); joining the group again"
        )

        stop_workers(Map.take(state.workers, stuck), stop_timeout(state))
        notify(state, :partitions_revoked, stuck)
        Grada.Group.Coordinator.rejoin(state.coordinator, :max_poll_interval_exceeded)

        %{
          state
          | workers: Map.drop(state.workers, stuck),
            progress: Map.drop(state.progress, stuck)
        }
      else
        state
      end

    schedule_poll_check(state)
    {:noreply, state}
  end

  # The coordinator stopped (it is linked): this member stops with it
  def handle_info({:EXIT, pid, reason}, %{coordinator: pid} = state),
    do: {:stop, reason, %{state | coordinator: nil}}

  # the workers are linked (Grada.Consumer): their exits come as :DOWN too
  def handle_info({:EXIT, _pid, _reason}, state), do: {:noreply, state}

  def handle_info(msg, state) do
    Logger.debug("Grada.Group.Consumer unexpected: #{inspect(msg)}")
    {:noreply, state}
  end

  # The coordinator is not waited for: it may be waiting for this member
  # (assignments_received/4 in a rebalance). It sees this member exit, as
  # when it is killed, and leaves the group (Grada.Group.Coordinator).
  @impl true
  def terminate(_reason, state) do
    _ = stop_all_workers(state)
    :ok
  end

  ## ===================================================================
  ## Workers
  ## ===================================================================

  # {:grada_rebalance, self(), :partitions_assigned | :partitions_revoked, [{topic, partition}]}
  # As Java's ConsumerRebalanceListener: :partitions_assigned after every
  # rebalance, even with none; :partitions_revoked before an eager rebalance,
  # and in a cooperative one only when some are given up
  defp notify(%{rebalance_listener: nil}, _event, _tps), do: :ok

  defp notify(%{rebalance_listener: pid}, event, tps),
    do: send(pid, {:grada_rebalance, self(), event, tps})

  defp restart_later(tp, generation_id, attempt) do
    delay = min(1_000 * Bitwise.bsl(1, min(attempt, 5)), 30_000)
    Process.send_after(self(), {:restart_worker, tp, generation_id, attempt}, delay)
  end

  defp schedule_poll_check(state),
    do: Process.send_after(self(), :check_poll, max(div(state.max_poll_interval_ms, 4), 100))

  defp start_worker(state, generation_id, member_id, topic, partition, progress) do
    opts = [
      progress: progress,
      start_at: :committed,
      generation_id: generation_id,
      member_id: member_id,
      group_instance_id: state.group_instance_id,
      auto_offset_reset: state.auto_offset_reset,
      group_id: state.group_id,
      auto_commit_interval_ms: state.auto_commit_interval_ms,
      # the worker is this member's (one per partition in a service) and
      # goes down with it
      member: self()
    ]

    case Grada.Consumer.start(state.service_id, topic, partition, opts) do
      {:ok, pid} ->
        Process.monitor(pid)
        {:ok, pid}

      other ->
        other
    end
  end

  # Synchronous, so a partition reassigned to this member does not find the
  # old worker still registered (Grada.Consumer.start/4 would return it).
  # A worker blocked on an unreachable broker gets 2 s, then is killed: it
  # commits before fetching again, so nothing committed is lost, and the
  # rebalance must not wait for its request timeout.
  defp stop_all_workers(state) do
    stop_workers(state.workers, stop_timeout(state))
    %{state | workers: %{}}
  end

  defp stop_timeout(state) do
    max(2_000, min(div(state.rebalance_timeout_ms || 10_000, 2), 10_000))
  end

  defp stop_workers(workers, timeout) do
    workers
    |> Enum.map(fn {_tp, pid} -> Task.async(fn -> stop_worker(pid, timeout) end) end)
    |> Task.await_many(timeout + 2_000)
  end

  defp stop_worker(pid, timeout) do
    ref = Process.monitor(pid)
    GenServer.cast(pid, :do_stop)

    receive do
      {:DOWN, ^ref, :process, _, _} -> :ok
    after
      timeout ->
        Process.exit(pid, :kill)

        receive do
          {:DOWN, ^ref, :process, _, _} -> :ok
        end
    end
  end
end

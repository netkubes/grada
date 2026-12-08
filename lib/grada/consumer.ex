# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Consumer do
  @moduledoc """
  Consumer for a single topic-partition.

  The fetcher of its leader (`Grada.Fetcher`, one per broker) fetches the
  partition with the others of that broker and hands this process the
  partition's records undecoded; for each delivery it:

  1. calls `c:Grada.handle_record/1` for every record (or
     `c:Grada.handle_records/3` for each record batch)
  2. calls `c:Grada.after_poll/3` once per delivery
  3. commits to its group when a callback returns `:commit`

  A group worker (`Grada.Group.Consumer`, with `enable_auto_commit`) also
  commits its position at most every `auto_commit_interval_ms` after a
  delivery, and when it stops, as Java's `enable.auto.commit`.

  Start positions: `:earliest`, `:latest` (default), `:committed`, or an
  absolute offset. With `:committed`, `:auto_offset_reset` (`:latest` by
  default, or `:earliest`) chooses where to start when the group has no
  committed offset.
  Leadership and offset-out-of-range errors recover in-process.

  Configured consumers are (re)started by `Grada.Service` after each
  metadata refresh. See the [Consuming](consuming.html) guide.
  """
  use GenServer
  require Logger

  # Brief pause before retrying after leadership / offset recovery.
  @recovery_delay_ms 1_000

  # How often a paused consumer checks whether it was resumed
  @paused_poll_ms 100

  # An idle consumer hibernates: a process that receives nothing runs no GC,
  # and the garbage of decoding its last delivery (most of its heap) would
  # stay; with 1 000 partitions that is about 150 MB
  @hibernate_after_ms 1_000

  alias __MODULE__

  @typedoc "Options of `start/4`."
  @type start_opt ::
          {:start_at, :latest | :earliest | :committed | integer}
          | {:auto_offset_reset, :earliest | :latest}
          | {:group_id, String.t()}
          # set by Grada.Group.Consumer for its workers
          | {:generation_id, integer}
          | {:member_id, String.t()}
          | {:group_instance_id, String.t() | nil}
          | {:progress, :atomics.atomics_ref()}
          | {:auto_commit_interval_ms, pos_integer | nil}
          | {:member, pid}

  #  @spec find(Grada.service_id(), Grada.topic(), Grada.partition()) :: pid | nil
  #  def find(service_id, topic, partition),
  #    do: Grada.Util.reg_whereis(id(service_id, topic, partition))

  @doc """
  Starts a consumer for one partition (Java `assign`), besides those of the
  `:assign` config; returns the running one if there is one.

  Options: `:start_at` (`:latest` by default, `:earliest`, `:committed` or
  an offset), `:auto_offset_reset` and `:group_id` (for `:committed` and
  `:commit`; default the service `group_id`).

  Unlike the configured ones, it is not restarted if it stops. With a
  `:member` (a group member's worker), it returns
  `{:error, {:already_consumed, pid}}` if another consumer of the service
  has the partition.

      {:ok, _pid} = Grada.Consumer.start(MyClient, "events", 0, start_at: :earliest)
  """
  @spec start(Grada.service_id(), Grada.topic(), Grada.partition(), [start_opt]) ::
          {:ok, pid} | {:error, term}
  def start(service_id, topic, partition, opts \\ []) do
    spec = %{
      id: {:consumer, topic, partition},
      start: {__MODULE__, :start_link, [service_id, topic, partition, opts]},
      restart: :temporary,
      shutdown: 5000,
      type: :worker,
      modules: [__MODULE__]
    }

    case Grada.ConsumerSup.add_child(service_id, spec) do
      {:ok, pid} -> {:ok, pid}
      {:error, {:already_started, pid}} -> running(service_id, topic, partition, pid, opts)
      {:error, error} -> {:error, error}
    end
  end

  # One consumer per partition in a service: a group member's worker is its
  # own, never one of another group or of assign
  defp running(service_id, topic, partition, pid, opts) do
    case Keyword.get(opts, :member) do
      nil ->
        {:ok, pid}

      member ->
        case Registry.lookup(Grada.ProcReg, id(service_id, topic, partition)) do
          [{^pid, ^member}] -> {:ok, pid}
          _ -> {:error, {:already_consumed, pid}}
        end
    end
  end

  @doc false
  def get_info(service_id, topic, partition),
    do: GenServer.call(via(service_id, topic, partition), :get_info, 30_000)

  @doc """
  The partition's consumer continues from `offset` (Java `seek()`): a fetch
  in flight from the old position is dropped.

  It does not wait for the consumer: a delivery being processed finishes
  first, and it can be called from the partition's own callbacks. Returns
  `{:error, :consumer_not_found}` if the partition has no consumer.
  """
  @spec seek(Grada.service_id(), Grada.topic(), Grada.partition(), Grada.offset()) ::
          :ok | {:error, :consumer_not_found}
  def seek(service_id, topic, partition, offset),
    do: cast(service_id, topic, partition, {:seek, offset})

  @doc false
  # A group worker that keeps its partition in a cooperative rebalance
  # commits with the new generation
  # (a cast: a worker busy in its callbacks must not block the rebalance; it
  # takes the generation before its next commit)
  def set_generation(pid, generation_id, member_id),
    do: GenServer.cast(pid, {:generation, generation_id, member_id})

  @doc """
  Stops (`true`) or restarts (`false`) fetching the partition (Java `pause()`
  and `resume()`): while paused nothing of it reaches the callbacks, and it
  continues from where it was.

  As `seek/4`, it does not wait for the consumer and returns
  `{:error, :consumer_not_found}` if the partition has no consumer.
  """
  @spec pause(Grada.service_id(), Grada.topic(), Grada.partition(), boolean) ::
          :ok | {:error, :consumer_not_found}
  def pause(service_id, topic, partition, paused \\ true),
    do: cast(service_id, topic, partition, {:pause, paused})

  # A cast, not a call: the consumer runs the callbacks, which may be long
  # or be the caller
  defp cast(service_id, topic, partition, msg) do
    case Grada.Util.reg_whereis(id(service_id, topic, partition)) do
      nil -> {:error, :consumer_not_found}
      pid -> GenServer.cast(pid, msg)
    end
  end

  @doc false
  def start_link(service_id, topic, partition, opts) do
    # a group worker registers with its member (start/4)
    name =
      case Keyword.get(opts, :member) do
        nil -> via(service_id, topic, partition)
        member -> {:via, Registry, {Grada.ProcReg, id(service_id, topic, partition), member}}
      end

    GenServer.start_link(__MODULE__, [service_id, topic, partition, opts],
      name: name,
      hibernate_after: @hibernate_after_ms
    )
  end

  @doc """
  Stops the consumers of every partition of a topic, without waiting.
  Configured ones (`:assign`) start again with the next metadata refresh,
  and those of a group member at once.
  """
  @spec stop(Grada.service_id(), Grada.topic()) :: :ok
  def stop(service_id, topic) do
    for {t, _partition, pid} <- get_all(service_id), t == topic, do: GenServer.cast(pid, :do_stop)
    :ok
  end

  defp via(service_id, topic, partition), do: Grada.Util.reg_via(id(service_id, topic, partition))

  defp id(service_id, topic, partition), do: {__MODULE__, service_id, topic, partition}

  @doc false
  def get_all(),
    do:
      Enum.sort(
        for(
          {pid, {service_id, topic, partition}} <- Grada.Util.cache_values(__MODULE__),
          do: {service_id, topic, partition, pid}
        )
      )

  @doc false
  def get_all(service_id),
    do:
      for({id, topic, partition, pid} <- get_all(), id == service_id, do: {topic, partition, pid})

  @doc """
  Pauses the consumers of a service (`Grada.pause/3`) and stops them,
  waiting up to 30 seconds.

  Call `Grada.pause(service_id, :consumers, false)` to resume: configured
  consumers start again with the next metadata refresh.
  """
  @spec stop_all(Grada.service_id()) :: :ok | {:error, :consumer_stop_timeout}
  def stop_all(service_id) do
    Grada.Config.set_paused(service_id, :consumers, true)
    for {_, _, pid} <- get_all(service_id), do: GenServer.cast(pid, :do_stop)
    wait_stop_all(service_id, 30)
  end

  defp wait_stop_all(service_id, tries) when tries > 0 do
    case get_all(service_id) do
      [] ->
        Logger.info("all consumers are stopped")
        :ok

      consumers ->
        Logger.info("consumers still active: #{length(consumers)}")
        Process.sleep(1000)
        wait_stop_all(service_id, tries - 1)
    end
  end

  defp wait_stop_all(_service_id, _tries) do
    Logger.error("could not stop consumers!")
    {:error, :consumer_stop_timeout}
  end

  ## ===================================================================
  ## gen_server behaviour
  ## ===================================================================

  @typedoc false
  @type t :: %__MODULE__{
          service_id: Grada.service_id(),
          topic: String.t(),
          partition: integer,
          broker_id: Grada.broker_id() | nil,
          leader_epoch: integer,
          batches?: boolean,
          next_offset: integer | nil,
          store_group: String.t(),
          start_at: :latest | :earliest | :committed | integer,
          auto_offset_reset: :earliest | :latest,
          generation_id: integer,
          member_id: String.t(),
          group_instance_id: String.t() | nil,
          last_committed: integer | nil,
          fetcher: {pid, reference} | nil,
          fetching: reference | nil
        }

  defstruct [
    :service_id,
    :topic,
    :partition,
    :broker_id,
    # the service implements handle_records/3
    :batches?,
    :next_offset,
    :store_group,
    :start_at,
    :auto_offset_reset,
    :generation_id,
    :member_id,
    :group_instance_id,
    :last_committed,
    # pause/4
    paused?: false,
    # :atomics where a group worker notes its progress (Grada.Group.Consumer)
    progress: nil,
    # a group worker with enable_auto_commit commits its position this often,
    # and when it stops (Java enable.auto.commit); nil: only on :commit
    auto_commit_ms: nil,
    auto_commit_timer: nil,
    # the leader's epoch in the metadata it was found in (-1: unknown)
    leader_epoch: -1,
    # the leader's fetcher and its monitor
    fetcher: nil,
    # this partition's subscription at the fetcher
    fetching: nil,
    # the partition's high watermark in the last delivery (lag, status/1)
    high_watermark: nil
  ]

  @impl true
  def init([service_id, topic, partition, opts]) do
    Logger.debug("Grada starting consumer #{topic}:#{partition} (#{service_id})")
    Grada.Util.cache_store(__MODULE__, {service_id, topic, partition})
    config = Grada.Config.get_config(service_id)

    start_at = Keyword.get(opts, :start_at, :latest)
    default_reset = if start_at == :earliest, do: :earliest, else: :latest

    state = %Consumer{
      service_id: service_id,
      topic: topic,
      partition: partition,
      batches?:
        Code.ensure_loaded?(service_id) and function_exported?(service_id, :handle_records, 3),
      store_group: Keyword.get(opts, :group_id, config.group_id),
      start_at: start_at,
      auto_offset_reset: Keyword.get(opts, :auto_offset_reset, default_reset),
      # set by Grada.Group.Consumer; -1 / "" for manually assigned partitions
      generation_id: Keyword.get(opts, :generation_id, -1),
      member_id: Keyword.get(opts, :member_id, ""),
      group_instance_id: Keyword.get(opts, :group_instance_id),
      progress: Keyword.get(opts, :progress),
      auto_commit_ms: Keyword.get(opts, :auto_commit_interval_ms),
      last_committed: nil
    }

    # waiting for records until the first delivery (max_poll_interval_ms)
    idle(state)
    # terminate/2 commits when the supervisor stops it too (the service stops)
    Process.flag(:trap_exit, true)
    # a group worker goes down with its member, even if the member is killed
    # before it could stop its workers
    if member = Keyword.get(opts, :member), do: Process.link(member)
    # the cached metadata first: a fresh one per partition would be 1 000
    # Metadata requests for 1 000 partitions
    send(self(), {:do_config, true})
    send(self(), {:do_init, start_at})
    {:ok, state}
  end

  @impl true
  def handle_call(:get_info, _from, %Consumer{} = state) do
    %Consumer{next_offset: offset, store_group: group} = state

    case find_offsets(state) do
      {:ok, {first, next, stored}} ->
        data = %{
          next_offset: offset,
          first_offset: first,
          last_offset: next - 1,
          store_group: group,
          last_stored_offset: stored
        }

        {:reply, {:ok, data}, state}

      {:error, error} ->
        {:reply, {:error, error}, state}
    end
  end

  def handle_call(:status, _from, %Consumer{} = state) do
    status = %{
      topic: state.topic,
      partition: state.partition,
      broker_id: state.broker_id,
      position: state.next_offset,
      high_watermark: state.high_watermark,
      lag: lag(state),
      last_committed: state.last_committed,
      group_id: state.store_group,
      generation_id: state.generation_id,
      paused: state.paused?
    }

    {:reply, {:ok, status}, state}
  end

  @impl true
  # A seek may move backwards: the commits below the last one are allowed again
  def handle_cast({:seek, offset}, %Consumer{} = state),
    do:
      {:noreply,
       fetch(%{unsubscribe(state) | next_offset: offset, start_at: offset, last_committed: nil})}

  def handle_cast({:pause, paused}, %Consumer{} = state),
    do: {:noreply, fetch(%{unsubscribe(state) | paused?: paused})}

  def handle_cast({:generation, generation_id, member_id}, %Consumer{} = state),
    do: {:noreply, %{state | generation_id: generation_id, member_id: member_id}}

  # terminate/2 commits
  def handle_cast(:do_stop, state), do: {:stop, :normal, state}

  @impl true
  # A seek while the start position was being retried already set it
  def handle_info({:do_init, _start_at}, %Consumer{next_offset: next} = state)
      when next != nil,
      do: {:noreply, state}

  def handle_info({:do_init, start_at}, %Consumer{} = state) do
    msg = "started consumer #{state.topic}:#{state.partition} (#{inspect(self())}) "

    case do_init(start_at, msg, state) do
      {:ok, state} ->
        {:noreply, fetch(state)}

      # Brokers or coordinator unavailable: keep trying, as the Java consumer
      {:error, error} ->
        Logger.warning(
          "#{state.service_id} #{state.topic}:#{state.partition} could not resolve the start " <>
            "offset (#{inspect(start_at)}): #{inspect(error)}; retrying"
        )

        Process.send_after(self(), {:do_init, start_at}, @recovery_delay_ms)
        {:noreply, state}
    end
  end

  @impl true
  def handle_info({:do_config, use_cache}, %Consumer{} = state) do
    case resolve_leader(state, use_cache) do
      {:ok, state} ->
        {:noreply, state}

      {:error, error} ->
        Logger.warning(
          "#{state.service_id} #{state.topic}:#{state.partition} has no leader yet: " <>
            "#{inspect(error)}; retrying"
        )

        Process.send_after(self(), {:do_config, false}, @recovery_delay_ms)
        {:noreply, state}
    end
  end

  def handle_info(:read_messages, %Consumer{} = state), do: {:noreply, fetch(state)}

  # The callbacks run while a delivery is processed: the time it started is
  # the worker's progress (max_poll_interval_ms), and an idle worker is not
  # stuck however long no record comes, as Java between poll() calls
  def handle_info({{:grada_fetch, ref}, _, _, _} = msg, %Consumer{fetching: ref} = state) do
    busy(state)
    {:noreply, state} = delivery(msg, state)
    idle(state)
    {:noreply, state}
  end

  def handle_info({{:grada_fetch, _ref}, _offset, _sent, _result}, state), do: {:noreply, state}

  # a failed commit is tried again after the interval, as Java
  def handle_info(:auto_commit, %Consumer{} = state),
    do:
      {:noreply,
       state |> Map.put(:auto_commit_timer, nil) |> auto_commit() |> schedule_auto_commit()}

  # The supervisor stops fetchers (started after the consumers) first
  def handle_info({:DOWN, mon, :process, _pid, :shutdown}, %Consumer{fetcher: {_, mon}} = state),
    do: {:stop, :shutdown, state}

  # its group member (the supervisor's exit stops a gen_server by itself)
  def handle_info({:EXIT, _member, reason}, state), do: {:stop, reason, state}

  def handle_info({:DOWN, mon, :process, _pid, _reason}, %Consumer{fetcher: {_, mon}} = state) do
    state = %{state | fetcher: nil, fetching: nil}
    {:noreply, fetch(recover_not_leader(state, state.next_offset))}
  end

  # With auto-commit, the position is committed however it stops: do_stop,
  # its member or the service stopping, as Java's close()
  @impl true
  def terminate(_reason, state) do
    _ = auto_commit(state)
    :ok
  end

  ## ===================================================================
  ## Internal
  ## ===================================================================

  defp delivery({{:grada_fetch, _ref}, offset, sent, result}, state) do
    case result do
      {:ok, %{high_watermark: hw}} when offset == state.next_offset ->
        if Grada.Config.paused?(state.service_id, :consumers) do
          # the service's consumers are paused: the delivery is dropped and
          # fetch/1 waits for the resume to read it again
          {:noreply, fetch(unsubscribe(state))}
        else
          state = fetched(result, %{state | high_watermark: hw})
          fetch_event(sent, result, offset, state)
          {:noreply, schedule_auto_commit(state)}
        end

      {:ok, _} ->
        # the consumer moved elsewhere (a callback failed, records skipped)
        {:noreply, fetch(unsubscribe(state))}

      {:error, _} ->
        # the fetcher dropped the subscription
        state = %{state | fetching: nil}
        fetch_event(sent, result, offset, state)
        {:noreply, fetched(result, state)}
    end
  end

  defp resolve_leader(
         %Consumer{service_id: service_id, topic: topic, partition: partition} = state,
         use_cache \\ false
       ) do
    case Grada.describe_topic(service_id, topic, use_cache: use_cache) do
      {:ok, %{partitions: %{^partition => %{leader: leader} = meta}}}
      when is_integer(leader) and leader >= 0 and leader == state.broker_id ->
        {:ok, %{state | leader_epoch: Map.get(meta, :leader_epoch, -1)}}

      {:ok, %{partitions: %{^partition => %{leader: leader} = meta}}}
      when is_integer(leader) and leader >= 0 ->
        # a new leader: the next fetch goes to its fetcher
        epoch = Map.get(meta, :leader_epoch, -1)
        {:ok, %{close_fetcher(state) | broker_id: leader, leader_epoch: epoch}}

      {:ok, %{partitions: %{^partition => _}}} ->
        {:error, :leader_not_available}

      {:ok, _} ->
        {:error, :topic_not_found}

      {:error, error} ->
        {:error, error}
    end
  end

  defp do_init(:committed, msg, %Consumer{} = state) do
    case find_offsets(state) do
      {:ok, {first, next, nil}} ->
        {name, offset} =
          if state.auto_offset_reset == :earliest, do: {"FIRST", first}, else: {"NEXT", next}

        Logger.info(
          msg <>
            "no stored offset for group #{inspect(state.store_group)}; " <>
            "falling back to #{name} offset: #{offset}"
        )

        {:ok, %{state | next_offset: offset}}

      {:ok, {first, next, stored_next}}
      when is_integer(stored_next) and (stored_next < first or stored_next > next) ->
        {name, offset} =
          if state.auto_offset_reset == :earliest, do: {"FIRST", first}, else: {"NEXT", next}

        Logger.warning(
          msg <>
            "stored offset #{stored_next} is out of range [#{first}, #{next}]. " <>
            "Switching to #{name} offset: #{offset}"
        )

        {:ok, %{state | next_offset: offset}}

      {:ok, {_first, _next, stored_next}} when is_integer(stored_next) ->
        Logger.info(msg <> "at STORED offset: #{stored_next})")
        {:ok, %{state | next_offset: stored_next, last_committed: stored_next}}

      {:error, error} ->
        {:error, error}
    end
  end

  # :latest is the log end offset (the next offset to be written)
  defp do_init(:latest, msg, %Consumer{} = state) do
    case find_log_offsets(state) do
      {:ok, {_first, next}} ->
        Logger.info(msg <> "at NEXT offset: #{next}")
        {:ok, %{state | next_offset: next}}

      {:error, error} ->
        {:error, error}
    end
  end

  defp do_init(:earliest, msg, %Consumer{} = state) do
    case find_log_offsets(state) do
      {:ok, {first, _next}} ->
        Logger.info(msg <> "at FIRST offset: #{first}")
        {:ok, %{state | next_offset: first}}

      {:error, error} ->
        {:error, error}
    end
  end

  defp do_init(offset, msg, %Consumer{} = state) when is_integer(offset) do
    Logger.warning(msg <> "at OFFSET: #{offset}")
    {:ok, %{state | next_offset: offset}}
  end

  # Log bounds of this partition only (no group coordinator involved)
  defp find_log_offsets(%Consumer{service_id: service_id, topic: topic, partition: partition}) do
    with {:ok, first} <- Grada.get_offset(service_id, topic, partition, :first),
         {:ok, next} <- Grada.get_offset(service_id, topic, partition, :next) do
      {:ok, {first, next}}
    end
  end

  # Log bounds and committed offset of this partition only (O(1) per partition)
  defp find_offsets(%Consumer{} = state) do
    %Consumer{service_id: service_id, store_group: group, topic: topic, partition: partition} =
      state

    with {:ok, {first, next}} <- find_log_offsets(state),
         {:ok, stored_next} <- fetch_stored_offset(service_id, group, topic, partition) do
      {:ok, {first, next, stored_next}}
    end
  end

  defp fetch_stored_offset(service_id, group, topic, partition) do
    case Grada.Groups.offset_fetch(service_id, group, topic, partition) do
      {:ok, :no_offset} -> {:ok, nil}
      {:ok, _meta, offset} -> {:ok, offset}
      {:error, error} -> {:error, error}
    end
  end

  ## ===================================================================
  ## Critical path: fetch loop
  ## ===================================================================

  # records: how far the consumer moved (control records included); duration
  # from when the fetcher sent the request; lag: the records after it up to
  # the high watermark (Java records-lag)
  defp fetch_event(sent, result, offset, state) do
    bytes =
      case result do
        {:ok, %{records: records}} -> byte_size(records)
        _ -> 0
      end

    measurements = %{
      duration: System.monotonic_time() - sent,
      bytes: bytes,
      records: max(state.next_offset - offset, 0)
    }

    measurements =
      case lag(state) do
        nil -> measurements
        lag -> Map.put(measurements, :lag, lag)
      end

    status =
      case result do
        {:ok, _} -> :ok
        {:error, error} -> {:error, error}
      end

    metadata = %{service: state.service_id, topic: state.topic, partition: state.partition}
    Grada.Telemetry.execute([:consumer, :fetch], measurements, Map.put(metadata, :result, status))
  end

  defp lag(%Consumer{high_watermark: hw, next_offset: next})
       when is_integer(hw) and is_integer(next),
       do: max(hw - next, 0)

  defp lag(_state), do: nil

  # A worker waiting for records is not stuck: its progress is in the far future
  @far_future Bitwise.bsl(1, 62)

  defp busy(%Consumer{progress: nil}), do: :ok

  defp busy(%Consumer{progress: ref}),
    do: :atomics.put(ref, 1, System.monotonic_time(:millisecond))

  defp idle(%Consumer{progress: nil}), do: :ok
  defp idle(%Consumer{progress: ref}), do: :atomics.put(ref, 1, @far_future)

  # One subscription at the leader's fetcher at a time: it reads ahead by
  # itself and each delivery is acknowledged once processed (Grada.Fetcher)
  defp fetch(%Consumer{fetching: ref} = state) when ref != nil, do: state
  defp fetch(%Consumer{paused?: true} = state), do: state
  # the start offset is not resolved yet: do_init fetches once it is
  defp fetch(%Consumer{next_offset: nil} = state), do: state

  defp fetch(%Consumer{service_id: service_id, next_offset: offset} = state) do
    if Grada.Config.paused?(service_id, :consumers) do
      Process.send_after(self(), :read_messages, @paused_poll_ms)
      state
    else
      case fetcher(state) do
        {:ok, %Consumer{fetcher: {pid, _mon}} = state} ->
          ref = make_ref()
          Grada.Fetcher.fetch(pid, ref, state.topic, state.partition, offset, state.leader_epoch)
          %{state | fetching: ref}

        {:error, error} ->
          Logger.warning("could not connect to read from offset #{offset}: #{inspect(error)}")
          send(self(), :read_messages)
          recover_not_leader(state, offset)
      end
    end
  end

  defp fetcher(%Consumer{fetcher: {_pid, _mon}} = state), do: {:ok, state}
  defp fetcher(%Consumer{broker_id: nil}), do: {:error, :broker_id_unknown}

  defp fetcher(%Consumer{service_id: service_id, broker_id: broker_id} = state) do
    case Grada.Fetcher.get(service_id, broker_id) do
      {:ok, pid} -> {:ok, %{state | fetcher: {pid, Process.monitor(pid)}}}
      {:error, error} -> {:error, error}
    end
  end

  defp unsubscribe(%Consumer{fetching: ref, fetcher: {pid, _mon}} = state) when ref != nil do
    Grada.Fetcher.cancel(pid, ref, state.topic, state.partition)
    %{state | fetching: nil}
  end

  defp unsubscribe(state), do: %{state | fetching: nil}

  defp close_fetcher(%Consumer{fetcher: nil} = state), do: state

  defp close_fetcher(%Consumer{fetcher: {_pid, mon}} = state) do
    state = unsubscribe(state)
    Process.demonitor(mon, [:flush])
    %{state | fetcher: nil}
  end

  # The fetcher goes on from the offset after the last complete batch: when
  # processing ended there the delivery is acknowledged, else the partition
  # is fetched again from where the consumer is
  defp continue(%Consumer{next_offset: next, fetching: ref, fetcher: {pid, _}} = state, next)
       when ref != nil do
    Grada.Fetcher.ack(pid, ref, state.topic, state.partition)
    state
  end

  defp continue(state, _next), do: fetch(unsubscribe(state))

  # A delivery: its records are decoded and processed one batch at a time
  # (Grada.Decode.fold_records/4), while the fetcher reads ahead
  defp fetched(result, %Consumer{next_offset: offset} = state) do
    case result do
      {:ok, %{records: records, aborted: aborted}} ->
        case Grada.Decode.next_offset(records) do
          nil ->
            continue(state, nil)

          prefetch ->
            {status, {last, state}, skip_to} =
              Grada.Decode.fold_records(
                records,
                aborted,
                {offset - 1, state},
                &process_batch/2,
                {state.topic, state.partition}
              )

            cond do
              # Past the last record when only control batches, aborted
              # transactions or compacted records follow it
              last >= offset and status == :ok and is_integer(skip_to) and skip_to > last + 1 ->
                continue(after_poll(state, offset, last, skip_to), prefetch)

              last >= offset ->
                continue(after_poll(state, offset, last, last + 1), prefetch)

              # A callback failed at the first record: from it again
              status == :halted ->
                continue(state, prefetch)

              status != :ok ->
                {:error, reason} = status
                Logger.warning("could not decode records at offset #{offset}: #{inspect(reason)}")
                fetch(recover_not_leader(unsubscribe(state), offset))

              # Only control batches or aborted transactions: move past them
              is_integer(skip_to) and skip_to > offset ->
                continue(%{state | next_offset: skip_to}, prefetch)

              true ->
                continue(state, prefetch)
            end
        end

      {:error, {:partition_error, :not_leader_for_partition}} ->
        fetch(recover_not_leader(state, offset))

      {:error, {:partition_error, :offset_out_of_range}} ->
        fetch(recover_offset_out_of_range(state, offset))

      {:error, error} ->
        # Leader moved, broker down, connection lost, timeout...: the
        # leader may be elsewhere now, and retrying at once would spin
        Logger.warning("could not read from offset #{offset}: #{inspect(error)}")
        fetch(recover_not_leader(state, offset))
    end
  end

  defp after_poll(state, offset, last, next) do
    %Consumer{service_id: service_id, topic: topic, partition: partition} = state

    try do
      case apply(service_id, :after_poll, [topic, partition, next]) do
        :ok ->
          %{state | next_offset: next}

        :commit ->
          state = insert_offset(next, state)
          %{state | next_offset: next}

        {:seek, n} when is_integer(n) and n > last ->
          %{state | next_offset: n}

        {:seek, n} ->
          Logger.warning(
            "#{service_id} #{topic}:#{partition} ignored non-advancing " <>
              "{:seek, #{inspect(n)}} (last processed #{last}); advancing to #{next}"
          )

          %{state | next_offset: next}

        other ->
          # the whole delivery again, as when it raises
          bad_return(:after_poll, ":ok, :commit or {:seek, offset}", other, nil, state)
          %{state | next_offset: offset}
      end
    catch
      c, e ->
        Logger.warning(
          "#{service_id} #{topic}:#{partition} " <>
            "error calling after_poll #{inspect(c)}:#{inspect(e)} " <>
            "#{inspect(__STACKTRACE__)})"
        )

        # We will start repeating the whole batch
        Process.sleep(5000)
        %{state | next_offset: offset}
    end
  end

  defp recover_not_leader(%Consumer{} = state, offset) do
    %Consumer{service_id: service_id, topic: topic, partition: partition} = state

    Logger.warning(
      "#{service_id} #{topic}:#{partition} fetch failed at offset #{offset}; " <>
        "refreshing metadata and re-resolving leader"
    )

    # resolve_leader uses use_cache: false, which forces a metadata refresh.
    case resolve_leader(state) do
      {:ok, state} ->
        Process.sleep(@recovery_delay_ms)
        state

      {:error, reason} ->
        Logger.error(
          "#{service_id} #{topic}:#{partition} could not re-resolve leader: #{inspect(reason)}"
        )

        Process.sleep(@recovery_delay_ms)
        state
    end
  end

  defp recover_offset_out_of_range(%Consumer{} = state, offset) do
    %Consumer{service_id: service_id, topic: topic, partition: partition} = state

    # Refresh metadata first in case a leader failover/truncation caused the error
    state =
      case resolve_leader(state, false) do
        {:ok, state} -> state
        _ -> state
      end

    # As Java's auto.offset.reset, an out-of-range offset resets to :earliest or :latest
    start_at = state.auto_offset_reset

    Logger.warning(
      "#{service_id} #{topic}:#{partition} offset #{offset} out of range; " <>
        "re-resolving start position (#{inspect(start_at)})"
    )

    msg = "re-init consumer #{topic}:#{partition} "
    # the position may move backwards (a truncated log): commits below the
    # last one are allowed again
    state = %{state | last_committed: nil}

    case do_init(start_at, msg, state) do
      {:ok, state} ->
        Process.sleep(@recovery_delay_ms)
        state

      {:error, reason} ->
        Logger.warning(
          "#{service_id} #{topic}:#{partition} re-init with #{inspect(start_at)} failed " <>
            "(#{inspect(reason)}); falling back to :latest"
        )

        case do_init(:latest, msg, state) do
          {:ok, state} ->
            Process.sleep(@recovery_delay_ms)
            state

          {:error, reason2} ->
            Logger.error(
              "#{service_id} #{topic}:#{partition} could not recover from " <>
                "offset_out_of_range: #{inspect(reason2)}"
            )

            Process.sleep(@recovery_delay_ms)
            state
        end
    end
  end

  # Records of one batch; {:halt, ...} stops at a record whose callback failed
  defp process_batch(msgs, {last, %Consumer{batches?: true} = state}) do
    case handle_records(msgs, last, state) do
      {:ok, last, state} -> {:cont, {last, state}}
      {:error, last, state} -> {:halt, {last, state}}
    end
  end

  defp process_batch(msgs, {last, state}) do
    case process_messages(msgs, last, state) do
      {:ok, last, state} -> {:cont, {last, state}}
      {:error, last, state} -> {:halt, {last, state}}
    end
  end

  defp process_messages([], last, %Consumer{} = state), do: {:ok, last, state}

  defp process_messages([%Grada.ConsumerRecord{offset: offset} = msg | rest], last, state) do
    if offset <= last do
      # A fetch returns whole batches, so it may start before `last`
      process_messages(rest, last, state)
    else
      case handle_record(msg, state) do
        :ok -> process_messages(rest, offset, state)
        :commit -> process_messages(rest, offset, insert_offset(offset + 1, state))
        # repeated from this record
        :error -> {:error, last, state}
      end
    end
  end

  # The records after `last` of one batch, in one call
  defp handle_records(msgs, last, %Consumer{service_id: service_id} = state) do
    case for(%Grada.ConsumerRecord{offset: o} = msg when o > last <- msgs, do: msg) do
      [] ->
        {:ok, last, state}

      records ->
        %Grada.ConsumerRecord{offset: next_last} = List.last(records)

        case apply(service_id, :handle_records, [state.topic, state.partition, records]) do
          :ok -> {:ok, next_last, state}
          :commit -> {:ok, next_last, insert_offset(next_last + 1, state)}
          other -> bad_return(:handle_records, ":ok or :commit", other, last, state)
        end
    end
  catch
    c, e ->
      Logger.warning(
        "#{service_id} #{state.topic}:#{state.partition} error calling handle_records: " <>
          "#{inspect(c)}:#{inspect(e)} #{inspect(__STACKTRACE__)})"
      )

      Process.sleep(5000)
      {:error, last, state}
  end

  defp handle_record(
         msg,
         %Consumer{service_id: service_id, topic: topic, partition: partition} = state
       ) do
    case apply(service_id, :handle_record, [msg]) do
      result when result in [:ok, :commit] -> result
      other -> bad_return(:handle_record, ":ok or :commit", other, nil, state)
    end
  catch
    c, e ->
      Logger.warning(
        "#{service_id} #{topic}:#{partition} error calling handle_record: " <>
          "#{inspect(c)}:#{inspect(e)} #{inspect(__STACKTRACE__)})"
      )

      Process.sleep(5000)
      :error
  end

  # Auto-commit (group workers, as Java enable.auto.commit): the position,
  # once every records before it were processed, at most every
  # auto_commit_ms after a delivery, and when the worker stops
  defp schedule_auto_commit(%Consumer{auto_commit_ms: nil} = state), do: state

  defp schedule_auto_commit(%Consumer{auto_commit_timer: nil, next_offset: next} = state)
       when next != state.last_committed do
    %{state | auto_commit_timer: Process.send_after(self(), :auto_commit, state.auto_commit_ms)}
  end

  defp schedule_auto_commit(state), do: state

  defp auto_commit(%Consumer{auto_commit_ms: ms, next_offset: next} = state)
       when is_integer(ms) and is_integer(next),
       do: insert_offset(next, state)

  defp auto_commit(state), do: state

  # A callback returned something else than it may: treated as an error
  # (retried after 5 s, as when it raises), never as success
  defp bad_return(callback, expected, value, last, %Consumer{} = state) do
    Logger.warning(
      "#{state.service_id} #{state.topic}:#{state.partition} #{callback} returned " <>
        "#{inspect(value)}, not #{expected}; retrying in 5 s"
    )

    Process.sleep(5000)
    if last, do: {:error, last, state}, else: :error
  end

  # Commit only monotonically increasing offsets to the group coordinator.
  # Non-advancing commits (e.g. after_poll :commit after per-record :commit) are skipped.
  defp insert_offset(offset, %Consumer{last_committed: last} = state)
       when is_integer(last) and offset <= last do
    Logger.debug(
      "skipping non-monotonic offset commit #{offset} for " <>
        "#{state.topic}:#{state.partition} (last committed #{last})"
    )

    state
  end

  defp insert_offset(offset, %Consumer{} = state) do
    %Consumer{
      store_group: group,
      service_id: service_id,
      topic: topic,
      partition: partition
    } = state

    started = System.monotonic_time()

    result =
      Grada.Groups.offset_commit(
        service_id,
        group,
        topic,
        partition,
        offset,
        to_string(service_id),
        generation: state.generation_id,
        member: state.member_id,
        group_instance_id: state.group_instance_id
      )

    measurements = %{duration: System.monotonic_time() - started, offset: offset}

    metadata = %{
      service: service_id,
      topic: topic,
      partition: partition,
      group_id: group,
      result: result
    }

    Grada.Telemetry.execute([:consumer, :commit], measurements, metadata)

    case result do
      :ok ->
        Logger.debug("Stored next offset #{offset} for #{topic}:#{partition} (#{group})")
        notify_commit(service_id, topic, partition, offset, :ok)
        %{state | last_committed: offset}

      {:error, error} ->
        Logger.error("could not store offset!: #{inspect(error)}")
        notify_commit(service_id, topic, partition, offset, {:error, error})
        state
    end
  end

  defp notify_commit(service_id, topic, partition, offset, result) do
    apply(service_id, :on_commit, [topic, partition, offset, result])
  catch
    c, e ->
      Logger.warning("#{service_id} error calling on_commit: #{inspect(c)}:#{inspect(e)}")
  end
end

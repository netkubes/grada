# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Producer do
  @moduledoc """
  Batched, pipelined producer for a single topic-partition.

  The critical path, per record:

    1. The caller (`Grada.send/4`) picks the partition, reserves the record's
       bytes in the partition's buffer (an `:atomics` counter), checks them
       with the closed batches of every partition against `buffer_memory`,
       and casts the record to this process. `Grada.send_sync/4` calls instead, and gets the reply
       when the batch is acknowledged.
    2. This process encodes the record into the open batch:
       a batch is a list of encoded records, so nothing is copied again
       until it reaches the socket.

  Per batch: it is closed at `batch_size` bytes or `linger_ms` after its
  first record and handed, encoded, to the sender of its leader
  (`Grada.Sender`), which packs the ready batches of every partition of that
  broker into each Produce request. Up to
  `max_in_flight_requests_per_connection` batches are in flight, and as many
  more wait at the sender for the next requests.

  ## Retries and idempotence

  As the Java client: retriable errors are retried until
  `delivery_timeout_ms` since the batch was created, refreshing the leader
  and backing off from 100 ms to 1 s. A retry resends every unacknowledged
  batch in order. With `enable_idempotence` (default, needs `acks: :all`)
  each batch carries this producer's id, epoch and sequence numbers. A retry
  resends those batches with the same sequences, so the broker drops a
  duplicate of that epoch and rejects a batch that would skip one.
  `:out_of_order_sequence_number` is retried that way while an earlier batch
  is unacknowledged, as Java; on the oldest pending batch the broker has a
  gap, and the epoch is bumped. `:unknown_producer_id` and
  `:invalid_producer_epoch` bump the epoch of this producer id (KIP-360)
  and number the pending batches from zero. The broker
  forgets the previous epoch's sequences, so a batch it had already stored
  can be appended again. An epoch of 32767 asks for a new id. Without
  idempotence, a retry may duplicate or reorder records when more than one
  request is in flight.

  When the client holds more than `buffer_memory` bytes, `send/4` waits
  until acknowledgements free some (as Java blocks `send()`).

  Started on demand by `Grada.send/4` / `Grada.send_sync/4`. See the
  [Producing](producing.html) guide.
  """
  use GenServer
  require Logger
  import Bitwise
  import Grada.Requests

  alias __MODULE__

  # retry.backoff.ms and retry.backoff.max.ms
  @retry_backoff_ms 100
  @retry_backoff_max_ms 1_000

  # How often a producer with send/4 callers waiting for room checks the
  # buffer: acknowledgements of other partitions free it too
  @room_check_ms 5

  # Records taken from the mailbox per gen_server message (see records/2)
  @drain_records 64

  # Bytes of a v2 record batch before its records
  @batch_header 61

  # Kafka keeps the last 5 batches per producer for deduplication
  @max_idempotent_in_flight 5

  # Kafka retriable errors, plus transport errors (broker down, connection
  # lost, request timed out on our side)
  @retriable_errors [
    :invalid_message,
    :not_leader_for_partition,
    :leader_not_available,
    :broker_not_available,
    :broker_id_unknown,
    :network_exception,
    :request_timed_out,
    :not_enough_replicas,
    :not_enough_replicas_after_append,
    :unknown_topic_or_partition,
    :kafka_storage_error,
    :throttling_quota_exceeded,
    :timeout,
    :process_not_found,
    :closed,
    :econnrefused,
    :econnreset,
    :ehostunreach,
    :no_brokers_found,
    :no_brokers_available
  ]

  # The broker lost this producer id or its sequences (KIP-360): bump its
  # epoch and number the pending batches from zero. Only when the first
  # failure of a round is one of them: the oldest pending batch, every
  # earlier one acknowledged. An out-of-order sequence behind another
  # failure is retried with the same numbers (Java
  # TransactionManager.canRetry). Dropping a numbered batch bumps the epoch
  # afterwards so the next batch does not leave a gap.
  @sequence_errors [:out_of_order_sequence_number, :unknown_producer_id, :invalid_producer_epoch]

  ## ===================================================================
  ## Critical path: callers
  ## ===================================================================

  # The caller path is a handful of small functions: inlined, they cost no
  # calls per record
  @compile {:inline,
            record_opts: 1,
            record_size: 3,
            bin_size: 1,
            callback: 2,
            producer: 5,
            available: 4,
            whereis: 3,
            id: 3,
            check: 3,
            send_available: 8}

  # see Grada.send/4
  @doc false
  @spec send(Grada.service_id(), Grada.topic(), Grada.value(), [Grada.send_opt()]) ::
          :ok | {:error, term}
  def send(service_id, topic, value, opts) do
    {partition, key, ts, headers} = record_opts(opts)
    size = record_size(key, value, headers)
    callback = callback(opts, ts)

    with {:ok, _partition, pid, published} <- producer(service_id, topic, partition, key, size),
         do: send_available(key, value, ts, headers, size, callback, pid, published)
  end

  # see Grada.send_sync/4
  @doc false
  @spec send_sync(Grada.service_id(), Grada.topic(), Grada.value(), [Grada.send_opt()]) ::
          {:ok, Grada.RecordMetadata.t()} | {:error, term}
  def send_sync(service_id, topic, value, opts) do
    {partition, key, ts, headers} = record_opts(opts)
    size = record_size(key, value, headers)

    with {:ok, partition, pid, {buffer, _, max_size, call_timeout, _, shared, reply_to}} <-
           producer(service_id, topic, partition, key, size),
         :ok <- check(size, max_size, shared) do
      :atomics.add(buffer, 1, size)

      case call(pid, reply_to, {:record, key, value, ts, headers, size}, call_timeout) do
        {:ok, offset} ->
          {:ok,
           %Grada.RecordMetadata{
             topic: topic,
             partition: partition,
             offset: offset,
             timestamp: ts
           }}

        {:error, error} ->
          {:error, error}
      end
    end
  end

  # Fast path while the record fits in buffer_memory; otherwise the caller
  # blocks, as Java's send(). No liveness check here: is_process_alive/1 on
  # a process this caller just sent to waits for that signal to arrive (a
  # round trip per record, 5x slower). A killed producer is unpublished by
  # its watcher (watch/6); a record sent in between is the accepted race.
  defp send_available(key, value, ts, headers, size, callback, pid, published) do
    {buffer, buffer_memory, max_size, call_timeout, _, shared, reply_to} = published

    with :ok <- check(size, max_size, shared) do
      # this partition's records not yet in a closed batch, and the closed
      # batches of every partition
      if :atomics.add_get(buffer, 1, size) + :atomics.get(shared, 2) <= buffer_memory do
        # a plain message (handle_info/2): no GenServer.cast/2 wrapping
        send(pid, {:record, key, value, ts, headers, size, callback})
        :ok
      else
        # Buffer full: the record is added and the caller waits until
        # acknowledgements make room. The wait shares the delivery budget.
        call(
          pid,
          reply_to,
          {:record_when_room, key, value, ts, headers, size, callback},
          call_timeout
        )
      end
    end
  end

  defp callback([], _ts), do: nil

  defp callback(opts, ts) do
    case Keyword.get(opts, :callback) do
      {pid, tag} -> {:callback, pid, tag, ts}
      _ -> nil
    end
  end

  # {partition, key, timestamp, headers}
  defp record_opts([]), do: {:any, nil, :os.system_time(:millisecond), []}

  defp record_opts(opts) do
    {
      Keyword.get(opts, :partition, :any),
      Keyword.get(opts, :key),
      Keyword.get_lazy(opts, :timestamp, fn -> System.os_time(:millisecond) end),
      Keyword.get(opts, :headers, [])
    }
  end

  # The partition and its producer: {:ok, partition, pid, published value}
  defp producer(service_id, topic, partition, _key, _size) when partition != :any,
    do: whereis(service_id, topic, partition)

  defp producer(service_id, topic, :any, key, size) do
    case Grada.Service.get_cached_topic(service_id, topic) do
      {num, _partitions, _sticky} when num > 0 and key != nil ->
        whereis(service_id, topic, key_partition(num, key))

      {num, _partitions, sticky} when num > 0 ->
        available(service_id, topic, sticky_partition(num, sticky, size), num)

      _ ->
        {:error, :topic_not_found}
    end
  end

  # Java's adaptive partitioning, simply: a producer with more batches queued
  # than it can have in flight is backed up (slow or unreachable leader), so
  # a record without a key goes to the next partition if that one has fewer
  defp available(service_id, topic, partition, num) do
    with {:ok, _, _, {buffer, _, _, _, max_in_flight, _, _}} = found <-
           whereis(service_id, topic, partition) do
      queued = :atomics.get(buffer, 2)

      if queued > max_in_flight and num > 1 do
        case whereis(service_id, topic, rem(partition + 1, num)) do
          {:ok, _, _, {next, _, _, _, _, _, _}} = other ->
            if :atomics.get(next, 2) < queued, do: other, else: found

          _ ->
            found
        end
      else
        found
      end
    end
  end

  # Paused producers (Grada.pause/3) refuse records. And as Java's
  # RecordTooLargeException: a record above max_size never fits in a request.
  defp check(size, max_size, shared) do
    cond do
      :atomics.get(shared, 1) == 1 -> {:error, :service_not_available}
      size + @batch_header > max_size -> {:error, :message_size_too_large}
      true -> :ok
    end
  end

  # Bytes counted against buffer_memory
  defp record_size(key, value, []), do: bin_size(key) + bin_size(value)

  defp record_size(key, value, headers) do
    Enum.reduce(headers, bin_size(key) + bin_size(value), fn {k, v}, acc ->
      acc + byte_size(k) + bin_size(v)
    end)
  end

  defp bin_size(nil), do: 0
  defp bin_size(bin), do: byte_size(bin)

  # The caller's own monitor ref is the reply tag, so a timeout can still
  # receive the answer. On timeout a priority cancel goes to the producer's
  # alias: :cancelled means the record never left the open batch.
  defp call(pid, reply_to, msg, timeout) do
    ref = Process.monitor(pid)
    send(pid, {:"$gen_call", {self(), ref}, msg})

    receive do
      {^ref, reply} ->
        Process.demonitor(ref, [:flush])
        normalize_reply(reply)

      {:DOWN, ^ref, :process, _pid, _reason} ->
        {:error, :process_not_found}
    after
      timeout ->
        Grada.Util.send_priority(reply_to, {:cancel, ref})

        receive do
          {^ref, reply} ->
            Process.demonitor(ref, [:flush])
            normalize_reply(reply)

          {:DOWN, ^ref, :process, _pid, _reason} ->
            {:error, :process_not_found}
        end
    end
  end

  defp normalize_reply(:cancelled), do: {:error, :timeout}
  defp normalize_reply(reply), do: reply

  # Each producer publishes {pid, {buffer, buffer_memory, max_request_size,
  # call_timeout, max_in_flight, shared, reply_to}} (shared:
  # Grada.Config.producers/1, reply_to: the alias acks and cancellations use).
  # A :persistent_term read is ~5x faster than Registry.lookup/2. The
  # watcher started with the producer (watch/6) erases the entry when it
  # dies, including a kill, which skips terminate/2.
  defp whereis(service_id, topic, partition) do
    case :persistent_term.get(id(service_id, topic, partition), nil) do
      {pid, published} -> {:ok, partition, pid, published}
      nil -> start(service_id, topic, partition)
    end
  end

  # As the Java default partitioner, a key goes to murmur2(key) mod partitions
  @doc false
  def key_partition(num_partitions, key),
    do: rem(band(murmur2(key), 0x7FFFFFFF), num_partitions)

  # Records without a key stick to one partition for batch_size bytes, then
  # move to the next (Java's sticky partitioner, KIP-480/KIP-794): batches
  # fill sooner than with a random partition per record. Each scheduler has
  # its own counter and starting partition, so concurrent callers spread
  # over partition producers instead of queueing on one.
  @doc false
  def sticky_partition(num_partitions, {counters, batch_size}, size) do
    scheduler = :erlang.system_info(:scheduler_id)
    bytes = :atomics.add_get(counters, scheduler, size) - size
    rem(div(bytes, batch_size) + scheduler, num_partitions)
  end

  @m 0x5BD1E995

  # Kafka's Utils.murmur2/1 (32-bit, seed 0x9747b28c), as a signed int32
  @doc false
  def murmur2(data) when is_binary(data) do
    h = bxor(0x9747B28C, byte_size(data))
    {h, tail} = murmur2_blocks(data, h)

    h =
      case tail do
        <<a, b, c>> -> mul32(bxor(h, bor(bor(bsl(c, 16), bsl(b, 8)), a)))
        <<a, b>> -> mul32(bxor(h, bor(bsl(b, 8), a)))
        <<a>> -> mul32(bxor(h, a))
        <<>> -> h
      end

    h = mul32(bxor(h, bsr(h, 13)))
    h = bxor(h, bsr(h, 15))
    if h >= 0x80000000, do: h - 0x100000000, else: h
  end

  defp murmur2_blocks(<<k::little-32, rest::binary>>, h) do
    k = mul32(k)
    k = mul32(bxor(k, bsr(k, 24)))
    murmur2_blocks(rest, bxor(mul32(h), k))
  end

  defp murmur2_blocks(tail, h), do: {h, tail}

  defp mul32(x), do: band(x * @m, 0xFFFFFFFF)

  ## ===================================================================
  ## Lifecycle and operations
  ## ===================================================================

  @doc false
  def start(service_id, topic, partition) do
    # many callers may miss at once: only the first goes to the supervisor
    cond do
      Grada.Config.paused?(service_id, :producers) ->
        {:error, :service_not_available}

      pid = Grada.Util.reg_whereis(id(service_id, topic, partition)) ->
        published(service_id, topic, partition, pid)

      true ->
        start_producer(service_id, topic, partition)
    end
  end

  defp start_producer(service_id, topic, partition) do
    # As Java, a partition without a leader yet (a new topic) keeps its
    # records until one is elected or delivery_timeout_ms passes
    case lookup_leader(service_id, topic, partition, false) do
      {:error, :leader_not_available} -> start_producer(service_id, topic, partition, nil)
      {:ok, leader} -> start_producer(service_id, topic, partition, leader)
      {:error, error} -> {:error, error}
    end
  end

  defp start_producer(service_id, topic, partition, leader) do
    # Registered with the pid, so callers get it in one lookup. The call
    # waits a bit longer than the producer's own delivery deadline.
    config = Grada.Config.get_config(service_id)
    # 1: bytes of records not yet in a closed batch. 2: batches queued or in
    # flight. 3: bytes of this producer's closed batches charged to the shared
    # counter, so a killed producer (terminate/2 does not run) can be subtracted.
    buffer = :atomics.new(3, signed: true)

    value =
      {buffer, config.buffer_memory, config.max_request_size, config.delivery_timeout_ms + 5_000,
       config.max_in_flight_requests_per_connection, Grada.Config.producers(service_id)}

    spec = %{
      id: {:producer, topic, partition},
      start: {__MODULE__, :start_link, [service_id, topic, partition, leader, value]},
      restart: :temporary,
      shutdown: 5000,
      type: :worker,
      modules: [__MODULE__]
    }

    case Grada.ProducerSup.add_child(service_id, spec) do
      {:ok, pid} ->
        # init/1 has stored the value, including the reply alias
        published(service_id, topic, partition, pid)

      {:error, {:already_started, pid}} ->
        published(service_id, topic, partition, pid)

      {:error, error} ->
        {:error, error}
    end
  end

  @doc false
  # Registry keeps one producer per partition; :persistent_term is the fast lookup
  def start_link(service_id, topic, partition, leader, value) do
    name = {:via, Registry, {Grada.ProcReg, id(service_id, topic, partition)}}
    GenServer.start_link(__MODULE__, [service_id, topic, partition, leader, value], name: name)
  end

  # The value published by a producer started by another caller
  defp published(service_id, topic, partition, pid) do
    case :persistent_term.get(id(service_id, topic, partition), nil) do
      {^pid, value} ->
        {:ok, partition, pid, value}

      _ ->
        case Grada.Util.safe_call(pid, :published, 5_000) do
          {:ok, value} -> {:ok, partition, pid, value}
          :process_not_found -> {:error, :process_not_found}
          {:error, error} -> {:error, error}
        end
    end
  end

  @doc false
  def get_info(service_id, topic, partition) do
    case Grada.Util.reg_whereis(id(service_id, topic, partition)) do
      nil -> {:error, :not_found}
      pid -> Grada.Util.safe_call(pid, :get_info, 30_000)
    end
  end

  @doc """
  Stops all partition producers of a topic once their records are sent.
  Pause producers first (`Grada.pause(service_id, :producers)`) so no new
  records arrive.
  """
  @spec stop(Grada.service_id(), Grada.topic()) :: :ok
  def stop(service_id, topic) do
    for {t, _partition, pid} <- get_all(service_id), t == topic, do: GenServer.cast(pid, :do_stop)
    :ok
  end

  defp id(service_id, topic, partition), do: {__MODULE__, service_id, topic, partition}

  @doc false
  def get_all(),
    do:
      Enum.sort(
        for {pid, {service_id, topic, partition}} <- Grada.Util.cache_values(__MODULE__),
            do: {service_id, topic, partition, pid}
      )

  @doc false
  def get_all(service_id),
    do:
      for({id, topic, partition, pid} <- get_all(), id == service_id, do: {topic, partition, pid})

  @doc """
  Pauses producers of a service and stops them once their records are sent,
  waiting up to 30 seconds.

  Call `Grada.pause(service_id, :producers, false)` to resume: producers
  start again on the next record.
  """
  @spec stop_all(Grada.service_id()) :: :ok | {:error, :producer_stop_timeout}
  def stop_all(service_id) do
    Grada.Config.set_paused(service_id, :producers, true)
    for {_, _, pid} <- get_all(service_id), do: GenServer.cast(pid, :do_stop)
    wait_stop_all(service_id, 30)
  end

  defp wait_stop_all(service_id, tries) when tries > 0 do
    case get_all(service_id) do
      [] ->
        :ok

      producers ->
        Logger.info("producers still active: #{length(producers)}")
        Process.sleep(1000)
        wait_stop_all(service_id, tries - 1)
    end
  end

  defp wait_stop_all(_service_id, _tries) do
    Logger.error("could not stop producers!")
    {:error, :producer_stop_timeout}
  end

  ## ===================================================================
  ## gen_server behaviour
  ## ===================================================================

  # An open or queued batch. Records and replies are in reverse order.
  # `producer` and `base_sequence` are set when it is first sent.
  defmodule Batch do
    @moduledoc false
    defstruct records: [],
              count: 0,
              bytes: 0,
              buffered: 0,
              first_ts: 0,
              max_ts: 0,
              created_at: 0,
              replies: [],
              deadline: 0,
              producer: nil,
              base_sequence: -1,
              # records whose caller can still cancel them:
              # {monitor ref, index, size, reply_to}
              cancel_refs: []
  end

  defstruct [
    :service_id,
    :topic,
    :partition,
    :broker_id,
    :buffer,
    # Grada.Config.producers/1: 2 is the bytes of every partition's closed batches
    :shared,
    # Produce request settings
    :acks,
    :timeout,
    :codec,
    :level,
    :linger_ms,
    :batch_size,
    :max_request_size,
    :max_in_flight,
    :delivery_timeout,
    :idempotent?,
    :buffer_memory,
    # send/4 callers waiting for room in the buffer
    waiting: :queue.new(),
    room_timer: nil,
    # the leader's sender (Grada.Sender) and its monitor, nil until the
    # first send, and where it sends acknowledgements (a priority alias: they
    # go ahead of the records in the mailbox)
    sender: nil,
    reply_to: nil,
    # {producer_id, producer_epoch}, or {-1, -1} when not idempotent
    producer: {-1, -1},
    next_sequence: 0,
    # open batch, its linger timer
    batch: nil,
    linger: nil,
    # closed batches waiting to be sent, and {ref, batch} sent in order
    ready: :queue.new(),
    in_flight: :queue.new(),
    # batches failed with a retriable error, waiting for the backoff
    retry: [],
    retry_attempt: 0,
    retry_timer: nil,
    reset_producer?: false,
    stopping?: false,
    # call refs whose cancel arrived before the record did: %{ref => expire_at_ms}
    cancels: %{}
  ]

  # Entries left by producers that were killed (terminate/2 did not run).
  # Their closed-batch bytes are given back to the shared counter first.
  @doc false
  def unpublish_all(service_id) do
    for {{__MODULE__, ^service_id, _, _} = key, value} <- :persistent_term.get() do
      release_published(value)
      :persistent_term.erase(key)
    end

    :ok
  end

  defp release_published({_pid, {buffer, _, _, _, _, shared, _}}),
    do: release_charged(buffer, shared)

  defp release_published(_), do: :ok

  @impl true
  def init([service_id, topic, partition, broker_id, value]) do
    {buffer, buffer_memory, max_request_size, call_timeout, _max_in_flight_cfg, shared} = value
    # terminate/2 also runs on shutdown, to unpublish this producer
    Process.flag(:trap_exit, true)
    # A caller faster than this process fills the mailbox up to buffer_memory:
    # off the heap, the GC does not copy it on every collection
    Process.flag(:message_queue_data, :off_heap)
    config = Grada.Config.get_config(service_id)
    acks = acks(config.acks)
    idempotent? = config.enable_idempotence and acks == -1
    reply_to = Grada.Util.priority_alias()

    max_in_flight =
      if idempotent?,
        do: min(config.max_in_flight_requests_per_connection, @max_idempotent_in_flight),
        else: config.max_in_flight_requests_per_connection

    state = %Producer{
      service_id: service_id,
      topic: topic,
      partition: partition,
      broker_id: broker_id,
      buffer: buffer,
      shared: shared,
      acks: acks,
      timeout: config.request_timeout_ms,
      codec: config.compression_type,
      level: Map.get(config, :"compression_#{config.compression_type}_level"),
      linger_ms: config.linger_ms,
      batch_size: config.batch_size,
      max_request_size: config.max_request_size,
      max_in_flight: max_in_flight,
      delivery_timeout: config.delivery_timeout_ms,
      idempotent?: idempotent?,
      reset_producer?: idempotent?,
      buffer_memory: buffer_memory,
      reply_to: reply_to
    }

    Grada.Util.cache_store(__MODULE__, {service_id, topic, partition})

    published =
      {buffer, buffer_memory, max_request_size, call_timeout, max_in_flight, shared, reply_to}

    :persistent_term.put(id(service_id, topic, partition), {self(), published})

    watch(self(), service_id, topic, partition, buffer, shared)
    {:ok, state}
  end

  @impl true
  def terminate(_reason, state) do
    forget(state.service_id, state.topic, state.partition, self(), state.buffer, state.shared)
  end

  @impl true
  def handle_call({:record, key, value, ts, headers, size}, {_, ref} = from, state) do
    case take_cancel(state, ref, size) do
      {:cancelled, state} -> {:reply, :cancelled, state}
      :go -> noreply(insert(key, value, ts, headers, size, from, ref, state))
    end
  end

  def handle_call(
        {:record_when_room, key, value, ts, headers, size, callback},
        {_, ref} = from,
        state
      ) do
    case take_cancel(state, ref, size) do
      {:cancelled, state} ->
        if callback, do: notify(callback, {:error, :timeout}, state.topic, state.partition)
        {:reply, :cancelled, state}

      :go ->
        {:noreply, state} = noreply(insert(key, value, ts, headers, size, callback, ref, state))

        if room?(state) do
          {:reply, :ok, drop_cancel_ref(state, ref)}
        else
          {:noreply, check_room_later(%{state | waiting: :queue.in(from, state.waiting)})}
        end
    end
  end

  def handle_call(:published, _from, state) do
    {_pid, value} = :persistent_term.get(id(state.service_id, state.topic, state.partition))
    {:reply, {:ok, value}, state}
  end

  def handle_call(:get_info, _from, state) do
    keys = [:service_id, :topic, :partition, :broker_id, :acks, :timeout, :batch_size]
    info = Map.take(state, keys) |> Map.put(:in_flight, :queue.len(state.in_flight))
    {:reply, {:ok, info}, state}
  end

  def handle_call(:status, _from, state) do
    status = %{
      topic: state.topic,
      partition: state.partition,
      broker_id: state.broker_id,
      # the open batch's records (closed batches count in the service's
      # buffered bytes)
      open_bytes: :atomics.get(state.buffer, 1),
      ready: :queue.len(state.ready),
      in_flight: :queue.len(state.in_flight),
      retrying: length(state.retry),
      waiting: :queue.len(state.waiting),
      producer_id: elem(state.producer, 0),
      next_sequence: state.next_sequence
    }

    {:reply, {:ok, status}, state}
  end

  @impl true
  def handle_cast(:do_stop, state),
    do: maybe_stop(send_ready(close_batch(%{state | stopping?: true})))

  @impl true
  def handle_info({:record, key, value, ts, headers, size, callback}, state),
    do: records(insert(key, value, ts, headers, size, callback, nil, state), @drain_records)

  # Ahead of queued records: a full mailbox must not close the batch first
  def handle_info({:cancel, ref}, state), do: maybe_stop(cancel(ref, state))

  def handle_info(:linger, state),
    do: maybe_stop(send_ready(close_batch(%{state | linger: nil})))

  def handle_info({{:grada_produce, ref}, result}, state) do
    case :queue.peek(state.in_flight) do
      {:value, {^ref, batch}} ->
        state = %{state | in_flight: :queue.drop(state.in_flight)}
        maybe_stop(send_ready(produce_result(result, batch, state)))

      _ ->
        # a reply from a connection we already gave up
        {:noreply, state}
    end
  end

  # The supervisor stops senders (started after the producers) first
  def handle_info({:DOWN, mon, :process, _pid, :shutdown}, %Producer{sender: {_, mon}} = state),
    do: {:stop, :shutdown, state}

  def handle_info({:DOWN, mon, :process, _pid, reason}, %Producer{sender: {_, mon}} = state) do
    Logger.info("Producer #{state.topic}:#{state.partition} sender down: #{inspect(reason)}")
    failed = :queue.to_list(state.in_flight)
    state = %{state | sender: nil, in_flight: :queue.new()}

    state =
      Enum.reduce(failed, state, fn {_ref, batch}, state -> failed(:closed, batch, state) end)

    # The broker may be gone: look up the leader before connecting again (a
    # retry round does it after its backoff)
    state = if state.retry == [], do: refresh_leader(state), else: state
    maybe_stop(send_ready(state))
  end

  def handle_info(:retry, state), do: maybe_stop(send_ready(resume(state)))

  def handle_info(:room, state), do: {:noreply, wake_waiting(%{state | room_timer: nil})}

  def handle_info(info, state) do
    Logger.warning("Module #{__MODULE__} received unexpected info: #{inspect(info)})")
    {:noreply, state}
  end

  ## ===================================================================
  ## Critical path: batching
  ## ===================================================================

  # The open batch keeps each record encoded: its offset delta is the
  # record's index, so a cancel (cancel/2) encodes the later ones again.
  # As Java's RecordAccumulator, a record that does not fit in batch_size
  # (header included) starts the next batch; one record larger than
  # batch_size still gets a batch of its own, up to max_request_size.
  defp insert(key, value, ts, headers, size, from, cancel_ref, state) do
    batch = state.batch || new_batch(ts, state)
    {record, bytes} = Grada.Encode.record(batch.count, ts - batch.first_ts, key, value, headers)
    full = @batch_header + batch.bytes + bytes

    if batch.count > 0 and (full > state.batch_size or full > state.max_request_size) do
      insert(key, value, ts, headers, size, from, cancel_ref, send_ready(close_batch(state)))
    else
      add_record(record, bytes, ts, size, from, cancel_ref, batch, state)
    end
  end

  # Per record only the encoded record is kept (newest first): a record taken
  # out of the open batch (cancel/2) has the later ones encoded again from
  # their bytes, so key, value and headers need not be kept
  defp add_record(record, bytes, ts, size, from, cancel_ref, batch, state) do
    %Producer{batch_size: batch_size} = state
    index = batch.count

    batch = %{
      batch
      | records: [record | batch.records],
        count: index + 1,
        bytes: batch.bytes + bytes,
        buffered: batch.buffered + size,
        max_ts: max(ts, batch.max_ts),
        replies: if(from, do: [{from, index} | batch.replies], else: batch.replies)
    }

    batch =
      if cancel_ref,
        do: %{batch | cancel_refs: [{cancel_ref, index, size, from} | batch.cancel_refs]},
        else: batch

    state = %{state | batch: batch}

    cond do
      @batch_header + batch.bytes >= batch_size -> send_ready(close_batch(state))
      batch.count == 1 -> start_linger(state)
      true -> state
    end
  end

  defp new_batch(ts, state) do
    now = System.monotonic_time(:millisecond)
    %Batch{first_ts: ts, max_ts: ts, created_at: now, deadline: now + state.delivery_timeout}
  end

  # linger_ms 0 still lets records already in the mailbox join the batch
  defp start_linger(%Producer{linger_ms: 0} = state) do
    send(self(), :linger)
    %{state | linger: :now}
  end

  defp start_linger(%Producer{linger_ms: ms} = state),
    do: %{state | linger: Process.send_after(self(), :linger, ms)}

  defp close_batch(%Producer{batch: nil} = state), do: state

  defp close_batch(%Producer{batch: batch, linger: linger} = state) do
    if is_reference(linger), do: Process.cancel_timer(linger)
    # One binary per closed batch instead of terms per record: batches
    # waiting for room in flight (up to buffer_memory) cost the GC nothing
    batch = %{batch | records: [IO.iodata_to_binary(:lists.reverse(batch.records))]}
    # its bytes move to the client's count, until acknowledged or dropped.
    # Index 3 is this producer's share of that count (released if it is killed).
    :atomics.sub(state.buffer, 1, batch.buffered)
    :atomics.add(state.shared, 2, batch.buffered)
    :atomics.add(state.buffer, 3, batch.buffered)
    %{state | batch: nil, linger: nil, ready: :queue.in(batch, state.ready)}
  end

  # Sends queued batches while there is room in flight. During a retry round
  # nothing new is sent until the failed batches go first.
  defp send_ready(%Producer{retry_timer: timer} = state) when timer != nil, do: state

  defp send_ready(%Producer{retry: [_ | _], in_flight: in_flight} = state) do
    if :queue.is_empty(in_flight), do: retry_later(state), else: state
  end

  defp send_ready(state) do
    %Producer{ready: ready, in_flight: in_flight, max_in_flight: max} = state

    cond do
      # twice what can be in flight: when a request ends, the sender has the
      # next batch of every partition for the next one (as Java's sender
      # drains the accumulator); it sends at most one per partition per
      # request, so at most `max` in flight
      :queue.is_empty(ready) or :queue.len(in_flight) >= 2 * max ->
        state

      state.reset_producer? and not :queue.is_empty(in_flight) ->
        # renumber only once every sent batch is back
        state

      true ->
        case prepare(state) do
          {:ok, state} ->
            {{:value, batch}, ready} = :queue.out(ready)
            send_ready(send_batch(batch, %{state | ready: ready}))

          # keeps the connection (and its monitor) if only the producer id failed
          {:error, error, state} ->
            Logger.warning(
              "Producer #{state.topic}:#{state.partition} not ready: #{inspect(error)}"
            )

            retry_later(state)
        end
    end
  end

  defp send_batch(batch, state) do
    %Producer{topic: topic, partition: partition, sender: {sender, _mon}} = state
    {batch, state} = sequence(batch, state)

    record_batch =
      Grada.Encode.record_batch(
        batch.records,
        batch.count,
        batch.first_ts,
        batch.max_ts,
        state.codec,
        state.level,
        batch.producer,
        batch.base_sequence
      )

    # one binary: the sender and the socket only pass a reference to it
    ref = make_ref()
    batch_bin = IO.iodata_to_binary(record_batch)
    Grada.Sender.send_batch(sender, state.reply_to, ref, topic, partition, batch_bin)
    %{state | in_flight: :queue.in({ref, batch}, state.in_flight)}
  end

  # A batch keeps its sequence numbers across retries, unless the producer id
  # or epoch changed since it was numbered
  defp sequence(%Batch{producer: producer} = batch, %Producer{producer: producer} = state),
    do: {batch, state}

  defp sequence(batch, %Producer{idempotent?: false} = state),
    do: {%{batch | producer: state.producer}, state}

  defp sequence(batch, %Producer{producer: producer, next_sequence: seq} = state) do
    batch = %{batch | producer: producer, base_sequence: seq}
    {batch, %{state | next_sequence: band(seq + batch.count, 0x7FFFFFFF)}}
  end

  # This partition's part of the Produce response (Grada.Sender)
  defp produce_result(result, batch, state) do
    case result do
      {:ok, %{error: :duplicate_sequence_number}} ->
        completed({:ok, :unknown}, batch, state)

      {:ok, %{error: error}} ->
        failed(error, batch, state)

      {:ok, %{offset: offset}} ->
        completed({:ok, offset}, batch, state)

      {:ok, :no_ack} ->
        completed({:ok, :unknown}, batch, state)

      {:error, error} ->
        failed(error, batch, state)
    end
  end

  # Callers waiting for the ack get the offset of their own record: the base
  # offset of the batch plus their position (:unknown when acks are 0)
  defp completed(result, batch, state) do
    for {from, i} <- batch.replies do
      case result do
        {:ok, :unknown} -> reply(from, {:ok, :unknown}, state)
        {:ok, base_offset} -> reply(from, {:ok, base_offset + i}, state)
      end
    end

    release_batch(state, batch)
    batch_event(batch, :ok, state)
    wake_waiting(%{forget_cancels(state, batch) | retry_attempt: 0})
  end

  defp batch_event(batch, result, state) do
    measurements = %{
      records: batch.count,
      bytes: batch.bytes,
      latency_ms: System.monotonic_time(:millisecond) - batch.created_at
    }

    metadata = %{service: state.service_id, topic: state.topic, partition: state.partition}
    Grada.Telemetry.execute([:producer, :batch], measurements, Map.put(metadata, :result, result))
  end

  defp room?(state),
    do: :atomics.get(state.buffer, 1) + :atomics.get(state.shared, 2) <= state.buffer_memory

  # Callers of send/4 waiting for room go on while there is room
  defp wake_waiting(state) do
    case :queue.out(state.waiting) do
      {{:value, {_pid, ref} = from}, waiting} ->
        if room?(state) do
          GenServer.reply(from, :ok)
          wake_waiting(drop_cancel_ref(%{state | waiting: waiting}, ref))
        else
          check_room_later(state)
        end

      {:empty, _} ->
        state
    end
  end

  # Room may come from another partition's acknowledgements: check again soon
  defp check_room_later(%Producer{room_timer: nil} = state),
    do: %{state | room_timer: Process.send_after(self(), :room, @room_check_ms)}

  defp check_room_later(state), do: state

  # send_sync/4 callers, or send/4 callbacks
  defp reply({:callback, _pid, _tag, _ts} = callback, result, state),
    do: notify(callback, result, state.topic, state.partition)

  defp reply(from, result, _state), do: GenServer.reply(from, result)

  defp notify({:callback, pid, tag, ts}, result, topic, partition) do
    result =
      case result do
        {:ok, offset} ->
          {:ok,
           %Grada.RecordMetadata{
             topic: topic,
             partition: partition,
             offset: offset,
             timestamp: ts
           }}

        {:error, error} ->
          {:error, error}
      end

    send(pid, {tag, result})
  end

  ## ===================================================================
  ## Retries
  ## ===================================================================

  defp failed(error, batch, state) do
    retriable? = retriable_produce_error?(error) or error in @sequence_errors
    time_left? = System.monotonic_time(:millisecond) < batch.deadline

    if retriable? and time_left? do
      # the first failure of a round decides whether sequences are reset
      first? = state.retry == []
      reset? = state.reset_producer? or (first? and error in @sequence_errors)

      if first? do
        Logger.warning(
          "Producer #{state.topic}:#{state.partition} error #{inspect(error)} on broker " <>
            "#{state.broker_id}, retrying (attempt #{state.retry_attempt + 1})"
        )

        metadata = %{service: state.service_id, topic: state.topic, partition: state.partition}
        batches = 1 + :queue.len(state.in_flight)

        Grada.Telemetry.execute(
          [:producer, :retry],
          %{batches: batches},
          Map.put(metadata, :error, error)
        )
      end

      %{state | retry: [batch | state.retry], reset_producer?: reset?}
    else
      drop(error, batch, state)
    end
  end

  defp drop(error, batch, state) do
    Logger.warning(
      "Producer #{state.topic}:#{state.partition} dropped #{batch.count} records: #{inspect(error)}"
    )

    for {from, _i} <- batch.replies, do: reply(from, {:error, error}, state)
    release_batch(state, batch)
    batch_event(batch, {:error, error}, state)
    # a numbered batch leaves a sequence gap for the later ones
    reset? = state.reset_producer? or (state.idempotent? and batch.base_sequence >= 0)
    wake_waiting(%{forget_cancels(state, batch) | reset_producer?: reset?})
  end

  defp retry_later(state) do
    attempt = state.retry_attempt
    backoff = min(@retry_backoff_ms * Integer.pow(2, attempt), @retry_backoff_max_ms)
    timer = Process.send_after(self(), :retry, backoff)
    %{state | retry_timer: timer, retry_attempt: attempt + 1}
  end

  # Failed batches go back in front of the queue, in their original order,
  # batches past delivery_timeout_ms are dropped and the leader is looked up again
  defp resume(state) do
    ready = Enum.reduce(state.retry, state.ready, &:queue.in_r/2)
    refresh_leader(expire(%{state | retry_timer: nil, retry: [], ready: ready}))
  end

  defp refresh_leader(state) do
    case lookup_leader(state.service_id, state.topic, state.partition, true) do
      {:ok, leader} when leader == state.broker_id ->
        state

      {:ok, leader} ->
        Logger.info(
          "Producer #{state.topic}:#{state.partition} leader #{state.broker_id} -> #{leader}"
        )

        %Producer{close_sender(state) | broker_id: leader}

      {:error, error} ->
        Logger.warning("Producer #{state.topic}:#{state.partition} no leader: #{inspect(error)}")
        state
    end
  end

  defp expire(state) do
    now = System.monotonic_time(:millisecond)
    {expired, ready} = Enum.split_with(:queue.to_list(state.ready), &(&1.deadline <= now))

    Enum.reduce(expired, %{state | ready: :queue.from_list(ready)}, fn batch, state ->
      drop(:timeout, batch, state)
    end)
  end

  # Sender and producer id, before sending: {:ok, state} | {:error, reason, state}
  defp prepare(%Producer{sender: nil, broker_id: nil} = state),
    do: {:error, :leader_not_available, state}

  defp prepare(%Producer{sender: nil} = state) do
    case Grada.Sender.get(state.service_id, state.broker_id, state.partition, state.acks) do
      {:ok, pid} -> prepare(%{state | sender: {pid, Process.monitor(pid)}})
      {:error, error} -> {:error, error, state}
    end
  end

  # KIP-360: an existing id asks the broker to bump its epoch. -1/-1 (startup,
  # or an epoch that cannot grow past 32767) asks for a new id.
  defp prepare(%Producer{reset_producer?: true, producer: {id, epoch}} = state) do
    request =
      if id >= 0 and epoch >= 0 and epoch < 32_767,
        do: req_init_producer_id(producer_id: id, producer_epoch: epoch),
        else: req_init_producer_id()

    case Grada.Connection.send_request(%{service_id: state.service_id}, request) do
      {:ok, %{error: error}} when error in [:invalid_producer_epoch, :producer_fenced] ->
        {:error, error, %{state | producer: {-1, -1}}}

      {:ok, %{error: error}} ->
        {:error, error, state}

      {:ok, %{producer_id: id, producer_epoch: epoch}} ->
        {:ok, %{state | producer: {id, epoch}, next_sequence: 0, reset_producer?: false}}

      {:error, error} ->
        {:error, error, state}
    end
  end

  defp prepare(state), do: {:ok, state}

  defp close_sender(%Producer{sender: nil} = state), do: state

  defp close_sender(%Producer{sender: {pid, mon}} = state) do
    Process.demonitor(mon, [:flush])
    Grada.Sender.cancel(pid, state.reply_to, state.topic, state.partition)
    # batches handed to the old sender are sent again, after the new leader
    failed = :queue.to_list(state.in_flight)
    state = %{state | sender: nil, in_flight: :queue.new()}
    ready = Enum.reduce(Enum.reverse(failed), state.ready, fn {_, b}, q -> :queue.in_r(b, q) end)
    %{state | ready: ready}
  end

  defp maybe_stop(%Producer{stopping?: true} = state) do
    if state.batch == nil and :queue.is_empty(state.ready) and :queue.is_empty(state.in_flight) and
         state.retry == [],
       do: {:stop, :normal, state},
       else: noreply(state)
  end

  defp maybe_stop(state), do: noreply(state)

  # Records already in the mailbox are added in one go, without a trip
  # through gen_server for each; the queue is published once a batch closes
  defp records(state, 0), do: records_done(state)

  defp records(state, n) do
    receive do
      {:cancel, ref} ->
        records(cancel(ref, state), n)

      {:record, key, value, ts, headers, size, callback} ->
        records(insert(key, value, ts, headers, size, callback, nil, state), n - 1)
    after
      0 ->
        records_done(state)
    end
  end

  defp records_done(%Producer{stopping?: true, batch: batch} = state) when batch != nil,
    do: maybe_stop(send_ready(close_batch(state)))

  defp records_done(%Producer{batch: nil} = state), do: maybe_stop(state)
  defp records_done(state), do: noreply(state)

  # The call timed out before this process read it: drop the record and let
  # the caller retry. Bytes were reserved by the caller.
  defp take_cancel(state, ref, size) do
    case Map.pop(state.cancels, ref) do
      {nil, _} ->
        :go

      {_expire_at, cancels} ->
        :atomics.sub(state.buffer, 1, size)
        {:cancelled, %{state | cancels: cancels}}
    end
  end

  # :cancelled when the record was still in the open batch. A closed batch
  # replies :ok to a send/4 waiter (the record will be produced) and leaves
  # a send_sync/4 caller waiting for the produce result.
  defp cancel(ref, state) do
    case take_open(state, ref) do
      {size, reply_to, state} ->
        :atomics.sub(state.buffer, 1, size)
        reply_cancel(reply_to, state)
        wake_waiting(reply_waiter(state, ref, :cancelled))

      :not_open ->
        cond do
          waiting?(state, ref) ->
            reply_waiter(state, ref, :ok)

          batch_has_ref?(state, ref) ->
            state

          true ->
            now = System.monotonic_time(:millisecond)
            cancels = prune_cancels(state.cancels, now)
            %{state | cancels: Map.put(cancels, ref, now + state.delivery_timeout)}
        end
    end
  end

  defp drop_cancel_ref(%Producer{batch: nil} = state, _ref), do: state

  defp drop_cancel_ref(%Producer{batch: batch} = state, ref),
    do: %{state | batch: %{batch | cancel_refs: List.keydelete(batch.cancel_refs, ref, 0)}}

  defp prune_cancels(cancels, _now) when map_size(cancels) == 0, do: cancels

  defp prune_cancels(cancels, now),
    do: Map.filter(cancels, fn {_ref, expire_at} -> expire_at > now end)

  defp waiting?(state, ref) do
    Enum.any?(:queue.to_list(state.waiting), fn
      {_pid, ^ref} -> true
      _ -> false
    end)
  end

  defp take_open(%Producer{batch: nil}, _ref), do: :not_open

  defp take_open(%Producer{batch: %Batch{cancel_refs: refs}} = state, ref) do
    case List.keyfind(refs, ref, 0) do
      nil ->
        :not_open

      {^ref, index, size, reply_to} ->
        state =
          if state.batch.count == 1,
            do: clear_open(state),
            else: %{state | batch: drop_open(state.batch, index)}

        {size, reply_to, state}
    end
  end

  defp clear_open(state) do
    if is_reference(state.linger), do: Process.cancel_timer(state.linger)
    %{state | batch: nil, linger: nil}
  end

  # Takes record `index` out of the open batch. The later ones move one
  # offset down: only that delta is encoded again, from their bytes (key,
  # value and headers are copied). Timestamp deltas stay: they count from the
  # batch's first timestamp, which need not be a record's.
  defp drop_open(%Batch{records: newest_first, count: count} = batch, index) do
    {later, [_dropped | earlier]} = Enum.split(newest_first, count - 1 - index)
    records = Enum.map(later, &one_offset_down/1) ++ earlier
    shifted = fn i -> if i > index, do: i - 1, else: i end
    {_ref, _index, size, _reply_to} = List.keyfind(batch.cancel_refs, index, 1)

    %{
      batch
      | records: records,
        count: count - 1,
        bytes: IO.iodata_length(records),
        buffered: batch.buffered - size,
        max_ts:
          max(batch.first_ts, batch.first_ts + Enum.max(Enum.map(records, &timestamp_delta/1))),
        replies: for({from, i} <- batch.replies, i != index, do: {from, shifted.(i)}),
        cancel_refs:
          for({r, i, s, f} <- batch.cancel_refs, i != index, do: {r, shifted.(i), s, f})
    }
  end

  # An encoded record with its offset delta one lower
  defp one_offset_down(record) do
    {_length, <<attrs::8, r::binary>>} = Grada.Decode.varint(IO.iodata_to_binary(record))
    {timestamp_delta, r} = Grada.Decode.varint(r)
    {offset_delta, r} = Grada.Decode.varint(r)

    body = [
      <<attrs>>,
      Grada.Encode.varint(timestamp_delta),
      Grada.Encode.varint(offset_delta - 1),
      r
    ]

    [Grada.Encode.varint(IO.iodata_length(body)) | body]
  end

  defp timestamp_delta(record) do
    {_length, <<_attrs::8, r::binary>>} = Grada.Decode.varint(IO.iodata_to_binary(record))
    {timestamp_delta, _} = Grada.Decode.varint(r)
    timestamp_delta
  end

  defp reply_cancel(nil, _state), do: :ok

  defp reply_cancel({:callback, _, _, _} = callback, state),
    do: notify(callback, {:error, :timeout}, state.topic, state.partition)

  defp reply_cancel(from, _state), do: GenServer.reply(from, :cancelled)

  defp reply_waiter(state, ref, reply) do
    {waiting, from} = take_waiter(:queue.to_list(state.waiting), ref, [])
    if from, do: GenServer.reply(from, reply)
    %{state | waiting: waiting}
  end

  defp take_waiter([{_pid, ref} = from | rest], ref, acc),
    do: {:queue.from_list(:lists.reverse(acc, rest)), from}

  defp take_waiter([other | rest], ref, acc), do: take_waiter(rest, ref, [other | acc])
  defp take_waiter([], _ref, acc), do: {:queue.from_list(:lists.reverse(acc)), nil}

  defp batch_has_ref?(state, ref) do
    batches =
      :queue.to_list(state.ready) ++
        state.retry ++ Enum.map(:queue.to_list(state.in_flight), &elem(&1, 1))

    Enum.any?(batches, &List.keymember?(&1.cancel_refs, ref, 0))
  end

  defp forget_cancels(state, batch) do
    cancels = Enum.reduce(batch.cancel_refs, state.cancels, &Map.delete(&2, elem(&1, 0)))
    %{state | cancels: cancels}
  end

  # Outside the producer: :kill skips terminate/2, and a link would die with it.
  defp watch(pid, service_id, topic, partition, buffer, shared) do
    spawn(fn ->
      ref = Process.monitor(pid)

      receive do
        {:DOWN, ^ref, :process, ^pid, _reason} ->
          forget(service_id, topic, partition, pid, buffer, shared)
      end
    end)
  end

  defp forget(service_id, topic, partition, pid, buffer, shared) do
    key = id(service_id, topic, partition)

    case :persistent_term.get(key, nil) do
      {^pid, _} -> :persistent_term.erase(key)
      _ -> :ok
    end

    release_charged(buffer, shared)
  end

  # Atomically claim the bytes this producer charged to the shared counter.
  defp release_charged(buffer, shared) do
    charged = :atomics.exchange(buffer, 3, 0)
    if charged > 0, do: :atomics.sub(shared, 2, charged)
    :ok
  end

  defp release_batch(state, batch) do
    :atomics.sub(state.shared, 2, batch.buffered)
    :atomics.sub(state.buffer, 3, batch.buffered)
  end

  # Publishes the batches waiting or in flight, for the partitioner
  defp noreply(state) do
    queued = :queue.len(state.ready) + :queue.len(state.in_flight) + length(state.retry)
    :atomics.put(state.buffer, 2, queued)
    {:noreply, state}
  end

  defp acks(0), do: 0
  defp acks(1), do: 1
  defp acks(-1), do: -1
  defp acks(:all), do: -1

  # Resolve the partition leader from cache, or by forcing a metadata refresh.
  defp lookup_leader(service_id, topic, partition, force?) do
    cached =
      if force?,
        do: nil,
        else: Grada.Service.get_cached_topic(service_id, topic)

    case cached do
      {_num, %{^partition => %{leader: leader}}, _sticky}
      when is_integer(leader) and leader >= 0 ->
        {:ok, leader}

      {_num, %{^partition => _}, _sticky} ->
        {:error, :leader_not_available}

      {_num, _partitions, _sticky} ->
        {:error, :partition_not_found}

      nil ->
        case Grada.update_metadata(service_id) do
          {:ok, _brokers, topics} -> leader_from_topics(topics, topic, partition)
          {:error, error} -> {:error, error}
        end
    end
  end

  @doc false
  def leader_from_topics(topics, topic, partition) when is_map(topics) do
    case topics do
      %{^topic => %{partitions: %{^partition => %{leader: leader}}}}
      when is_integer(leader) and leader >= 0 ->
        {:ok, leader}

      %{^topic => %{partitions: %{^partition => _}}} ->
        {:error, :leader_not_available}

      %{^topic => %{error: error}} ->
        {:error, error}

      %{^topic => _} ->
        {:error, :partition_not_found}

      _ ->
        {:error, :topic_not_found}
    end
  end

  @doc false
  def retriable_produce_error?(error) when error in @retriable_errors, do: true
  def retriable_produce_error?(error), do: Grada.Util.transport_error?(error)
end

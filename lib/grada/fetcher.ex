# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Fetcher do
  @moduledoc """
  Fetches the partitions that the partition consumers (`Grada.Consumer`)
  read from one broker, as the Java client's fetcher: one connection, one
  Fetch request in flight with every partition that has room for more
  records, and a fetch session (KIP-227), so that after the first request
  only the partitions whose position changed are listed.

  The response is only split per partition (sub-binaries of the response,
  no copy): each consumer gets its records undecoded and decodes them itself,
  so partitions are decoded in parallel.

  A consumer subscribes its partition at an offset (`fetch/6`). The fetcher
  then reads ahead by itself, from the offset after the last complete batch
  it delivered, up to `@credit` deliveries the consumer has not processed
  yet; the consumer gives each one back with `ack/4` once processed. A
  partition out of credit leaves the session until it has room again.

  As in Java, `fetch_max_bytes` bounds what the client holds: the fetchers of
  a client count the bytes they delivered that their consumers have not
  processed yet, and a fetcher sends no request while they reach
  `fetch_max_bytes`, and asks for no more than what is left. A fetcher with
  nothing delivered pending asks anyway, so every broker makes progress.

  Kafka handles one request per connection at a time and a Fetch with no
  data waits `fetch_max_wait_ms`, so a partition that gets its credit back
  during such a wait would wait for it too, and so would a partition
  subscribed meanwhile. The fetcher asks with no wait, and long-polls only
  after an empty response while every partition has credit; after an empty
  response with a partition out of credit it waits for a credit (or
  `fetch_max_wait_ms`) before asking again.

  Each delivery is `{{:grada_fetch, ref}, offset, sent, result}`: the offset
  the records start at, when the request was sent (monotonic native time),
  and `{:ok, %{records, aborted, high_watermark}}`, `{:error,
  {:partition_error, error}}` or `{:error, error}` (the request failed). After
  an error the partition is unsubscribed.
  """
  use GenServer
  require Logger
  import Grada.Requests

  alias __MODULE__

  @fetch api_key(:FETCH)

  # Deliveries a partition may have that its consumer has not processed
  @credit 2

  @session_errors [:fetch_session_id_not_found, :invalid_fetch_session_epoch]

  defmodule Partition do
    @moduledoc false
    # pending: the sizes of the deliveries not processed yet, oldest first
    defstruct [:consumer, :ref, :offset, :leader_epoch, :mon, credit: 0, pending: []]
  end

  defstruct [
    :service_id,
    :broker_id,
    :max_wait,
    :max_bytes,
    :partition_max_bytes,
    :isolation_level,
    :timeout,
    # the client's delivered bytes not processed yet (Grada.Config.consumers/1),
    # and this fetcher's part of them
    :shared,
    scope: :default,
    buffered: 0,
    # connection pid and monitor, and the Fetch version it negotiated
    conn: nil,
    vsn: nil,
    # {topic, partition} => %Partition{}
    partitions: %{},
    # the broker's session: {id, epoch} ({0, 0}: none yet) and what it holds,
    # {topic, partition} => {offset, leader_epoch}
    session: {0, 0},
    in_session: %{},
    # the request in flight: {ref, sent, session partitions once it succeeds}
    in_flight: nil,
    # the last response brought nothing: the next request may long-poll
    poll?: false,
    # an empty response while a partition was out of credit: wait for a credit
    idle?: false,
    idle_timer: nil,
    # waiting for another broker's fetcher to release shared fetch_max_bytes
    room_timer: nil,
    # a broker quota holds the next request for a while (KIP-219)
    throttled?: false
  ]

  ## ===================================================================
  ## Consumer side
  ## ===================================================================

  @doc false
  # The fetcher of `broker_id` (optionally isolated under `scope`), started if needed
  def get(service_id, broker_id, scope \\ :default) do
    case Grada.Util.reg_whereis(id(service_id, broker_id, scope)) do
      pid when is_pid(pid) -> {:ok, pid}
      nil -> start(service_id, broker_id, scope)
    end
  end

  @doc false
  # Fetches the partition from `offset` on, for the calling consumer; replaces
  # an earlier subscription of the partition
  def fetch(pid, ref, topic, partition, offset, leader_epoch),
    do: GenServer.cast(pid, {:fetch, self(), ref, {topic, partition}, offset, leader_epoch})

  @doc false
  # A delivery of subscription `ref` was processed
  def ack(pid, ref, topic, partition), do: GenServer.cast(pid, {:ack, ref, {topic, partition}})

  @doc false
  def cancel(pid, ref, topic, partition),
    do: GenServer.cast(pid, {:cancel, ref, {topic, partition}})

  defp start(service_id, broker_id, scope) do
    child_id = if scope == :default, do: {:fetcher, broker_id}, else: {:fetcher, broker_id, scope}

    spec = %{
      id: child_id,
      start: {__MODULE__, :start_link, [service_id, broker_id, scope]},
      restart: :temporary,
      shutdown: 5000,
      type: :worker,
      modules: [__MODULE__]
    }

    case Grada.ConsumerSup.add_child(service_id, spec) do
      {:ok, pid} -> {:ok, pid}
      {:error, {:already_started, pid}} -> {:ok, pid}
      {:error, error} -> {:error, error}
    end
  end

  @doc false
  def start_link(service_id, broker_id, scope \\ :default) do
    name = {:via, Registry, {Grada.ProcReg, id(service_id, broker_id, scope)}}
    GenServer.start_link(__MODULE__, {service_id, broker_id, scope}, name: name)
  end

  defp id(service_id, broker_id, :default), do: {__MODULE__, service_id, broker_id}
  defp id(service_id, broker_id, scope), do: {__MODULE__, service_id, broker_id, scope}

  ## ===================================================================
  ## gen_server
  ## ===================================================================

  @impl true
  def init({service_id, broker_id}), do: init({service_id, broker_id, :default})

  def init({service_id, broker_id, scope}) do
    # the supervisor's exit reaches terminate/2, which gives back what this
    # fetcher holds
    Process.flag(:trap_exit, true)
    config = Grada.Config.get_config(service_id)

    state = %Fetcher{
      service_id: service_id,
      broker_id: broker_id,
      scope: scope,
      max_wait: config.fetch_max_wait_ms,
      max_bytes: config.fetch_max_bytes,
      partition_max_bytes: config.max_partition_fetch_bytes,
      isolation_level: if(config.isolation_level == :read_uncommitted, do: 0, else: 1),
      timeout: config.request_timeout_ms + config.fetch_max_wait_ms,
      shared: Grada.Config.consumers(service_id)
    }

    {:ok, state}
  end

  @impl true
  def handle_cast({:fetch, consumer, ref, tp, offset, leader_epoch}, state) do
    {mon, state} =
      case Map.get(state.partitions, tp) do
        %Partition{consumer: ^consumer, mon: mon} = old ->
          {mon, release(state, old)}

        %Partition{mon: mon} = old ->
          demonitor(mon)
          {Process.monitor(consumer), release(state, old)}

        nil ->
          {Process.monitor(consumer), state}
      end

    partition = %Partition{
      consumer: consumer,
      ref: ref,
      offset: offset,
      leader_epoch: leader_epoch,
      mon: mon,
      credit: @credit
    }

    state = %{state | partitions: Map.put(state.partitions, tp, partition), poll?: false}
    {:noreply, send_ready(active(state))}
  end

  def handle_cast({:ack, ref, tp}, state) do
    case Map.get(state.partitions, tp) do
      %Partition{ref: ^ref, credit: credit, pending: [size | pending]} = partition ->
        partitions =
          Map.put(state.partitions, tp, %{partition | credit: credit + 1, pending: pending})

        state = release(%{state | partitions: partitions}, size)
        {:noreply, send_ready(active(state))}

      _ ->
        {:noreply, state}
    end
  end

  def handle_cast({:cancel, ref, tp}, state) do
    case Map.get(state.partitions, tp) do
      %Partition{ref: ^ref, mon: mon} = partition ->
        demonitor(mon)
        state = release(state, partition)
        {:noreply, send_ready(active(%{state | partitions: Map.delete(state.partitions, tp)}))}

      _ ->
        {:noreply, state}
    end
  end

  @impl true
  def handle_info({{:grada_fetch, req_ref}, result}, %Fetcher{in_flight: {req_ref, _, _}} = state) do
    {_, sent, in_session} = state.in_flight
    state = %{state | in_flight: nil}

    case result do
      {:ok, {_api_key, vsn, body}} ->
        {:noreply,
         send_ready(response(Grada.Decode.fetch_response(vsn, body), sent, in_session, state))}

      {:error, error} ->
        Logger.info("Fetcher for broker #{state.broker_id} request failed: #{inspect(error)}")
        {:noreply, fail_all(error, sent, disconnect(state))}
    end
  end

  def handle_info({{:grada_fetch, _req_ref}, _result}, state), do: {:noreply, state}

  def handle_info(:idle, state), do: {:noreply, send_ready(active(%{state | idle_timer: nil}))}

  def handle_info(:room, state), do: {:noreply, send_ready(%{state | room_timer: nil})}

  def handle_info(:unthrottle, state), do: {:noreply, send_ready(%{state | throttled?: false})}

  def handle_info({:DOWN, mon, :process, _pid, reason}, %Fetcher{conn: {_, mon}} = state) do
    Logger.info("Fetcher for broker #{state.broker_id} connection down: #{inspect(reason)}")
    sent = if state.in_flight, do: elem(state.in_flight, 1), else: System.monotonic_time()
    {:noreply, fail_all(:closed, sent, %{state | conn: nil, in_flight: nil})}
  end

  # a consumer stopped: its partition leaves the next request
  def handle_info({:DOWN, mon, :process, _pid, _reason}, state) do
    {gone, partitions} =
      Enum.split_with(state.partitions, fn {_tp, %Partition{mon: m}} -> m == mon end)

    state =
      Enum.reduce(gone, %{state | partitions: Map.new(partitions)}, &release(&2, elem(&1, 1)))

    state = if gone != [], do: active(state), else: state
    {:noreply, send_ready(state)}
  end

  def handle_info(info, state) do
    Logger.warning("Module #{__MODULE__} received unexpected info: #{inspect(info)}")
    {:noreply, state}
  end

  @impl true
  def terminate(_reason, state), do: release(state, state.buffered)

  ## ===================================================================
  ## Fetching
  ## ===================================================================

  # A credit came back or a partition was added: no more waiting
  defp active(%Fetcher{idle_timer: nil} = state), do: %{state | idle?: false}

  defp active(%Fetcher{idle_timer: timer} = state) do
    Process.cancel_timer(timer)
    %{state | idle?: false, idle_timer: nil}
  end

  defp send_ready(%Fetcher{in_flight: nil, throttled?: false, idle?: false} = state) do
    fetchable =
      for {tp, %Partition{credit: c} = p} <- state.partitions, c > 0, into: %{}, do: {tp, p}

    # the client's deliveries not processed yet leave room for this request
    room = state.max_bytes - :atomics.get(state.shared, 1)

    cond do
      fetchable == %{} ->
        state

      room <= 0 and state.buffered > 0 ->
        check_room_later(state)

      true ->
        state = cancel_room_timer(state)

        case connect(state) do
          {:ok, state} ->
            send_request(fetchable, max(room, 1), state)

          {:error, error, state} ->
            Logger.info("Fetcher for broker #{state.broker_id} cannot connect: #{inspect(error)}")
            fail_all(error, System.monotonic_time(), state)
        end
    end
  end

  defp send_ready(state), do: state

  # A full request (no session yet) lists every partition with credit; an
  # incremental one only those whose position changed, and forgets those
  # without credit
  defp send_request(fetchable, max_bytes, state) do
    %Fetcher{session: {session_id, epoch}, in_session: in_session, vsn: vsn} = state

    wanted =
      for {tp, %Partition{offset: o, leader_epoch: e}} <- fetchable, into: %{}, do: {tp, {o, e}}

    {listed, forgotten, epoch} =
      cond do
        vsn < 7 ->
          {wanted, [], -1}

        epoch == 0 ->
          {wanted, [], 0}

        true ->
          listed = :maps.filter(fn tp, pos -> Map.get(in_session, tp) != pos end, wanted)
          forgotten = for tp <- Map.keys(in_session), not Map.has_key?(wanted, tp), do: tp
          {listed, forgotten, epoch}
      end

    # long-poll only after an empty response and while no partition is out of
    # credit: a partition subscribed meanwhile would wait for it
    max_wait =
      if state.poll? and map_size(fetchable) == map_size(state.partitions),
        do: state.max_wait,
        else: 0

    request =
      req_fetch(
        topics:
          by_topic(
            listed,
            &req_fetch_partition(
              partition: &1,
              offset: elem(&2, 0),
              max_bytes: state.partition_max_bytes,
              leader_epoch: elem(&2, 1)
            )
          ),
        max_wait_time: max_wait,
        min_bytes: 1,
        max_bytes: max_bytes,
        isolation_level: state.isolation_level,
        session_id: session_id,
        session_epoch: epoch,
        forgotten: for({topic, ps} <- group(forgotten), do: {topic, ps})
      )

    {conn, _mon} = state.conn
    req_ref = make_ref()
    Grada.Connection.send_async(conn, request, state.timeout, {:grada_fetch, req_ref})
    # what the session holds once the broker accepts this request
    next_session = Map.merge(Map.drop(in_session, forgotten), listed)
    %{state | in_flight: {req_ref, System.monotonic_time(), next_session}}
  end

  defp response({throttle, error, _session_id, _topics}, _sent, _in_session, state)
       when error in @session_errors do
    Logger.info("Fetcher for broker #{state.broker_id} session reset: #{inspect(error)}")
    throttle(%{state | session: {0, 0}, in_session: %{}}, throttle)
  end

  defp response({throttle, :no_error, session_id, topics}, sent, in_session, state) do
    state = next_session(session_id, in_session, state)
    {state, delivered?} = deliver(topics, sent, in_session, state)
    state = %{state | poll?: not delivered?}
    # nothing came while a partition waits for credit: wait for it
    out_of_credit? = Enum.any?(state.partitions, fn {_, %Partition{credit: c}} -> c == 0 end)
    state = if not delivered? and out_of_credit?, do: idle(state), else: state
    throttle(state, throttle)
  end

  defp response({throttle, error, _session_id, _topics}, sent, _in_session, state) do
    Logger.warning("Fetcher for broker #{state.broker_id} fetch failed: #{inspect(error)}")
    throttle(fail_all(error, sent, reset_session(state)), throttle)
  end

  # Session ids and epochs as Java's FetchSessionHandler: a full request that
  # returns id 0 means the broker keeps no session, and every request is full
  defp next_session(_session_id, _in_session, %Fetcher{vsn: vsn} = state) when vsn < 7, do: state

  defp next_session(0, _in_session, state), do: %{state | session: {0, 0}, in_session: %{}}

  defp next_session(session_id, in_session, %Fetcher{session: {_, epoch}} = state) do
    epoch = if epoch >= 0x7FFFFFFF, do: 1, else: epoch + 1
    %{state | session: {session_id, epoch}, in_session: in_session}
  end

  defp reset_session(state), do: %{state | session: {0, 0}, in_session: %{}}

  defp idle(state),
    do: %{state | idle?: true, idle_timer: Process.send_after(self(), :idle, state.max_wait)}

  # Each partition with records gets them, if they start where its consumer
  # waits: the broker read from the position the session holds
  defp deliver(topics, sent, in_session, state) do
    Enum.reduce(topics, {state, false}, fn {topic, partitions}, acc ->
      Enum.reduce(partitions, acc, fn {partition, data}, {state, delivered?} ->
        tp = {topic, partition}

        case {Map.get(state.partitions, tp), Map.get(in_session, tp)} do
          {%Partition{offset: offset} = p, {offset, _}} ->
            deliver(tp, p, data, sent, state, delivered?)

          _ ->
            {state, delivered?}
        end
      end)
    end)
  end

  defp deliver(tp, p, %{error: error}, sent, state, _delivered?) do
    send(p.consumer, {{:grada_fetch, p.ref}, p.offset, sent, {:error, {:partition_error, error}}})
    demonitor(p.mon)
    state = release(state, p)
    {%{state | partitions: Map.delete(state.partitions, tp)}, true}
  end

  defp deliver(tp, p, %{records: records} = data, sent, state, delivered?) do
    case Grada.Decode.next_offset(records) do
      nil ->
        {state, delivered?}

      next ->
        send(p.consumer, {{:grada_fetch, p.ref}, p.offset, sent, {:ok, data}})
        size = byte_size(records)
        :atomics.add(state.shared, 1, size)
        p = %{p | offset: next, credit: p.credit - 1, pending: p.pending ++ [size]}

        state = %{
          state
          | partitions: Map.put(state.partitions, tp, p),
            buffered: state.buffered + size
        }

        {state, true}
    end
  end

  # As Java: nothing more is sent to a broker that throttled us until the
  # time it gave
  defp throttle(state, ms) when ms > 0 do
    metadata = %{service: state.service_id, broker_id: state.broker_id, api: :fetch}
    Grada.Telemetry.execute([:throttle], %{throttle_ms: ms}, metadata)
    if not state.throttled?, do: Process.send_after(self(), :unthrottle, ms)
    %{state | throttled?: true}
  end

  defp throttle(state, _ms), do: state

  # The request failed: every subscribed partition gets the error and is
  # unsubscribed (its consumer looks up the leader and subscribes again)
  defp fail_all(error, sent, state) do
    for {_tp, p} <- state.partitions do
      send(p.consumer, {{:grada_fetch, p.ref}, p.offset, sent, {:error, error}})
      demonitor(p.mon)
    end

    %{reset_session(release(state, state.buffered)) | partitions: %{}}
  end

  # Deliveries that will not be acknowledged (or were) leave the count
  defp release(state, %Partition{pending: pending}), do: release(state, Enum.sum(pending))
  defp release(state, 0), do: state

  defp release(state, bytes) do
    :atomics.sub(state.shared, 1, bytes)
    %{state | buffered: state.buffered - bytes}
  end

  # [{topic, [fun.(partition, value)]}] from %{{topic, partition} => value}
  defp by_topic(map, fun) do
    map
    |> Enum.group_by(fn {{topic, _}, _} -> topic end, fn {{_, p}, v} -> fun.(p, v) end)
    |> Enum.map(fn {topic, partitions} ->
      req_fetch_topic(name: topic, partitions: partitions)
    end)
  end

  defp group(tps), do: Enum.group_by(tps, &elem(&1, 0), &elem(&1, 1))

  defp connect(%Fetcher{conn: nil, scope: scope} = state) do
    group = if scope == :default, do: :fetcher, else: {:fetcher, scope}

    case Grada.Connection.connect(state.service_id, state.broker_id, group) do
      {:ok, pid} ->
        vsn = Grada.Encode.api_vsn(state.service_id, @fetch)
        {:ok, %{state | conn: {pid, Process.monitor(pid)}, vsn: vsn}}

      {:error, error} ->
        {:error, error, state}
    end
  end

  defp connect(state), do: {:ok, state}

  defp disconnect(%Fetcher{conn: nil} = state), do: state

  defp disconnect(%Fetcher{conn: {pid, mon}} = state) do
    Process.demonitor(mon, [:flush])
    Grada.Connection.stop(pid)
    %{state | conn: nil}
  end

  defp check_room_later(%Fetcher{room_timer: nil} = state),
    do: %{state | room_timer: Process.send_after(self(), :room, 20)}

  defp check_room_later(state), do: state

  defp cancel_room_timer(%Fetcher{room_timer: nil} = state), do: state

  defp cancel_room_timer(%Fetcher{room_timer: timer} = state) do
    Process.cancel_timer(timer)
    %{state | room_timer: nil}
  end

  defp demonitor(mon) do
    Process.demonitor(mon, [:flush])
    nil
  end
end

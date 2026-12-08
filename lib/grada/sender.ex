# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Sender do
  @moduledoc """
  Sends the batches of the partition producers (`Grada.Producer`) led by one
  broker, as the Java client's sender thread: one connection, and each
  Produce request carries one batch per partition, as many partitions as
  are ready, up to `max_request_size` bytes, with up to
  `max_in_flight_requests_per_connection` requests in flight.

  Kafka handles one request per connection at a time, so a broker can have
  `connections_per_broker` senders, each with its own connection; a
  partition always uses the same one (`partition` mod
  `connections_per_broker`). A request has one `acks`: producers with
  another `acks` (a configuration change) use other senders.

  Batches arrive encoded (one binary each) and are only framed here; the
  response is split per partition and each producer gets
  `{{:grada_produce, ref}, result}` for its batches, in the order it sent
  them, as a priority message (a priority alias, in `Grada.Util`): a producer
  with a long mailbox of records hands its next batch over as soon as the
  previous one is acknowledged, as Java's sender thread does not wait for
  the threads that append. When the connection is lost, every batch of the sender fails with
  `:closed`, those in flight and those waiting, so each producer retries
  them in order.
  """
  use GenServer
  require Logger
  import Grada.Requests

  alias __MODULE__

  @produce api_key(:PRODUCE)
  @drain_batches 256
  @request_framing 128
  @partition_framing 64

  defstruct [
    :service_id,
    :broker_id,
    :index,
    :acks,
    :max_in_flight,
    # connection pid and monitor, and the Produce version it negotiated
    conn: nil,
    vsn: nil,
    # {producer, ref, {topic, partition}, batch} waiting, in arrival order
    pending: :queue.new(),
    # request ref => {[{producer, ref, {topic, partition}}], sent at, bytes},
    # and the refs in the order they were sent
    in_flight: %{},
    sent: :queue.new(),
    # a broker quota holds the next request for a while (KIP-219)
    throttled?: false
  ]

  ## ===================================================================
  ## Producer side
  ## ===================================================================

  @doc false
  # The sender of `broker_id` for `partition` and `acks` (-1, 0 or 1),
  # started if needed
  def get(service_id, broker_id, partition, acks) do
    index = {rem(partition, Grada.Config.get_config(service_id).connections_per_broker), acks}

    case Grada.Util.reg_whereis(id(service_id, broker_id, index)) do
      pid when is_pid(pid) -> {:ok, pid}
      nil -> start(service_id, broker_id, index)
    end
  end

  @doc false
  # Hands an encoded batch over: `reply_to` (the producer's priority alias)
  # gets {{:grada_produce, ref}, result}
  def send_batch(pid, reply_to, ref, topic, partition, batch),
    do: GenServer.cast(pid, {:batch, reply_to, ref, {topic, partition}, batch})

  @doc false
  # Forgets the batches of this producer for this partition that are not sent
  # yet (the producer moved to another leader)
  def cancel(pid, reply_to, topic, partition),
    do: GenServer.cast(pid, {:cancel, reply_to, {topic, partition}})

  defp start(service_id, broker_id, index) do
    spec = %{
      id: {:sender, broker_id, index},
      start: {__MODULE__, :start_link, [service_id, broker_id, index]},
      restart: :temporary,
      shutdown: 5000,
      type: :worker,
      modules: [__MODULE__]
    }

    case Grada.ProducerSup.add_child(service_id, spec) do
      {:ok, pid} -> {:ok, pid}
      {:error, {:already_started, pid}} -> {:ok, pid}
      {:error, error} -> {:error, error}
    end
  end

  @doc false
  def start_link(service_id, broker_id, index) do
    name = {:via, Registry, {Grada.ProcReg, id(service_id, broker_id, index)}}
    GenServer.start_link(__MODULE__, {service_id, broker_id, index}, name: name)
  end

  defp id(service_id, broker_id, index), do: {__MODULE__, service_id, broker_id, index}

  ## ===================================================================
  ## gen_server
  ## ===================================================================

  @impl true
  def init({service_id, broker_id, {_, acks} = index}) do
    config = Grada.Config.get_config(service_id)
    max_in_flight = config.max_in_flight_requests_per_connection

    # One batch per partition per request: with idempotence, at most the 5
    # Kafka deduplicates in flight per partition, as the producers
    max_in_flight =
      if config.enable_idempotence and acks == -1, do: min(max_in_flight, 5), else: max_in_flight

    state = %Sender{
      service_id: service_id,
      broker_id: broker_id,
      index: index,
      acks: acks,
      max_in_flight: max_in_flight
    }

    {:ok, state}
  end

  # Batches already in the mailbox join the same request
  @impl true
  def handle_cast({:batch, producer, ref, tp, batch}, state),
    do:
      {:noreply,
       send_ready(
         batches(:queue.in({producer, ref, tp, batch}, state.pending), state, @drain_batches)
       )}

  def handle_cast({:cancel, producer, tp}, state) do
    pending =
      :queue.filter(fn {p, _ref, t, _batch} -> p != producer or t != tp end, state.pending)

    {:noreply, %{state | pending: pending}}
  end

  @impl true
  # As Java's NetworkClient, a request that fails (connection closing,
  # timeout) disconnects: every batch fails in the order sent, as producers
  # expect their results
  def handle_info({{:grada_send, req_ref}, {:error, error}}, state) do
    case Map.has_key?(state.in_flight, req_ref) do
      true ->
        Logger.info("Sender for broker #{state.broker_id} request failed: #{inspect(error)}")
        {:noreply, fail_all(error, disconnect(state))}

      false ->
        {:noreply, state}
    end
  end

  def handle_info({{:grada_send, req_ref}, result}, state) do
    case Map.pop(state.in_flight, req_ref) do
      {nil, _} ->
        {:noreply, state}

      {{entries, _, _} = request, in_flight} ->
        throttle = reply(entries, result)
        request_event(request, :ok, state)
        sent = :queue.filter(&(&1 != req_ref), state.sent)
        state = throttle(%{state | in_flight: in_flight, sent: sent}, throttle)
        {:noreply, send_ready(state)}
    end
  end

  def handle_info(:unthrottle, state), do: {:noreply, send_ready(%{state | throttled?: false})}

  def handle_info({:DOWN, mon, :process, _pid, reason}, %Sender{conn: {_, mon}} = state) do
    Logger.info("Sender for broker #{state.broker_id} connection down: #{inspect(reason)}")
    {:noreply, fail_all(:closed, %{state | conn: nil})}
  end

  def handle_info(info, state) do
    Logger.warning("Module #{__MODULE__} received unexpected info: #{inspect(info)}")
    {:noreply, state}
  end

  ## ===================================================================
  ## Sending
  ## ===================================================================

  defp batches(pending, state, 0), do: %{state | pending: pending}

  defp batches(pending, state, n) do
    receive do
      {:"$gen_cast", {:batch, producer, ref, tp, batch}} ->
        batches(:queue.in({producer, ref, tp, batch}, pending), state, n - 1)

      {:"$gen_cast", {:cancel, producer, tp}} ->
        pending =
          :queue.filter(fn {p, _ref, t, _batch} -> p != producer or t != tp end, pending)

        batches(pending, state, n - 1)
    after
      0 -> %{state | pending: pending}
    end
  end

  # As Java: nothing more is sent to a broker that throttled us until the
  # time it gave
  defp request_event({entries, started, bytes}, result, state) do
    measurements = %{
      duration: System.monotonic_time() - started,
      batches: length(entries),
      bytes: bytes
    }

    metadata = %{service: state.service_id, broker_id: state.broker_id, result: result}
    Grada.Telemetry.execute([:producer, :request], measurements, metadata)
  end

  defp throttle(state, ms) when ms > 0 do
    metadata = %{service: state.service_id, broker_id: state.broker_id, api: :produce}
    Grada.Telemetry.execute([:throttle], %{throttle_ms: ms}, metadata)

    if not state.throttled?, do: Process.send_after(self(), :unthrottle, ms)
    %{state | throttled?: true}
  end

  defp throttle(state, _ms), do: state

  # Sends a request with the waiting batches while there is room in flight
  defp send_ready(%Sender{throttled?: true} = state), do: state

  defp send_ready(%Sender{pending: pending, in_flight: in_flight, max_in_flight: max} = state) do
    cond do
      :queue.is_empty(pending) or map_size(in_flight) >= max ->
        state

      true ->
        case connect(state) do
          {:ok, state} -> send_ready(send_request(state))
          {:error, error, state} -> fail_all(error, state)
        end
    end
  end

  defp send_request(%Sender{conn: {conn, _mon}, vsn: vsn} = state) do
    %{request_timeout_ms: timeout, max_request_size: max_size} =
      Grada.Config.get_config(state.service_id)

    {batches, pending} = take(:queue.to_list(state.pending), max_size)
    body = Grada.Encode.produce_request(vsn, state.acks, timeout, by_topic(batches))
    req_ref = make_ref()

    Grada.Connection.send_async(
      conn,
      {:encoded, @produce, vsn, body},
      timeout,
      {:grada_send, req_ref},
      state.acks != 0
    )

    entries = for {producer, ref, tp, _batch} <- batches, do: {producer, ref, tp}
    bytes = Enum.reduce(batches, 0, fn {_, _, _, batch}, acc -> acc + byte_size(batch) end)

    %{
      state
      | pending: :queue.from_list(pending),
        in_flight: Map.put(state.in_flight, req_ref, {entries, System.monotonic_time(), bytes}),
        sent: :queue.in(req_ref, state.sent)
    }
  end

  # One batch per partition (Kafka takes no more), oldest first, up to
  # max_request_size bytes (the first one always goes): {taken, left}, both
  # in order. A partition whose oldest batch does not fit waits for the next
  # request with all its batches, so they keep their order.
  defp take(pending, max_size),
    do: take(pending, max(max_size - @request_framing, 0), %{}, [], [])

  defp take([{_, _, tp, batch} = entry | rest], room, seen, taken, left) do
    size = byte_size(batch) + @partition_framing

    cond do
      is_map_key(seen, tp) ->
        take(rest, room, seen, taken, [entry | left])

      taken != [] and size > room ->
        take(rest, room, Map.put(seen, tp, true), taken, [entry | left])

      true ->
        take(rest, room - size, Map.put(seen, tp, true), [entry | taken], left)
    end
  end

  defp take([], _room, _seen, taken, left), do: {Enum.reverse(taken), Enum.reverse(left)}

  # [{topic, [{partition, batch}]}]
  defp by_topic(batches) do
    batches
    |> Enum.group_by(fn {_, _, {topic, _}, _} -> topic end, fn {_, _, {_, p}, batch} ->
      {p, batch}
    end)
    |> Map.to_list()
  end

  defp connect(%Sender{conn: nil} = state) do
    group = {:sender, state.index}

    case Grada.Connection.connect(state.service_id, state.broker_id, group) do
      {:ok, pid} ->
        vsn = Grada.Encode.api_vsn(state.service_id, @produce)
        {:ok, %{state | conn: {pid, Process.monitor(pid)}, vsn: vsn}}

      {:error, error} ->
        {:error, error, state}
    end
  end

  defp connect(state), do: {:ok, state}

  # Each producer gets the result for its partition; returns the broker's
  # throttle time
  defp reply(entries, {:ok, {_api_key, vsn, body}}) do
    {topics, throttle} = Grada.Decode.produce_response(vsn, body)

    for {producer, ref, {topic, partition}} <- entries do
      result =
        case topics do
          %{^topic => %{^partition => data}} -> {:ok, data}
          _ -> {:error, :invalid_response}
        end

      Grada.Util.send_priority(producer, {{:grada_produce, ref}, result})
    end

    throttle
  end

  defp reply(entries, result) do
    for {producer, ref, _tp} <- entries,
        do: Grada.Util.send_priority(producer, {{:grada_produce, ref}, result})

    0
  end

  defp disconnect(%Sender{conn: nil} = state), do: state

  defp disconnect(%Sender{conn: {pid, mon}} = state) do
    Process.demonitor(mon, [:flush])
    Grada.Connection.stop(pid)
    %{state | conn: nil}
  end

  # Every batch fails, in flight (in the order sent) then waiting, so each
  # producer sees its batches fail in order
  defp fail_all(error, state) do
    for req_ref <- :queue.to_list(state.sent) do
      {entries, _, _} = request = Map.fetch!(state.in_flight, req_ref)
      reply(entries, {:error, error})
      request_event(request, {:error, error}, state)
    end

    for {producer, ref, _tp, _batch} <- :queue.to_list(state.pending),
        do: Grada.Util.send_priority(producer, {{:grada_produce, ref}, {:error, error}})

    %{state | in_flight: %{}, sent: :queue.new(), pending: :queue.new()}
  end
end

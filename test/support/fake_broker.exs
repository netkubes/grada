defmodule Grada.FakeBroker do
  @moduledoc """
  Minimal single-node Kafka broker for unit tests.

  Speaks ApiVersions v0, Metadata v0, Produce v3-v7, Fetch v4-v10 (with
  fetch sessions, KIP-227, from v7),
  ListOffsets v1 and InitProducerId v0-v4 over a real TCP socket, keeps
  produced batches in memory (rewriting their base offset as a broker does,
  and deduplicating idempotent batches by sequence), and records every request.
  Tests can inject behaviour per API key with `on/3`.
  """
  use GenServer

  @api_produce 0
  @api_fetch 1
  @api_list_offsets 2
  @api_metadata 3
  @api_find_coordinator 10
  @api_versions 18
  @api_init_producer_id 22

  # {api_key, min, max} advertised in ApiVersions
  @versions [{0, 3, 7}, {1, 4, 10}, {2, 1, 1}, {3, 0, 0}, {10, 0, 0}, {18, 0, 0}, {22, 0, 4}]

  ## API

  def start_link(topics), do: GenServer.start_link(__MODULE__, topics)

  def port(pid), do: GenServer.call(pid, :port)

  @doc "Requests received so far, oldest first: `[{api_key, api_vsn, body}]`."
  def requests(pid), do: GenServer.call(pid, :requests)

  def requests(pid, api_key), do: for({^api_key, _, _} = r <- requests(pid), do: r)

  @doc """
  Overrides the next `count` requests of `api_key`: `fun.(vsn, body)` returns
  `{:reply, binary}`, `:default`, `:noreply`, `:store_noreply` (handled, as a
  lost response), `{:delay, ms}` or `:close`.
  """
  def on(pid, api_key, fun, count \\ 1), do: GenServer.call(pid, {:on, api_key, fun, count})

  @doc "Every later Produce and Fetch response carries this throttle_time_ms."
  def throttle(pid, ms), do: GenServer.call(pid, {:throttle, ms})

  @doc """
  Appends a transaction commit marker to a partition, as a transactional
  producer's commit would: a control batch of one record.
  """
  def append_commit_marker(pid, topic, partition),
    do: GenServer.call(pid, {:append_marker, topic, partition})

  @doc "Records stored for a partition: `[{offset, value}]`."
  def log(pid, topic, partition), do: GenServer.call(pid, {:log, topic, partition})

  ## GenServer

  @impl true
  def init(topics) do
    {:ok, listen} =
      :gen_tcp.listen(0, [:binary, packet: 4, active: false, reuseaddr: true, ip: {127, 0, 0, 1}])

    {:ok, port} = :inet.port(listen)
    me = self()
    spawn_link(fn -> accept_loop(listen, me) end)

    # topic => partitions; log: {topic, partition} => [{base, last, batch}]
    # newest first;
    # sequences: {topic, partition, producer_id, epoch} => {next_sequence, %{base_sequence => base_offset}}
    {:ok,
     %{
       listen: listen,
       port: port,
       topics: Map.new(topics),
       log: %{},
       sequences: %{},
       next_producer_id: 1000,
       # fetch sessions: id => {next epoch, %{{topic, partition} => {offset, max_bytes}}}
       sessions: %{},
       next_session_id: 1,
       throttle_ms: 0,
       requests: [],
       on: %{}
     }}
  end

  @impl true
  def handle_call(:port, _from, state), do: {:reply, state.port, state}
  def handle_call({:throttle, ms}, _from, state), do: {:reply, :ok, %{state | throttle_ms: ms}}
  def handle_call(:requests, _from, state), do: {:reply, Enum.reverse(state.requests), state}

  def handle_call({:on, key, fun, count}, _from, state),
    do: {:reply, :ok, put_in(state.on[key], {fun, count})}

  def handle_call({:append_marker, topic, partition}, _from, state) do
    # a one-record batch (key: control record version 0, type 1 = commit)
    # with the control bit (0x20) set in its attributes
    {record, _} = Grada.Encode.record(0, 0, <<0::16, 1::16>>, <<0::16, 0::32>>, [])
    batch = Grada.Encode.record_batch([record], 1, 0, 0, :none, nil, {-1, -1}, -1)

    <<_base::64, blen::32, epoch::32, 2::8, _crc::32, attrs::16, rest::binary>> =
      IO.iodata_to_binary(batch)

    base = next_offset(state, topic, partition)
    body = <<Bitwise.bor(attrs, 0x20)::16, rest::binary>>

    stored =
      <<base::64, blen::32, epoch::32, 2::8, Grada.Requests.crc32cer(body)::32, body::binary>>

    log =
      Map.update(
        state.log,
        {topic, partition},
        [{base, base, stored}],
        &[{base, base, stored} | &1]
      )

    {:reply, base, %{state | log: log}}
  end

  def handle_call({:log, topic, partition}, _from, state) do
    batches = Enum.reverse(Map.get(state.log, {topic, partition}, []))
    records = Enum.flat_map(batches, fn {_base, _last, batch} -> batch_records(batch) end)
    {:reply, records, state}
  end

  def handle_call({:request, key, vsn, body}, _from, state) do
    state = %{state | requests: [{key, vsn, body} | state.requests]}

    case Map.get(state.on, key) do
      {fun, count} ->
        on =
          if count > 1,
            do: Map.put(state.on, key, {fun, count - 1}),
            else: Map.delete(state.on, key)

        state = %{state | on: on}

        case fun.(vsn, body) do
          :default ->
            handle(key, vsn, body, state)

          :store_noreply ->
            {_reply, state} = respond(key, vsn, body, state)
            {:reply, :noreply, state}

          other ->
            {:reply, other, state}
        end

      nil when key == @api_fetch ->
        # as Kafka, a Fetch with nothing to return waits up to max_wait
        %{max_wait: wait} = parse_fetch(vsn, body)

        if wait > 0 and fetch_empty?(vsn, body, state),
          do: {:reply, {:poll, System.monotonic_time(:millisecond) + wait}, state},
          else: handle(key, vsn, body, state)

      nil ->
        handle(key, vsn, body, state)
    end
  end

  def handle_call({:fetch_empty?, vsn, body}, _from, state),
    do: {:reply, fetch_empty?(vsn, body, state), state}

  def handle_call({:request_default, key, vsn, body}, _from, state),
    do: handle(key, vsn, body, state)

  defp handle(key, vsn, body, state) do
    {reply, state} = respond(key, vsn, body, state)
    {:reply, {:reply, reply}, state}
  end

  ## Connections

  defp accept_loop(listen, broker) do
    case :gen_tcp.accept(listen) do
      {:ok, socket} ->
        pid = spawn(fn -> serve(socket, broker) end)
        :gen_tcp.controlling_process(socket, pid)
        send(pid, :go)
        accept_loop(listen, broker)

      {:error, _} ->
        :ok
    end
  end

  defp serve(socket, broker) do
    receive do
      :go -> serve_loop(socket, broker)
    end
  end

  defp serve_loop(socket, broker) do
    case :gen_tcp.recv(socket, 0) do
      {:ok, <<key::16, vsn::16, corr::32, len::16, _client::binary-size(len), rest::binary>>} ->
        body = request_body(key, vsn, rest)

        case GenServer.call(broker, {:request, key, vsn, body}) do
          {:reply, bin} ->
            :ok = send_response(socket, key, vsn, corr, bin)
            serve_loop(socket, broker)

          {:delay, ms} ->
            Process.sleep(ms)
            {:reply, bin} = GenServer.call(broker, {:request_default, key, vsn, body})
            :ok = send_response(socket, key, vsn, corr, bin)
            serve_loop(socket, broker)

          {:poll, deadline} ->
            poll(broker, key, vsn, body, deadline)
            {:reply, bin} = GenServer.call(broker, {:request_default, key, vsn, body})
            :ok = send_response(socket, key, vsn, corr, bin)
            serve_loop(socket, broker)

          :noreply ->
            serve_loop(socket, broker)

          :close ->
            :gen_tcp.close(socket)
        end

      {:error, _} ->
        :ok
    end
  end

  # Flexible requests (KIP-482) carry an empty tag buffer after the client id
  # and before the body. Flexible responses carry one after the correlation id.
  defp request_body(key, vsn, rest) do
    if Grada.Requests.flexible?(key, vsn) do
      <<0, body::binary>> = rest
      body
    else
      rest
    end
  end

  defp send_response(socket, key, vsn, corr, bin) do
    bin = if Grada.Requests.flexible?(key, vsn), do: <<0, bin::binary>>, else: bin
    :gen_tcp.send(socket, <<corr::32, bin::binary>>)
  end

  defp poll(broker, key, vsn, body, deadline) do
    if System.monotonic_time(:millisecond) < deadline and
         GenServer.call(broker, {:fetch_empty?, vsn, body}) do
      Process.sleep(5)
      poll(broker, key, vsn, body, deadline)
    end
  end

  ## Responses

  defp respond(@api_versions, 0, _body, state) do
    entries = for {k, mn, mx} <- @versions, into: <<>>, do: <<k::16, mn::16, mx::16>>
    {<<0::16, length(@versions)::32, entries::binary>>, state}
  end

  defp respond(@api_metadata, 0, _body, state) do
    host = "127.0.0.1"
    brokers = <<1::32, 1::32, byte_size(host)::16, host::binary, state.port::32>>

    topics =
      for {name, n} <- state.topics, into: <<>> do
        parts =
          for p <- 0..(n - 1), into: <<>>, do: <<0::16, p::32, 1::32, 1::32, 1::32, 1::32, 1::32>>

        <<0::16, byte_size(name)::16, name::binary, n::32, parts::binary>>
      end

    {<<brokers::binary, map_size(state.topics)::32, topics::binary>>, state}
  end

  defp respond(@api_produce, vsn, body, state) when vsn >= 3 do
    <<tid_len::signed-16, rest::binary>> = body
    rest = if tid_len > 0, do: binary_part(rest, tid_len, byte_size(rest) - tid_len), else: rest
    <<_acks::signed-16, _timeout::32, ntopics::32, rest::binary>> = rest
    {results, state} = produce_topics(ntopics, rest, state, [])

    topics =
      for {name, parts} <- results, into: <<>> do
        pbin =
          for {p, err, base} <- parts, into: <<>> do
            <<p::32, err::16, base::signed-64, -1::signed-64>> <>
              if(vsn >= 5, do: <<0::64>>, else: <<>>)
          end

        <<byte_size(name)::16, name::binary, length(parts)::32, pbin::binary>>
      end

    {<<length(results)::32, topics::binary, state.throttle_ms::32>>, state}
  end

  # As Kafka: epoch -1 is a fetch without session, 0 opens one with the
  # partitions listed, later epochs update it (listed partitions, forgotten
  # ones) and answer only the partitions with records
  defp respond(@api_fetch, vsn, body, state) when vsn >= 4 do
    req = parse_fetch(vsn, body)
    listed = for {t, ps} <- req.topics, {p, off, max} <- ps, into: %{}, do: {{t, p}, {off, max}}

    case {req.session_id, req.session_epoch, Map.get(state.sessions, req.session_id)} do
      {_, epoch, _} when epoch < 0 or vsn < 7 ->
        {fetch_response(vsn, 0, 0, fetch_entries(listed, state, false), state), state}

      {_, 0, _} ->
        id = state.next_session_id
        sessions = Map.put(state.sessions, id, {1, listed})
        state = %{state | sessions: sessions, next_session_id: id + 1}
        {fetch_response(vsn, 0, id, fetch_entries(listed, state, false), state), state}

      {id, epoch, {epoch, held}} ->
        held = held |> Map.drop(req.forgotten) |> Map.merge(listed)
        state = %{state | sessions: Map.put(state.sessions, id, {epoch + 1, held})}
        {fetch_response(vsn, 0, id, fetch_entries(held, state, true), state), state}

      {id, _epoch, nil} ->
        # FETCH_SESSION_ID_NOT_FOUND
        {fetch_response(vsn, 70, id, [], state), state}

      {id, _epoch, _} ->
        # INVALID_FETCH_SESSION_EPOCH
        {fetch_response(vsn, 71, id, [], state), state}
    end
  end

  # No groups here: COORDINATOR_NOT_AVAILABLE (15)
  defp respond(@api_find_coordinator, 0, _body, state),
    do: {<<15::16, -1::signed-32, 0::16, -1::signed-32>>, state}

  # v3+ (KIP-360): a real producer id bumps that id's epoch. -1, or an epoch
  # that cannot grow, allocates a new id at epoch 0.
  defp respond(@api_init_producer_id, vsn, body, state) do
    {id, epoch, state} =
      case producer_to_bump(vsn, body) do
        {pid, pepoch} when pid >= 0 and pepoch >= 0 and pepoch < 32_767 ->
          {pid, pepoch + 1, state}

        _ ->
          id = state.next_producer_id
          {id, 0, %{state | next_producer_id: id + 1}}
      end

    tags = if vsn >= 2, do: <<0>>, else: <<>>
    {<<0::32, 0::16, id::64, epoch::16, tags::binary>>, state}
  end

  defp respond(@api_list_offsets, 1, body, state) do
    <<_replica::32, 1::32, len::16, name::binary-size(len), nparts::32, rest::binary>> = body

    parts =
      for <<p::32, time::signed-64 <- binary_part(rest, 0, nparts * 12)>>, into: <<>> do
        offset = if time == -2, do: 0, else: next_offset(state, name, p)
        <<p::32, 0::16, -1::signed-64, offset::64>>
      end

    {<<1::32, len::16, name::binary, nparts::32, parts::binary>>, state}
  end

  defp producer_to_bump(vsn, body) when vsn >= 3 do
    <<0, _timeout::signed-32, id::signed-64, epoch::signed-16, _::binary>> = body
    {id, epoch}
  end

  defp producer_to_bump(_vsn, _body), do: {-1, -1}

  defp produce_topics(0, _rest, state, acc), do: {Enum.reverse(acc), state}

  defp produce_topics(
         n,
         <<len::16, name::binary-size(len), nparts::32, rest::binary>>,
         state,
         acc
       ) do
    {parts, rest, state} = produce_partitions(nparts, name, rest, state, [])
    produce_topics(n - 1, rest, state, [{name, parts} | acc])
  end

  defp produce_partitions(0, _name, rest, state, acc), do: {Enum.reverse(acc), rest, state}

  defp produce_partitions(
         n,
         name,
         <<p::32, size::32, batch::binary-size(size), rest::binary>>,
         state,
         acc
       ) do
    <<_base::64, blen::32, after_len::binary-size(blen)>> = batch

    <<_epoch::32, 2::8, _crc::32, _attrs::16, last_delta::32, _ts::128, producer_id::signed-64,
      producer_epoch::signed-16, base_sequence::signed-32, _::binary>> = after_len

    # {next expected sequence, %{base_sequence => base_offset}}, per epoch:
    # a bumped epoch starts again at sequence 0, as Kafka does
    key = {name, p, producer_id, producer_epoch}
    {next_sequence, seen} = Map.get(state.sequences, key, {0, %{}})

    cond do
      producer_id >= 0 and Map.has_key?(seen, base_sequence) ->
        # duplicate: the original offset, nothing stored
        produce_partitions(n - 1, name, rest, state, [{p, 0, seen[base_sequence]} | acc])

      producer_id >= 0 and base_sequence != next_sequence ->
        # OUT_OF_ORDER_SEQUENCE_NUMBER
        produce_partitions(n - 1, name, rest, state, [{p, 45, -1} | acc])

      true ->
        base = next_offset(state, name, p)
        stored = <<base::64, blen::32, after_len::binary>>
        entry = {base, base + last_delta, stored}
        log = Map.update(state.log, {name, p}, [entry], &[entry | &1])

        sequences =
          if producer_id >= 0 do
            value = {base_sequence + last_delta + 1, Map.put(seen, base_sequence, base)}
            Map.put(state.sequences, key, value)
          else
            state.sequences
          end

        state = %{state | log: log, sequences: sequences}
        produce_partitions(n - 1, name, rest, state, [{p, 0, base} | acc])
    end
  end

  # Whether a Fetch would return no records (a session error returns at once)
  defp fetch_empty?(vsn, body, state) do
    req = parse_fetch(vsn, body)
    listed = for {t, ps} <- req.topics, {p, off, max} <- ps, into: %{}, do: {{t, p}, {off, max}}

    partitions =
      case {req.session_epoch, Map.get(state.sessions, req.session_id)} do
        {epoch, _} when epoch <= 0 or vsn < 7 -> listed
        {epoch, {epoch, held}} -> held |> Map.drop(req.forgotten) |> Map.merge(listed)
        _ -> nil
      end

    partitions != nil and
      Enum.all?(partitions, fn {{t, p}, {off, max}} ->
        off <= next_offset(state, t, p) and records(state, t, p, off, max) == <<>>
      end)
  end

  @doc """
  A Fetch request body (v4-v10): `%{max_wait, session_id, session_epoch,
  topics: [{topic, [{partition, offset, max_bytes}]}], forgotten: [{topic,
  partition}]}`.
  """
  def parse_fetch(vsn, body) do
    <<_replica::32, wait::32, _min::32, max_bytes::32, _iso::8, rest::binary>> = body

    {session_id, epoch, rest} =
      case rest do
        <<id::32, epoch::signed-32, rest::binary>> when vsn >= 7 -> {id, epoch, rest}
        _ -> {0, -1, rest}
      end

    <<ntopics::32, rest::binary>> = rest
    {topics, rest} = fetch_topics(ntopics, rest, vsn, [])

    forgotten =
      case rest do
        <<n::32, rest::binary>> when vsn >= 7 -> forgotten(n, rest, [])
        _ -> []
      end

    %{
      max_wait: wait,
      max_bytes: max_bytes,
      session_id: session_id,
      session_epoch: epoch,
      topics: topics,
      forgotten: forgotten
    }
  end

  defp fetch_topics(0, rest, _vsn, acc), do: {Enum.reverse(acc), rest}

  defp fetch_topics(n, <<len::16, name::binary-size(len), nparts::32, rest::binary>>, vsn, acc) do
    psize = if vsn >= 9, do: 28, else: if(vsn >= 5, do: 24, else: 16)
    <<pbin::binary-size(^nparts * ^psize), rest::binary>> = rest

    parts =
      for <<entry::binary-size(^psize) <- pbin>> do
        case {vsn >= 9, entry} do
          {true, <<p::32, _epoch::32, off::64, _log_start::64, max::32>>} -> {p, off, max}
          {false, <<p::32, off::64, _log_start::64, max::32>>} -> {p, off, max}
          {false, <<p::32, off::64, max::32>>} -> {p, off, max}
        end
      end

    fetch_topics(n - 1, rest, vsn, [{name, parts} | acc])
  end

  defp forgotten(0, _rest, acc), do: acc

  defp forgotten(n, <<len::16, name::binary-size(len), nparts::32, rest::binary>>, acc) do
    <<pbin::binary-size(^nparts * 4), rest::binary>> = rest
    forgotten(n - 1, rest, acc ++ for(<<p::32 <- pbin>>, do: {name, p}))
  end

  # [{topic, [partition entry]}] for %{{topic, partition} => {offset, max_bytes}};
  # incremental: only the partitions with records
  defp fetch_entries(partitions, state, incremental?) do
    partitions
    |> Enum.sort()
    |> Enum.flat_map(fn {{name, p}, {offset, max_bytes}} ->
      if offset > next_offset(state, name, p) do
        # OFFSET_OUT_OF_RANGE (1), as Kafka past the log end
        [{name, p, <<>>, 1}]
      else
        records = records(state, name, p, offset, max_bytes)
        if incremental? and records == <<>>, do: [], else: [{name, p, records, 0}]
      end
    end)
    |> Enum.group_by(&elem(&1, 0), &Tuple.delete_at(&1, 0))
    |> Enum.sort()
  end

  defp fetch_response(vsn, error, session_id, topics, state) do
    header =
      if vsn >= 7,
        do: <<state.throttle_ms::32, error::16, session_id::32>>,
        else: <<state.throttle_ms::32>>

    entries =
      for {name, parts} <- topics do
        pbin =
          for {p, records, error} <- parts do
            hw = next_offset(state, name, p)

            <<p::32, error::16, hw::64, hw::64>> <>
              if(vsn >= 5, do: <<0::64>>, else: <<>>) <>
              <<-1::signed-32, byte_size(records)::32, records::binary>>
          end

        [<<byte_size(name)::16, name::binary, length(parts)::32>> | pbin]
      end

    IO.iodata_to_binary([header, <<length(topics)::32>> | entries])
  end

  # whole batches from offset up to max_bytes (at least one), as Kafka
  defp records(state, name, p, offset, max_bytes) do
    state.log
    |> Map.get({name, p}, [])
    |> Enum.reverse()
    |> Enum.drop_while(fn {_base, last, _} -> last < offset end)
    |> Enum.reduce_while([], fn {_, _, bin}, acc ->
      if acc != [] and IO.iodata_length(acc) + byte_size(bin) > max_bytes,
        do: {:halt, acc},
        else: {:cont, [acc | bin]}
    end)
    |> IO.iodata_to_binary()
  end

  defp next_offset(state, topic, partition) do
    case Map.get(state.log, {topic, partition}, []) do
      [] -> 0
      [{_base, last, _} | _] -> last + 1
    end
  end

  # Values of an uncompressed v2 batch, decoded with Grada's own decoder
  defp batch_records(batch) do
    resp =
      <<0::32, 0::16, 0::32, 1::32, 1::16, "x", 1::32, 0::32, 0::16, 0::64, 0::64, 0::64,
        -1::signed-32, byte_size(batch)::32, batch::binary>>

    %{"x" => %{0 => %{messages: msgs}}} = Grada.Decode.response(@api_fetch, 7, resp)
    for {:req_message, _attrs, key, value, offset, _ts, _h} <- msgs, do: {offset, key, value}
  end

  @impl true
  def terminate(_reason, state) do
    :gen_tcp.close(state.listen)
    :ok
  end
end

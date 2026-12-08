# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Connection do
  @moduledoc """
  GenServer owning one TCP/TLS socket to a single Kafka broker.

  Responsibilities:

  * connect with `{packet, 4}` framing and `active: :once` flow control
  * after a failed connect, refuse new connections to that broker for
    `reconnect_backoff_ms`, doubled on each failure up to
    `reconnect_backoff_max_ms` (Java's reconnect backoff)
  * encode requests (`Grada.Encode`) and decode responses (`Grada.Decode`)
  * match responses to in-flight ops by **correlation id**
  * idle teardown after `connections_max_idle_ms` without traffic
  * TLS defaults (`verify_peer`, OS CA store, SNI) when `security_protocol: :ssl`;
    a `cacertfile` in `socket_opts` replaces the OS CA store

  Connections are pooled by `{host, group}` so producers and consumers can
  use dedicated sockets while ad-hoc APIs share `:shared`.

  `send_request/2` resolves the target broker from an explicit host,
  `broker_id`, or any known broker. The any-broker path soft-fails with
  `{:error, reason}` when `Grada.Service` is unavailable (no MatchError).

  Prefer `send_request/2` over starting connections by hand.
  """
  require Record

  require Logger

  use GenServer

  # Default GenServer.call timeout for send_request/2 when neither the
  # conn map nor service config sets `:request_timeout_ms` / `:timeout`.
  @default_request_timeout 60_000

  @type tid :: integer

  @type conn ::
          %{
            optional(:pid) => pid,
            optional(:service_id) => Grada.service_id(),
            optional(:host) => String.t(),
            optional(:port) => pos_integer,
            optional(:broker_id) => pos_integer,
            optional(:group) => term,
            optional(:timeout) => timeout
          }

  @doc false
  # Connection to a broker for `group`, started if needed
  def connect(service_id, broker_id, group) do
    case Grada.Service.get_brokers(service_id) do
      {:ok, %{^broker_id => %{host: host, port: port}}} ->
        case find_connection(service_id, host, port, group) do
          pid when is_pid(pid) ->
            {:ok, pid}

          nil ->
            start_connection(%{service_id: service_id, host: host, port: port, group: group})
        end

      _ ->
        {:error, :broker_id_unknown}
    end
  end

  @doc false
  # Sends `request` on connection `pid` without waiting: the caller gets
  # `{tag, {:ok, {api_key, api_vsn, body}} | {:error, reason}}` and decodes
  # the body itself (`Grada.Decode.response/3`), so a large Fetch response is
  # neither decoded here nor copied between processes. The caller should
  # monitor `pid`: pending requests are lost if it stops. With
  # `response?: false` (Produce with acks 0, which Kafka does not answer)
  # `{tag, {:ok, :no_ack}}` is sent once the request is written.
  def send_async(pid, request, timeout, tag, response? \\ true),
    do:
      GenServer.cast(pid, {:grada_send_async, request, timeout, {:async, self(), tag}, response?})

  @doc """
    Finds a connection to this broker_id, sends a request and waits for answer

    If no connection is available with this group, a new one is started
    If it stops while trying to send, it is retried with a new connection
  """
  @spec send_request(conn, Grada.request()) :: {:ok, term} | {:error, term}
  def send_request(%{pid: pid} = opts, request),
    do: try_request(pid, request, opts)

  def send_request(%{service_id: service_id} = conn, request),
    do: send_request(service_id, conn, request, 3)

  defp send_request(service_id, conn, request, tries) when tries > 0 do
    case conn do
      %{host: host} ->
        send_request_host(service_id, host, conn, request, tries)

      %{broker_id: broker_id} ->
        case Grada.Service.get_brokers(service_id) do
          {:ok, %{^broker_id => %{host: host, port: port}}} ->
            conn = Map.merge(conn, %{host: host, port: port})
            send_request(service_id, conn, request, tries)

          _ ->
            {:error, :broker_id_unknown}
        end

      _ ->
        case Grada.Service.get_brokers(service_id) do
          {:ok, broker_info} ->
            case Enum.shuffle(Map.values(broker_info)) do
              [] -> {:error, :no_brokers_found}
              brokers -> send_request_any(service_id, brokers, conn, request, tries, nil)
            end

          {:error, error} ->
            {:error, error}
        end
    end
  end

  defp send_request(service_id, _conn, _request, _tries) do
    Logger.warning("GRADA #{service_id} request failed (too many retries)")
    {:error, :no_brokers_found}
  end

  defp send_request_any(_service_id, [], _conn, _request, _tries, last_error),
    do: {:error, last_error || :no_brokers_found}

  defp send_request_any(service_id, [%{host: host, port: port} | rest], conn, request, tries, _) do
    broker_conn = Map.merge(conn, %{host: host, port: port})

    case send_request_host(service_id, host, broker_conn, request, 1) do
      {:ok, _} = ok ->
        ok

      {:error, error} when rest != [] ->
        if error in [:process_not_found, :no_brokers_found, :broker_not_found] or
             Grada.Util.transport_error?(error) do
          send_request_any(service_id, rest, conn, request, tries, error)
        else
          {:error, error}
        end

      {:error, :process_not_found} when tries > 1 ->
        send_request(service_id, conn, request, tries - 1)

      {:error, error} ->
        {:error, error}
    end
  end

  defp send_request_host(service_id, host, conn, request, tries) do
    # We use a fast ETS cache for connections
    # Supervisor will detect also if it is already started, but this is faster
    port = Map.get(conn, :port, 9092)

    case find_connection(service_id, host, port, Map.get(conn, :group, :shared)) do
      pid when is_pid(pid) ->
        send_request_try(pid, service_id, conn, request, tries)

      nil ->
        case start_connection(conn) do
          {:ok, pid} ->
            send_request_try(pid, service_id, conn, request, tries)

          {:error, error} ->
            {:error, error}
        end
    end
  end

  defp send_request_try(pid, service_id, conn, request, tries) do
    case try_request(pid, request, conn) do
      {:error, :process_not_found} ->
        # Connection already exited; start a fresh one without blocking the
        # caller with a long sleep (backoff lived in the wrong process).
        Logger.debug(
          "Kafka connection failed (#{inspect(pid)}) (#{service_id}), #{tries} tries left"
        )

        :erlang.yield()
        send_request(service_id, conn, request, tries - 1)

      other ->
        other
    end
  end

  defp try_request(pid, request, opts) do
    timeout = resolve_request_timeout(opts)

    # The connection times the request out itself; the call waits a bit longer
    case Grada.Util.safe_call(pid, {:grada_send_req, request, timeout}, timeout + 1_000) do
      :process_not_found -> {:error, :process_not_found}
      other -> other
    end
  end

  # Priority: per-call `:timeout` on the conn map → service `:request_timeout_ms` → default.
  defp resolve_request_timeout(%{timeout: timeout}) when is_integer(timeout), do: timeout

  defp resolve_request_timeout(%{service_id: service_id}) do
    case Grada.Config.get_config(service_id) do
      %{request_timeout_ms: t} when is_integer(t) and t > 0 -> t
      _ -> @default_request_timeout
    end
  end

  defp resolve_request_timeout(_), do: @default_request_timeout

  # Connections are per {host, port}: several brokers may share a host
  @doc false
  def find_connection(service_id, host, port, group) do
    case Grada.Util.cache_values({__MODULE__, service_id, {host, port}, group}) do
      [{pid, _} | _] -> pid
      [] -> nil
    end
  end

  @doc false
  def start_connection(%{service_id: service_id, host: host} = conn) do
    port = Map.get(conn, :port, 9092)
    group = Map.get(conn, :group, :shared)
    key = {service_id, host, port}

    # While a broker is backing off, its last error comes back at once: the
    # partitions of a broker that is down do not all try to connect again
    case :ets.lookup(__MODULE__, key) do
      [{_, _failures, retry_at, error}] ->
        if System.monotonic_time(:millisecond) < retry_at,
          do: {:error, error},
          else: connect_ips(key, group)

      _ ->
        connect_ips(key, group)
    end
  end

  defp connect_ips({service_id, host, port} = key, group) do
    result =
      case get_ips(host) do
        [] ->
          {:error, :broker_not_found}

        ips ->
          # Try addresses in order (IPv4 then IPv6) until one connects.
          try_connect_ips(ips, service_id, host, port, group, nil)
      end

    case result do
      {:ok, _pid} -> :ets.delete(__MODULE__, key)
      {:error, error} -> backoff(key, error)
    end

    result
  end

  # As Java: reconnect_backoff_ms * 2^(failures - 1), up to
  # reconnect_backoff_max_ms, ±20 % so clients do not retry in step
  defp backoff({service_id, _host, _port} = key, error) do
    config = Grada.Config.get_config(service_id)
    base = Map.get(config, :reconnect_backoff_ms, 50)
    max = Map.get(config, :reconnect_backoff_max_ms, 1_000)

    failures =
      case :ets.lookup(__MODULE__, key) do
        [{_, failures, _, _}] -> failures + 1
        [] -> 1
      end

    ms = min(base * Integer.pow(2, min(failures - 1, 30)), max)
    ms = round(ms * (0.8 + 0.4 * :rand.uniform()))
    retry_at = System.monotonic_time(:millisecond) + ms
    :ets.insert(__MODULE__, {key, failures, retry_at, error})
  end

  defp try_connect_ips([], _service_id, host, port, _group, last_error) do
    Logger.warning(
      "Error connecting to #{host}:#{port}: no address succeeded (last: #{inspect(last_error)})"
    )

    {:error, last_error || :broker_not_found}
  end

  defp try_connect_ips([ip | rest], service_id, host, port, group, _last_error) do
    case connect_socket(service_id, ip, host, port, group) do
      {:ok, mod, socket, session_lifetime} ->
        spec = %{
          id: {host, port, group},
          start:
            {__MODULE__, :start_link,
             [service_id, ip, host, port, group, mod, socket, session_lifetime]},
          restart: :temporary,
          shutdown: 5000,
          type: :worker,
          modules: [__MODULE__]
        }

        case Grada.ConnectionSup.add_child(service_id, spec) do
          {:ok, pid} ->
            case transfer_socket(mod, socket, pid) do
              :ok ->
                {:ok, pid}

              {:error, error} ->
                close_socket(mod, socket)
                stop(pid)
                try_connect_ips(rest, service_id, host, port, group, error)
            end

          {:error, {:already_started, pid}} ->
            close_socket(mod, socket)
            {:ok, pid}

          {:error, error} ->
            close_socket(mod, socket)

            reason =
              if is_tuple(error) and tuple_size(error) == 2, do: elem(error, 0), else: error

            try_connect_ips(rest, service_id, host, port, group, reason)
        end

      {:error, error} ->
        Logger.debug(
          "Error connecting to #{host}:#{port} (#{inspect(ip)}): #{inspect(error)}; trying next"
        )

        try_connect_ips(rest, service_id, host, port, group, error)
    end
  end

  defp connect_socket(service_id, ip, host, port, group) do
    config = Grada.Config.get_config(service_id)
    protocol = Map.fetch!(config, :security_protocol)

    socket_opts =
      case Map.fetch!(config, :socket_opts) do
        list when is_list(list) -> list
        map when is_map(map) -> Map.to_list(map)
      end

    connect_timeout = Map.fetch!(config, :socket_connection_setup_timeout_ms)
    started = System.monotonic_time()
    connected = &connect_event(service_id, {host, port}, group, started, &1)

    with {:ok, mod, socket} <-
           do_connect(protocol, ip, port, connect_timeout, socket_opts, host, config),
         {:ok, session_lifetime} <- authenticate(mod, socket, config) do
      connected.(:ok)
      {:ok, mod, socket, session_lifetime}
    else
      {:error, error} ->
        connected.({:error, error})
        {:error, error}
    end
  end

  defp transfer_socket(mod, socket, pid) do
    with :ok <- controlling_process(mod, socket, pid),
         :ok <- Grada.Util.safe_call(pid, :grada_activate, 5_000) do
      :ok
    else
      :process_not_found -> {:error, :closed}
      {:error, error} -> {:error, error}
    end
  end

  defp controlling_process(:inet, socket, pid), do: :gen_tcp.controlling_process(socket, pid)
  defp controlling_process(:ssl, socket, pid), do: :ssl.controlling_process(socket, pid)

  defp close_socket(:inet, socket), do: :gen_tcp.close(socket)
  defp close_socket(:ssl, socket), do: :ssl.close(socket)

  @doc false
  def start_link(service_id, ip, host, port, group, mod, socket, session_lifetime),
    do:
      GenServer.start_link(
        __MODULE__,
        [service_id, ip, host, port, group, mod, socket, session_lifetime],
        []
      )

  @doc false
  @spec stop(pid) :: :ok
  def stop(pid) do
    try do
      GenServer.stop(pid, :normal, 1_000)
    catch
      :exit, _ -> GenServer.cast(pid, :grada_stop)
    end
  end

  @doc false
  def get_all(),
    do:
      for(
        {pid, {service_id, address, group}} <- Grada.Util.cache_values(__MODULE__),
        do: {service_id, address, group, pid}
      )

  ## ===================================================================
  ## Protocol
  ## ===================================================================

  @type trans ::
          record(
            :trans,
            op: term,
            api_key: integer,
            api_vsn: integer,
            timer: reference,
            from: {pid, term} | {:async, pid, term},
            sent: integer
          )

  # sent: when the request was written (monotonic native time)
  Record.defrecordp(
    :trans,
    op: nil,
    api_key: nil,
    api_vsn: nil,
    timer: nil,
    from: nil,
    sent: 0
  )

  @type state ::
          record(
            :state,
            service_id: Grada.service_id(),
            address: {String.t(), pos_integer},
            group: term,
            idle_time: pos_integer,
            socket_mod: atom,
            socket: term,
            tid: integer,
            timer: reference | nil,
            expiring?: boolean,
            trans: %{
              tid => trans
            }
          )

  Record.defrecordp(
    :state,
    service_id: nil,
    address: nil,
    group: nil,
    idle_time: nil,
    socket_mod: nil,
    socket: nil,
    tid: nil,
    timer: nil,
    expiring?: false,
    trans: nil
  )

  @impl true
  def init([service_id, ip, host, port, group, mod, socket, session_lifetime]) do
    config = Grada.Config.get_config(service_id)
    connection_idle = Map.fetch!(config, :connections_max_idle_ms)

    # A SASL session the broker limits: drain and close the connection before
    # it ends (its users connect and authenticate again)
    if session_lifetime > 0,
      do: Process.send_after(self(), :grada_session_expiring, div(session_lifetime * 9, 10))

    state =
      state(
        service_id: service_id,
        address: {host, port},
        group: group,
        idle_time: connection_idle,
        socket_mod: mod,
        socket: socket,
        tid: :erlang.phash2(self()),
        timer: nil,
        expiring?: false,
        trans: %{}
      )

    Logger.debug(
      "Started new connection to #{host} (#{inspect(ip)}) (#{connection_idle}) (#{inspect(group)})"
    )

    {:ok, restart_timer(state)}
  end

  defp connect_event(service_id, address, group, started, result) do
    measurements = %{duration: System.monotonic_time() - started}
    metadata = %{service: service_id, broker: address, group: group, result: result}
    Grada.Telemetry.execute([:connection, :connect], measurements, metadata)
  end

  # Unregistered first: requests retried meanwhile start a new connection
  @impl true
  def terminate(reason, state(service_id: service_id, address: address, group: group) = state) do
    Grada.Util.cache_remove({__MODULE__, service_id, address, group})
    state(trans: trans) = state
    metadata = %{service: service_id, broker: address, group: group, reason: reason}
    Grada.Telemetry.execute([:connection, :close], %{in_flight: map_size(trans)}, metadata)
  end

  defp authenticate(mod, socket, config) do
    case Grada.Sasl.authenticate(mod, socket, config) do
      {:ok, lifetime} ->
        {:ok, lifetime}

      {:error, error} ->
        Logger.warning("Grada SASL authentication failed: #{inspect(error)}")
        mod.close(socket)
        {:error, error}
    end
  end

  @impl true
  def handle_call(
        :grada_activate,
        _from,
        state(
          service_id: service_id,
          address: address,
          group: group,
          socket_mod: mod,
          socket: socket
        ) = state
      ) do
    case mod.setopts(socket, active: :once) do
      :ok ->
        Grada.Util.cache_store({__MODULE__, service_id, address, group})
        Grada.Util.cache_store(__MODULE__, {service_id, address, group})
        {:reply, :ok, state}

      {:error, error} ->
        {:stop, {:shutdown, error}, {:error, error}, state}
    end
  end

  def handle_call({:grada_send_req, request, timeout}, from, state) do
    case do_send_request(request, from, timeout, true, state) do
      {:ok, state} ->
        {:noreply, state}

      {{:error, error}, state} ->
        if Grada.Util.transport_error?(error) do
          {:stop, {:shutdown, error}, {:error, :process_not_found}, state}
        else
          {:stop, {:shutdown, error}, {:error, error}, state}
        end
    end
  end

  def handle_call(:get_state, _from, state), do: {:reply, state, state}

  @impl true
  def handle_cast({:grada_send_async, request, timeout, from, response?}, state) do
    case do_send_request(request, from, timeout, response?, state) do
      {:ok, state} ->
        {:noreply, state}

      {{:error, error}, state} ->
        reply(from, {:error, error})
        {:stop, :normal, state}
    end
  end

  def handle_cast(:grada_stop, state), do: {:stop, :normal, state}

  @impl true
  def handle_info({:tcp, socket, data}, state(socket: socket) = state) do
    :inet.setopts(socket, active: :once)
    state = parse(data, state)
    maybe_stop_expiring(restart_timer(state))
  end

  def handle_info({:tcp_closed, socket}, state(socket: socket) = state) do
    Logger.warning("Tcp closed connection")
    {:stop, {:shutdown, :closed}, state}
  end

  def handle_info({:tcp_error, socket, reason}, state(socket: socket) = state) do
    Logger.warning("Tcp error: #{inspect(reason)}")
    {:stop, {:shutdown, reason}, state}
  end

  def handle_info({:ssl, socket, data}, state(socket: socket) = state) do
    :ssl.setopts(socket, active: :once)
    state = parse(data, state)
    maybe_stop_expiring(restart_timer(state))
  end

  def handle_info({:ssl_closed, socket}, state(socket: socket) = state) do
    Logger.warning("Tls closed connection")
    {:stop, {:shutdown, :closed}, state}
  end

  def handle_info({:ssl_error, socket, reason}, state(socket: socket) = state) do
    Logger.warning("Tls error: #{inspect(reason)}")
    {:stop, {:shutdown, reason}, state}
  end

  def handle_info({:grada_op_timeout, tid}, state) do
    case extract_op(tid, state) do
      {trans(from: from) = cmd, state} ->
        Logger.warning("COMMAND TIMEOUT!: #{inspect(cmd)}")
        request_event(cmd, 0, {:error, :timeout}, state)
        if from, do: reply(from, {:error, :timeout})
        maybe_stop_expiring(state)

      :not_found ->
        # The reply arrived and removed the op, but the timeout message was
        # already in the mailbox (cancel_timer does not remove it).
        {:noreply, state}
    end
  end

  def handle_info(
        :grada_session_expiring,
        state(service_id: service_id, address: address, group: group, trans: trans) = state
      ) do
    Grada.Util.cache_remove({__MODULE__, service_id, address, group})

    if map_size(trans) == 0 do
      Logger.debug("SASL session expiring, connection closed")
      {:stop, {:shutdown, :session_expiring}, state}
    else
      Logger.debug("SASL session expiring, draining #{map_size(trans)} in-flight requests")
      {:noreply, state(state, expiring?: true)}
    end
  end

  def handle_info(:grada_idle_timeout, state(group: group, trans: trans) = state) do
    if map_size(trans) == 0 do
      Logger.debug("Idle connection stopped (#{inspect(group)})")
      {:stop, {:shutdown, :idle}, state}
    else
      {:noreply, restart_timer(state)}
    end
  end

  def handle_info(msg, state) do
    Logger.warning("Module #{__MODULE__} received unexpected info: #{inspect(msg)}")
    {:noreply, state}
  end

  ## ===================================================================
  ## Util
  ## ===================================================================

  @doc false
  def do_connect(protocol, ip, port, timeout, opts, host \\ nil, config \\ %{})

  def do_connect(:plaintext, ip, port, timeout, opts, _host, _config) do
    socket_opts = opts ++ socket_opts()

    case :gen_tcp.connect(ip, port, socket_opts, timeout) do
      {:ok, socket} -> {:ok, :inet, socket}
      {:error, error} -> {:error, error}
    end
  end

  def do_connect(:sasl_plaintext, ip, port, timeout, opts, host, config),
    do: do_connect(:plaintext, ip, port, timeout, opts, host, config)

  def do_connect(:sasl_ssl, ip, port, timeout, opts, host, config),
    do: do_connect(:ssl, ip, port, timeout, opts, host, config)

  def do_connect(:ssl, ip, port, timeout, opts, host, config) do
    socket_opts = ssl_socket_opts(config, host, opts)

    case :ssl.connect(ip, port, socket_opts, timeout) do
      {:ok, socket} -> {:ok, :ssl, socket}
      {:error, error} -> {:error, error}
    end
  end

  def do_connect(proto, _ip, _port, _timeout, _opts, _host, _config) do
    raise ArgumentError, "invalid security_protocol: #{inspect(proto)}"
  end

  # Build TLS options for :ssl.connect/4. Defaults to verify_peer + OS CAs + SNI.
  # Opt out with ssl_verify: false or socket_opts. Exposed for unit tests.
  @doc false
  def ssl_socket_opts(config, host, user_opts) when is_list(user_opts) do
    defaults =
      case Map.get(config, :ssl_verify, true) do
        false ->
          [secure_renegotiate: true, verify: :verify_none]

        _ ->
          opts = [
            secure_renegotiate: true,
            verify: :verify_peer,
            depth: 10,
            customize_hostname_check: [
              match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
            ]
          ]

          # Only read the OS CA store when the caller didn't provide cacertfile/cacerts
          # or disable verification (minimal containers may have no OS CA bundle)
          opts =
            if Keyword.has_key?(user_opts, :cacertfile) or Keyword.has_key?(user_opts, :cacerts) or
                 Keyword.get(user_opts, :verify) == :verify_none do
              opts
            else
              Keyword.put(opts, :cacerts, :public_key.cacerts_get())
            end

          maybe_put_sni(opts, host)
      end

    Keyword.merge(defaults, user_opts) ++ socket_opts()
  end

  # RFC 6066 §3: SNI must carry a DNS hostname, never a literal IP address
  defp maybe_put_sni(opts, host) when is_binary(host) and host != "" do
    maybe_put_sni(opts, String.to_charlist(host))
  end

  defp maybe_put_sni(opts, host) when is_list(host) and host != [] do
    case :inet.parse_address(host) do
      {:ok, _ip} -> opts
      {:error, _} -> Keyword.put(opts, :server_name_indication, host)
    end
  end

  defp maybe_put_sni(opts, _), do: opts

  defp maybe_stop_expiring(state(expiring?: true, trans: trans) = state)
       when map_size(trans) == 0 do
    Logger.debug("SASL session expiring, drained connection closed")
    {:stop, {:shutdown, :session_expiring}, state}
  end

  defp maybe_stop_expiring(state), do: {:noreply, state}

  defp restart_timer(state(timer: timer, idle_time: time) = state) do
    if is_reference(timer), do: Process.cancel_timer(timer)
    state(state, timer: Process.send_after(self(), :grada_idle_timeout, time))
  end

  defp do_send_request(request, from, timeout, response?, state) do
    state(service_id: service_id, tid: tid, socket_mod: mod, socket: socket) = state
    {api_key, api_vsn, iodata} = Grada.Encode.request(service_id, tid, request)
    # Keep correlation ids non-negative signed-32.
    state = state(state, tid: Bitwise.band(tid + 1, 0x7FFFFFFF))

    case mod.send(socket, iodata) do
      :ok when response? ->
        state = insert_op(tid, elem(request, 0), api_key, api_vsn, from, timeout, state)
        {:ok, restart_timer(state)}

      :ok ->
        reply(from, {:ok, :no_ack})
        {:ok, restart_timer(state)}

      {:error, error} ->
        {{:error, error}, state}
    end
  end

  defp reply({:async, pid, tag}, msg), do: send(pid, {tag, msg})
  defp reply(from, msg), do: GenServer.reply(from, msg)

  defp insert_op(tid, cmd, api_key, api_vsn, from, timeout, state(trans: all_trans) = state) do
    trans =
      trans(
        op: cmd,
        api_key: api_key,
        api_vsn: api_vsn,
        from: from,
        timer: Process.send_after(self(), {:grada_op_timeout, tid}, timeout),
        sent: System.monotonic_time()
      )

    state(state, trans: Map.put(all_trans, tid, trans))
  end

  defp extract_op(tid, state(trans: all_trans) = state) do
    case Map.get(all_trans, tid) do
      nil ->
        :not_found

      trans(timer: timer) = old_trans ->
        Process.cancel_timer(timer)
        state = state(state, trans: Map.delete(all_trans, tid))
        {old_trans, state}
    end
  end

  defp parse(<<tid::signed-integer-32, data::binary>> = _msg, state) do
    case extract_op(tid, state) do
      {trans(from: nil) = trans, state} ->
        request_event(trans, byte_size(data), :ok, state)
        state

      {trans(from: {:async, _pid, _tag} = from, api_key: api_key, api_vsn: api_vsn) = trans,
       state} ->
        reply(from, {:ok, {api_key, api_vsn, body(api_key, api_vsn, data)}})
        request_event(trans, byte_size(data), :ok, state)
        state

      {trans(from: from, api_key: api_key, api_vsn: api_vsn) = trans, state} ->
        body = body(api_key, api_vsn, data)
        reply(from, {:ok, Grada.Decode.response(api_key, api_vsn, body)})
        request_event(trans, byte_size(data), :ok, state)
        state

      :not_found ->
        state
    end
  end

  defp parse(_short, state), do: state

  # Every request answered or timed out, with its API (Java's per-node
  # request-latency and response sizes)
  defp request_event(trans(api_key: api_key, sent: sent), bytes, result, state) do
    state(service_id: service_id, address: address, group: group) = state
    measurements = %{duration: System.monotonic_time() - sent, response_bytes: bytes}

    metadata = %{
      service: service_id,
      broker: address,
      group: group,
      api: Grada.Requests.api_name(api_key),
      result: result
    }

    Grada.Telemetry.execute([:connection, :request], measurements, metadata)
  end

  # Flexible responses have a header v1 (tagged fields after the correlation
  # id), except ApiVersions, whose header is always v0
  @api_versions Grada.Requests.api_key(:API_VERSIONS)
  defp body(@api_versions, _api_vsn, data), do: data

  defp body(api_key, api_vsn, data) do
    case Grada.Requests.flexible?(api_key, api_vsn) do
      true -> Grada.Decode.skip_header_tags(data)
      false -> data
    end
  end

  defp socket_opts(),
    do: [
      :binary,
      {:active, false},
      {:nodelay, true},
      {:keepalive, true},
      {:packet, 4},
      {:send_timeout, 180_000},
      {:send_timeout_close, true}
    ]

  # Resolve host to IP addresses (IPv4 first, then IPv6). Exposed for unit tests.
  @doc false
  def get_ips(host) do
    host_c = to_charlist(host)

    v4 =
      case :inet.getaddrs(host_c, :inet) do
        {:ok, ips} -> ips
        {:error, _} -> []
      end

    v6 =
      case :inet.getaddrs(host_c, :inet6) do
        {:ok, ips} -> ips
        {:error, _} -> []
      end

    v4 ++ v6
  end
end

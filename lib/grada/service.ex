# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Service do
  @moduledoc """
  Per-service GenServer: cluster metadata, API-version negotiation, and
  consumer starter.

  Periodically:

  * fetches metadata from the Kafka cluster (seed brokers first, then the
    full broker list)
  * caches brokers and topic metadata (also mirrored into `:persistent_term`
    for hot paths)
  * (re)starts any configured consumers that are missing

  On first successful path it also negotiates API versions for each supported
  request type. If Kafka is unreachable at boot, the service keeps the seed
  brokers and retries with exponential backoff instead of crash-looping.

  See the [Architecture](architecture.html) guide.
  """

  use GenServer
  require Logger

  # retry.backoff.ms: the shortest time between update_metadata/1 requests
  @refresh_backoff_ms 100
  import Grada.Requests

  alias __MODULE__

  ## ===================================================================
  ## Public
  ## ===================================================================

  @doc """
  Drops a deleted topic from the service metadata at once (metadata keeps a
  topic missing from a response for `metadata_max_age_ms`).
  """
  @spec forget_topic(Grada.service_id(), Grada.topic()) :: :ok
  def forget_topic(service_id, topic), do: GenServer.call(via(service_id), {:forget_topic, topic})

  @doc """
  Fetches the cluster metadata again and returns it. As Java's
  `Metadata.requestUpdate/0`, callers share requests: while one is in
  flight, every caller that asks gets the next one, sent once it is back
  (the one in flight may be older than what they saw), so 1 000 partitions
  that lose their leader at once make two Metadata requests, not 1 000.
  As Java's refresh backoff, requests start at least 100 ms apart.
  """
  @spec update_metadata(Grada.service_id()) ::
          {:ok, Grada.brokers(), Grada.topics()} | {:error, term}
  def update_metadata(service_id),
    do: GenServer.call(via(service_id), :update_metadata, :infinity)

  # One Metadata request, from a worker process (Service stays free)
  defp fetch_metadata(service_id) do
    case get_brokers(service_id) do
      {:ok, broker_info} ->
        # Brokers we are connected to first: a broker that just went away may
        # accept a connection (proxy, half-dead host) and never answer
        {connected, others} =
          broker_info
          |> Map.values()
          |> Enum.shuffle()
          |> Enum.split_with(fn %{host: host} = broker ->
            Grada.Connection.find_connection(
              service_id,
              host,
              Map.get(broker, :port, 9092),
              :shared
            ) !=
              nil
          end)

        get_metadata(service_id, connected ++ others)

      {:error, error} ->
        {:error, error}
    end
  end

  @doc false
  # Grada.ConsumerSup is up: the configured consumers can start
  def start_consumers(service_id) do
    case Grada.Util.reg_whereis({__MODULE__, service_id}) do
      nil -> :ok
      pid -> send(pid, :start_consumers)
    end

    :ok
  end

  @doc """
    Gets the current list of brokers from the last successful metadata retrieval
  """
  @spec get_brokers(Grada.service_id()) :: {:ok, Grada.brokers()} | {:error, term}
  def get_brokers(service_id) do
    case Grada.Util.safe_call(via(service_id), :get_brokers, 5_000) do
      {:ok, brokers} -> {:ok, brokers}
      :process_not_found -> {:error, :not_started}
      {:error, error} -> {:error, error}
    end
  end

  @doc """
    Gets the current list of topics from the last successful metadata retrieval
  """
  @spec get_topics(Grada.service_id()) :: {:ok, Grada.topics()} | {:error, term}
  def get_topics(service_id),
    do: GenServer.call(via(service_id), :get_topics)

  @doc """
    Gets metadata for a single topic from the last successful metadata retrieval
  """
  @spec get_topic(Grada.service_id(), Grada.topic()) :: {:ok, Grada.topic_meta()} | {:error, term}
  def get_topic(service_id, topic),
    do: GenServer.call(via(service_id), {:get_topic, topic})

  @doc false
  @spec get_api_versions(Grada.service_id()) :: map() | nil
  def get_api_versions(service_id),
    do: :persistent_term.get({__MODULE__, service_id, :versions}, nil)

  defp save_api_versions(service_id, versions),
    do: :persistent_term.put({__MODULE__, service_id, :versions}, versions)

  defp via(service_id), do: Grada.Util.reg_via(id(service_id))

  defp id(service_id), do: {__MODULE__, service_id}

  @doc false
  def child_spec(service_id),
    do: %{
      id: :service,
      start: {__MODULE__, :start_link, [service_id]},
      restart: :permanent,
      shutdown: 5000,
      type: :worker,
      modules: [__MODULE__]
    }

  @doc false
  def start_link(service_id),
    do: GenServer.start_link(__MODULE__, [service_id], name: via(service_id))

  ## ===================================================================
  ## gen_server behaviour
  ## ===================================================================

  # Initial metadata retry: 1s, 2s, 4s, … capped at 30s.
  @initial_retry_base_ms 1_000
  @initial_retry_max_ms 30_000

  defstruct [
    :service_id,
    :brokers,
    :topics,
    # false until the first successful metadata fetch
    :ready,
    # %{topic => ms it went missing from metadata responses}
    missing: %{},
    # update_metadata/1: the request in flight ({worker pid, monitor}, or
    # :backoff until the next may start), the callers waiting for it, those
    # waiting for the next one, and when the last one started
    refresh: nil,
    refresh_waiting: [],
    refresh_next: [],
    refresh_started: nil
  ]

  @type t :: %__MODULE__{
          service_id: Grada.service_id(),
          brokers: Grada.brokers(),
          topics: Grada.topics(),
          ready: boolean,
          missing: %{Grada.topic() => integer},
          refresh: {pid, reference} | :backoff | nil,
          refresh_waiting: [GenServer.from()],
          refresh_next: [GenServer.from()],
          refresh_started: integer | nil
        }

  @impl true
  def init([service_id]) do
    save_api_versions(service_id, %{})
    seed = seed_brokers(Grada.Config.get_config(service_id))

    state = %Service{
      service_id: service_id,
      brokers: seed_brokers_map(seed),
      topics: %{},
      ready: false
    }

    case try_initial_metadata(service_id, seed) do
      {:ok, brokers, topics} ->
        init_api_versions(service_id, brokers)
        state = %Service{state | brokers: brokers, topics: topics, ready: true}
        send(self(), :update_metadata)
        {:ok, state}

      {:error, reason} ->
        Logger.warning(
          "Grada (#{inspect(service_id)}): initial metadata failed (#{inspect(reason)}); " <>
            "retrying with backoff"
        )

        Process.send_after(self(), {:retry_initial_metadata, 0}, @initial_retry_base_ms)
        {:ok, state}
    end
  end

  @impl true
  def handle_call(:get_brokers, _from, state), do: {:reply, {:ok, state.brokers}, state}

  def handle_call(:get_topics, _from, state), do: {:reply, {:ok, state.topics}, state}

  def handle_call({:get_topic, topic}, _from, state) do
    reply =
      case Map.get(state.topics, topic) do
        nil -> {:error, :topic_not_found}
        topic_meta -> {:ok, topic_meta}
      end

    {:reply, reply, state}
  end

  def handle_call(:update_metadata, from, %Service{refresh: nil} = state),
    do: {:noreply, refresh_soon(%{state | refresh_waiting: [from]})}

  # the next request has not started: it is fresh for this caller too
  def handle_call(:update_metadata, from, %Service{refresh: :backoff} = state),
    do: {:noreply, %{state | refresh_waiting: [from | state.refresh_waiting]}}

  def handle_call(:update_metadata, from, %Service{} = state),
    do: {:noreply, %{state | refresh_next: [from | state.refresh_next]}}

  def handle_call({:forget_topic, topic}, _from, %Service{} = state) do
    state = %Service{
      state
      | topics: Map.delete(state.topics || %{}, topic),
        missing: Map.delete(state.missing, topic)
    }

    do_cache_topics(state)
    {:reply, :ok, state}
  end

  @impl true
  def handle_cast({:updated_metadata, brokers, topics}, %Service{ready: false} = state) do
    {topics, missing} = keep_missing(state, topics)

    if map_size(brokers) > 0 do
      init_api_versions(state.service_id, brokers)
      state = %Service{state | brokers: brokers, topics: topics, missing: missing, ready: true}
      do_cache_topics(state)
      send(self(), :update_metadata)
      {:noreply, state}
    else
      state = %Service{state | topics: topics, missing: missing}
      do_cache_topics(state)
      {:noreply, state}
    end
  end

  def handle_cast({:updated_metadata, brokers, topics}, %Service{} = state) do
    {topics, missing} = keep_missing(state, topics)
    state = %Service{state | brokers: brokers, topics: topics, missing: missing, ready: true}
    do_cache_topics(state)
    # after every metadata, periodic or forced (a topic just created), so
    # configured consumers of new topics start without waiting for the next
    do_start_consumers(state)
    {:noreply, state}
  end

  @impl true
  def handle_info({:refreshed, pid, result}, %Service{refresh: {pid, mon}} = state) do
    Process.demonitor(mon, [:flush])
    {:noreply, refreshed(result, state)}
  end

  def handle_info({:DOWN, mon, :process, _pid, reason}, %Service{refresh: {_, mon}} = state),
    do: {:noreply, refreshed({:error, {:metadata_worker, reason}}, state)}

  def handle_info(:refresh_now, %Service{refresh: :backoff} = state),
    do: {:noreply, refresh(state)}

  def handle_info(:update_metadata, %Service{service_id: service_id, brokers: brokers} = state) do
    broker_list = Enum.shuffle(Map.values(brokers))
    # Unlinked so a metadata worker crash does not take down Service.
    spawn(fn -> get_metadata(service_id, broker_list) end)
    config = Grada.Config.get_config(service_id)
    time = Map.fetch!(config, :metadata_max_age_ms)
    # also with the last metadata, in case this refresh fails
    do_start_consumers(state)
    Process.send_after(self(), :update_metadata, time)
    {:noreply, state}
  end

  def handle_info(:start_consumers, %Service{} = state) do
    do_start_consumers(state)
    {:noreply, state}
  end

  def handle_info({:retry_initial_metadata, _attempt}, %Service{ready: true} = state) do
    # A concurrent cast already marked us ready; nothing to do.
    Logger.debug(
      "Grada (#{inspect(state.service_id)}): ignoring retry_initial_metadata (already ready)"
    )

    {:noreply, state}
  end

  def handle_info({:retry_initial_metadata, attempt}, %Service{} = state) do
    service_id = state.service_id
    seed = seed_brokers(Grada.Config.get_config(service_id))

    case try_initial_metadata(service_id, seed) do
      {:ok, brokers, topics} ->
        Logger.info("Grada (#{inspect(service_id)}): initial metadata ok after retry")
        init_api_versions(service_id, brokers)
        state = %Service{state | brokers: brokers, topics: topics, ready: true}
        send(self(), :update_metadata)
        {:noreply, state}

      {:error, reason} ->
        delay = initial_retry_delay(attempt)

        Logger.warning(
          "Grada (#{inspect(service_id)}): initial metadata still failing " <>
            "(#{inspect(reason)}); next try in #{delay}ms"
        )

        Process.send_after(self(), {:retry_initial_metadata, attempt + 1}, delay)
        {:noreply, %Service{state | brokers: seed_brokers_map(seed)}}
    end
  end

  defp try_initial_metadata(service_id, seed) do
    case get_metadata(service_id, seed) do
      {:ok, brokers, topics} when map_size(brokers) > 0 ->
        {:ok, brokers, topics}

      {:ok, _brokers, _topics} ->
        {:error, :empty_broker_list}

      {:error, error} ->
        {:error, error}
    end
  end

  @doc false
  def initial_retry_delay(attempt) when is_integer(attempt) and attempt >= 0 do
    # 1s, 2s, 4s, 8s, 16s, 30s, 30s, … (Bitshift avoids Integer.pow/2 for Elixir 1.10)
    factor = Bitwise.bsl(1, min(attempt, 5))
    min(@initial_retry_max_ms, @initial_retry_base_ms * factor)
  end

  # bootstrap_servers: "host:port" strings (as in Java), or maps/keyword lists
  defp seed_brokers(%{bootstrap_servers: servers}) when is_binary(servers),
    do: seed_brokers(%{bootstrap_servers: String.split(servers, ",", trim: true)})

  defp seed_brokers(%{bootstrap_servers: servers}) when is_list(servers),
    do: normalize_broker_list(servers)

  defp seed_brokers(_), do: []

  @doc false
  def normalize_broker_list(brokers) do
    Enum.map(brokers, fn
      server when is_binary(server) ->
        parse_broker_string(server)

      %{host: host} = b ->
        %{host: host, port: Map.get(b, :port, 9092)}

      b when is_list(b) ->
        %{host: Keyword.fetch!(b, :host), port: Keyword.get(b, :port, 9092)}

      other ->
        other
    end)
  end

  defp parse_broker_string(server) do
    s = String.trim(server)

    case s do
      "[" <> rest ->
        case String.split(rest, "]", parts: 2) do
          [host, ":" <> port] -> %{host: host, port: String.to_integer(port)}
          [host, ""] -> %{host: host, port: 9092}
        end

      _ ->
        case String.split(s, ":") do
          [host, port] -> %{host: host, port: String.to_integer(port)}
          [host] -> %{host: host, port: 9092}
          # Bare IPv6 address without brackets (e.g. "::1")
          _ -> %{host: s, port: 9092}
        end
    end
  end

  # Temporary broker map keyed by index so get_brokers/send_request can resolve
  # seed hosts before the first successful Metadata response.
  defp seed_brokers_map(brokers) when is_list(brokers) do
    brokers
    |> Enum.with_index()
    |> Map.new(fn
      {%{host: host} = b, idx} ->
        {idx, %{host: host, port: Map.get(b, :port, 9092)}}

      {_, idx} ->
        {idx, %{host: "127.0.0.1", port: 9092}}
    end)
  end

  # As Java's metadata refresh backoff (retry.backoff.ms): requests start at
  # least @refresh_backoff_ms apart. 1 000 partitions retrying
  # not_leader_for_partition on a new topic asked for one after another,
  # about 75 a second, each with every partition.
  defp refresh_soon(%Service{refresh_started: started} = state) do
    wait =
      if started,
        do: started + @refresh_backoff_ms - System.monotonic_time(:millisecond),
        else: 0

    if wait > 0 do
      Process.send_after(self(), :refresh_now, wait)
      %{state | refresh: :backoff}
    else
      refresh(state)
    end
  end

  defp refresh(%Service{service_id: service_id} = state) do
    service = self()

    {pid, mon} =
      spawn_monitor(fn -> send(service, {:refreshed, self(), fetch_metadata(service_id)}) end)

    %{state | refresh: {pid, mon}, refresh_started: System.monotonic_time(:millisecond)}
  end

  # The callers of the request get its result; those that came meanwhile get
  # the next one
  defp refreshed(result, state) do
    for from <- state.refresh_waiting, do: GenServer.reply(from, result)

    case state.refresh_next do
      [] -> %{state | refresh: nil, refresh_waiting: []}
      next -> refresh_soon(%{state | refresh_waiting: next, refresh_next: []})
    end
  end

  # A metadata request to the first of `brokers` that answers
  defp get_metadata(service_id, brokers) do
    started = System.monotonic_time()
    result = do_get_metadata(service_id, brokers)

    {measurements, status} =
      case result do
        {:ok, brokers, topics} -> {%{brokers: map_size(brokers), topics: map_size(topics)}, :ok}
        {:error, error} -> {%{brokers: 0, topics: 0}, {:error, error}}
      end

    measurements = Map.put(measurements, :duration, System.monotonic_time() - started)
    Grada.Telemetry.execute([:metadata], measurements, %{service: service_id, result: status})
    result
  end

  defp do_get_metadata(service_id, []) do
    Logger.error("Grada (#{inspect(service_id)}): No brokers available!")
    {:error, :no_brokers_available}
  end

  defp do_get_metadata(service_id, [{:error, error} | _]) do
    Logger.error("Grada (#{inspect(service_id)}): Error getting metadata: #{inspect(error)}")
    {:error, error}
  end

  defp do_get_metadata(service_id, [%{host: host} = broker | rest]) do
    conn = %{
      service_id: service_id,
      host: host,
      port: Map.get(broker, :port, 9092),
      group: :shared
    }

    case Grada.Connection.send_request(conn, req_metadata()) do
      {:ok, {brokers, topics}} ->
        # Update last known metadata
        GenServer.cast(via(service_id), {:updated_metadata, brokers, topics})
        {:ok, brokers, topics}

      {:error, error} ->
        do_get_metadata(service_id, rest ++ [{:error, error}])
    end
  end

  # Before the service is ready, as Java asks a connection's ApiVersions
  # before its first request: until then requests go at their oldest version
  # (a JoinGroup without group_instance_id joined as a dynamic member). The
  # broker is given, as Grada.Connection would ask this process for one; a
  # failure leaves the oldest versions and must not stop the service
  defp init_api_versions(service_id, brokers) do
    brokers
    |> Map.values()
    |> init_api_versions_from_brokers(service_id)
  catch
    kind, reason ->
      Logger.error(
        "Grada (#{inspect(service_id)}): Could not get API versions!: #{inspect({kind, reason})}"
      )

      save_api_versions(service_id, %{})
  end

  defp init_api_versions_from_brokers([], service_id) do
    Logger.error("Grada (#{inspect(service_id)}): Could not get API versions from any broker!")
    save_api_versions(service_id, %{})
  end

  defp init_api_versions_from_brokers([%{host: host, port: port} | rest], service_id) do
    conn = %{service_id: service_id, host: host, port: port, group: :shared}

    case do_get_api_versions(service_id, conn) do
      :ok -> :ok
      {:error, _} -> init_api_versions_from_brokers(rest, service_id)
    end
  end

  defp do_get_api_versions(service_id, conn) do
    case Grada.Connection.send_request(conn, req_api_versions()) do
      {:ok, versions} when is_list(versions) ->
        config = Grada.Config.get_config(service_id)
        versions = make_api_versions(versions, config, [])

        case get_api_versions(service_id) do
          ^versions -> :ok
          _ -> save_api_versions(service_id, versions)
        end

      {:ok, {:error, error}} ->
        Logger.error("Grada (#{service_id}): Could not get API versions!: #{inspect(error)}")
        {:error, error}

      {:error, error} ->
        Logger.error("Grada (#{service_id}): Could not get API versions!: #{inspect(error)}")
        {:error, error}
    end
  end

  defp make_api_versions([], _config, acc), do: Map.new(acc)

  defp make_api_versions([{api_key, {api_name, _kafka_min, kafka_max}} | rest], config, acc) do
    {supported_min, supported_max} = supported_api_vsns(api_name)
    vsn = min(supported_max, max(supported_min, min(supported_max, kafka_max)))

    acc = [{api_key, {api_name, vsn}} | acc]
    make_api_versions(rest, config, acc)
  end

  # A broker that has not caught up yet (a topic just created, a failover)
  # leaves a known topic out of its response: keep the topic until it has
  # been missing for metadata_max_age_ms, so sends to it do not fail meanwhile
  defp keep_missing(%Service{topics: old}, topics) when not is_map(old), do: {topics, %{}}

  defp keep_missing(%Service{topics: old, missing: missing, service_id: service_id}, topics) do
    now = System.monotonic_time(:millisecond)
    oldest = now - Grada.Config.get_config(service_id).metadata_max_age_ms

    Enum.reduce(old, {topics, %{}}, fn {topic, meta}, {topics, kept} ->
      since = Map.get(missing, topic, now)

      if Map.has_key?(topics, topic) or since <= oldest,
        do: {topics, kept},
        else: {Map.put(topics, topic, meta), Map.put(kept, topic, since)}
    end)
  end

  @doc false
  def get_cached_topic(service_id, topic),
    do: :persistent_term.get({__MODULE__, service_id, :topics, topic}, nil)

  defp topic_names_key(service_id), do: {__MODULE__, service_id, :topic_names}

  defp do_cache_topics(%Service{service_id: service_id, topics: topics}) do
    new_names = MapSet.new(Map.keys(topics))
    old_names = :persistent_term.get(topic_names_key(service_id), MapSet.new())

    # Evict persistent_term entries for topics that disappeared from metadata.
    for topic <- MapSet.difference(old_names, new_names) do
      :persistent_term.erase({__MODULE__, service_id, :topics, topic})
    end

    # every persistent_term write triggers a global GC: write only changes
    if new_names != old_names, do: :persistent_term.put(topic_names_key(service_id), new_names)

    batch_size = Grada.Config.get_config(service_id).batch_size
    do_cache_topics(service_id, batch_size, Map.to_list(topics))
  end

  defp do_cache_topics(_service_id, _batch_size, []), do: :ok

  # {num_partitions, partitions, sticky}: `sticky` is the counter of the
  # sticky partitioner (Grada.Producer), kept across metadata changes
  defp do_cache_topics(service_id, batch_size, [{topic, %{partitions: partitions}} | rest])
       when map_size(partitions) > 0 do
    num = map_size(partitions)

    case get_cached_topic(service_id, topic) do
      {^num, ^partitions, _sticky} ->
        :ok

      cached ->
        sticky =
          case cached do
            {_num, _partitions, sticky} -> sticky
            nil -> {:atomics.new(:erlang.system_info(:schedulers), signed: false), batch_size}
          end

        :persistent_term.put({__MODULE__, service_id, :topics, topic}, {num, partitions, sticky})
    end

    do_cache_topics(service_id, batch_size, rest)
  end

  defp do_cache_topics(service_id, batch_size, [{topic, _} | rest]) do
    if get_cached_topic(service_id, topic) != nil do
      :persistent_term.erase({__MODULE__, service_id, :topics, topic})
    end

    do_cache_topics(service_id, batch_size, rest)
  end

  defp do_start_consumers(%Service{ready: false}), do: :ok

  defp do_start_consumers(%Service{} = state) do
    %Service{service_id: service_id, topics: topics} = state

    # without Grada.ConsumerSup yet, it starts them when it is up
    if Grada.Config.paused?(service_id, :consumers) or
         Grada.ConsumerSup.get_pid(service_id) == nil do
      :ok
    else
      config_consumers = Map.get(Grada.Config.get_config(service_id), :assign) || []
      spawn(fn -> do_start_consumers(config_consumers, service_id, topics) end)
    end
  end

  defp do_start_consumers([], _service_id, _topics), do: :ok

  defp do_start_consumers([%{topic: topic} = opts | rest], service_id, topics) do
    case topics do
      %{^topic => %{partitions: topic_partitions}} when map_size(topic_partitions) > 0 ->
        partitions =
          case opts do
            %{partitions: opt_partitions} when opt_partitions != [] ->
              opt_partitions

            _ ->
              Enum.to_list(0..(map_size(topic_partitions) - 1))
          end

        do_start_consumer_partition(partitions, topic, service_id, opts)

      _ ->
        Logger.error("Could not start consumer for #{topic}: topic not found")
    end

    do_start_consumers(rest, service_id, topics)
  end

  defp do_start_consumer_partition([], _topic, _service_id, _opts), do: :ok

  defp do_start_consumer_partition([partition | rest], topic, service_id, opts) do
    case Grada.Consumer.start(service_id, topic, partition, Map.to_list(opts)) do
      {:ok, _pid} ->
        :ok

      {:error, error} ->
        Logger.error("Could not start consumer: #{inspect(error)}")
    end

    do_start_consumer_partition(rest, topic, service_id, opts)
  end
end

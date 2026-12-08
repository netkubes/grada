# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada do
  @moduledoc """
  Public API for the Grada Kafka client.

  Define a service module with `use Grada`, start it under your application
  supervisor, then send, fetch, or subscribe against a Kafka cluster. Names
  follow the Java client (see [Coming from the Java Client](from-java.html)).

  ## Quick start

      defmodule MyClient do
        use Grada

        def handle_record(%Grada.ConsumerRecord{offset: offset, value: value}) do
          IO.inspect({offset, value})
          :ok
        end
      end

  Add the client to your application supervisor:

      children = [
        {MyClient, bootstrap_servers: ["127.0.0.1:9092"]}
      ]

      Supervisor.start_link(children, strategy: :one_for_one, name: MyApp.Supervisor)

  Then produce and consume:

      :ok = MyClient.create_topic("events", num_partitions: 3)
      {:ok, %Grada.RecordMetadata{offset: 0}} = MyClient.send_sync("events", "hello", key: "user-1")
      {:ok, _pid} = MyClient.subscribe(["events"], group_id: "my-group")

  ## The service module

  A service is one client of one cluster: its connections, metadata,
  producers and consumers. The module that calls `use Grada` names it (the
  `service_id` of every function here) and receives the records of its
  consumers through the callbacks (`c:handle_record/1`, `c:after_poll/3`,
  ...). An application can run several services, for several clusters or
  configurations.

  `use Grada` also defines, in that module, every function of this module
  without the `service_id` argument:

      MyClient.describe_cluster()          # Grada.describe_cluster(MyClient)
      MyClient.fetch("events", 0, 0)       # Grada.fetch(MyClient, "events", 0, 0)
      MyClient.send("events", "v", [])     # Grada.send(MyClient, "events", "v", [])

  `send/3` has no default for its options there, so that it does not clash
  with `Kernel.send/2`. `child_spec/1`, `start_link/1` and `stop/0` can be
  overridden.

  `use Grada, otp_app: :my_app` also reads the service config from
  `Application.get_env(:my_app, MyClient)` (see
  [Configuration](configuration.html)).

  ## Errors

  Functions return `{:error, reason}` rather than raising. `reason` is an
  atom of Kafka's error codes in snake case (`:topic_not_found`,
  `:offset_out_of_range`, `:not_leader_for_partition`...), a connection
  error (`:timeout`, `:closed`...), or a tuple with more detail
  (`{:kafka_error, error}`, `{error, message}`). [Errors](errors.html) lists
  them, with what Grada retries by itself.

  ## Guides

  * [Quick Start](quick-start.html) — a first send, fetch and subscribe
  * Tutorials: [Your First Grada App](first-app.html) ·
    [A Consumer Group Service](consumer-group-service.html) ·
    [Exploring a Cluster](https://github.com/netkubes/grada/blob/main/examples/cluster_explorer.livemd)
    (Livebook)
  * [Configuration](configuration.html) — every option, and several clusters
  * [Producing](producing.html) · [Consuming](consuming.html) ·
    [Offsets & Groups](offsets-and-groups.html)
  * [Administration](administration.html) · [Monitoring](monitoring.html)
  * How-to: [Handling Errors](handling-errors.html) ·
    [Testing Your App](testing-your-app.html) ·
    [Performance Tuning](performance-tuning.html) ·
    [Running in Production](production.html) ·
    [From Java](from-java.html) · [From brod](from-brod.html)
  * [Cheatsheet](cheatsheet.html)
  * [Configuration Reference](configuration-reference.html) ·
    [Telemetry Reference](telemetry.html) · [Errors](errors.html)
  """

  require Logger

  import Grada.Requests

  ## ===================================================================
  ## Types
  ## ===================================================================

  @typedoc """
  A service config option, named as the Java client config in snake case
  (`bootstrap.servers` is `:bootstrap_servers`). Defaults and meaning are
  in the [Configuration Reference](configuration-reference.html).
  """
  @type config_opt ::
          {:bootstrap_servers, [String.t() | config_broker] | String.t()}
          | {:client_id, String.t()}
          | {:metadata_max_age_ms, pos_integer}
          | {:socket_connection_setup_timeout_ms, pos_integer}
          | {:reconnect_backoff_ms, non_neg_integer}
          | {:reconnect_backoff_max_ms, non_neg_integer}
          | {:connections_max_idle_ms, pos_integer}
          | {:request_timeout_ms, pos_integer}
          | {:socket_opts, list}
          # security
          | {:security_protocol, :plaintext | :ssl | :sasl_plaintext | :sasl_ssl}
          | {:ssl_verify, boolean}
          | {:sasl_mechanism, String.t()}
          | {:sasl_username, String.t() | nil}
          | {:sasl_password, String.t() | nil}
          | {:sasl_oauthbearer_token, {module, atom, list} | nil}
          # consumer
          | {:assign, [config_assign]}
          | {:group_id, String.t()}
          | {:fetch_max_wait_ms, pos_integer}
          | {:fetch_max_bytes, pos_integer}
          | {:max_partition_fetch_bytes, pos_integer}
          | {:isolation_level, :read_committed | :read_uncommitted}
          # producer
          | {:acks, 0 | 1 | :all}
          | {:enable_idempotence, boolean}
          | {:max_in_flight_requests_per_connection, pos_integer}
          | {:connections_per_broker, pos_integer}
          | {:buffer_memory, pos_integer}
          | {:delivery_timeout_ms, pos_integer}
          | {:linger_ms, non_neg_integer}
          | {:batch_size, pos_integer}
          | {:max_request_size, pos_integer}
          | {:compression_type, Grada.Compression.codec()}
          | {:compression_gzip_level, integer | nil}
          | {:compression_lz4_level, integer | nil}
          | {:compression_zstd_level, integer | nil}

  @typedoc "A bootstrap server as a keyword list, instead of `\"host:port\"`."
  @type config_broker :: [config_broker_opt]

  @typedoc false
  @type config_broker_opt ::
          {:host, String.t()}
          | {:port, pos_integer}

  @typedoc """
  A topic to consume without a group (Java `assign`), in the `:assign`
  config: its `:partitions` (default all) and where to start.
  """
  @type config_assign :: [config_assign_opt]

  @typedoc false
  @type config_assign_opt ::
          {:topic, String.t()}
          | {:partitions, [partition]}
          | {:start_at, :latest | :earliest | :committed | offset}
          | {:auto_offset_reset, :latest | :earliest}
          | {:group_id, group}

  @typedoc "The module that calls `use Grada`, which names the service."
  @type service_id :: module

  @typedoc "A broker's `node.id`."
  @type broker_id :: non_neg_integer

  @typedoc "A topic name."
  @type topic :: String.t()

  @typedoc "A consumer group id."
  @type group :: String.t()

  @typedoc "A partition number, from 0."
  @type partition :: non_neg_integer

  @typedoc "A record's position in its partition, from 0."
  @type offset :: integer

  @typedoc "The brokers of the cluster, by id."
  @type brokers ::
          %{broker_id => %{host: String.t(), port: integer}}

  @typedoc "The topics of the cluster, by name."
  @type topics :: %{topic => topic_meta}

  @typedoc "A topic's partitions, or the error of a topic that has none."
  @type topic_meta ::
          %{:partitions => partitions, optional(:error) => atom}

  @typedoc "A topic's partitions, by number."
  @type partitions :: %{partition => partition_meta}

  @typedoc """
  A partition's leader, in-sync replicas and replicas; `leader` is `-1`
  while it has none.
  """
  @type partition_meta ::
          %{
            :leader => broker_id | -1,
            :leader_epoch => integer,
            :isr => [broker_id],
            :replicas => [broker_id],
            optional(:error) => atom
          }

  @typedoc "A record key; `nil` is a null key."
  @type key :: binary | nil

  @typedoc "A record value; `nil` is a null value (a tombstone)."
  @type value :: binary | nil

  @typedoc """
  A record as `fetch/5` returns it: `{offset, key, value, %{attributes,
  timestamp, headers}}`.
  """
  @type message :: {offset, key, value, map}

  @typedoc "Milliseconds since the Unix epoch."
  @type timestamp :: non_neg_integer

  @typedoc "`use_cache: false` refreshes the metadata before answering."
  @type get_opt :: {:use_cache, boolean}

  @typedoc "Options of `fetch/5`."
  # Default max_bytes: 1 MiB
  @type fetch_opt ::
          {:max_bytes, integer}
          | {:min_bytes, integer}
          | {:max_wait_time, integer}
          # fetch_all only — stop after this many messages (default 10_000)
          | {:max_messages, pos_integer}
          # fetch_all only — stop once the next fetch offset would be >= this
          | {:until_offset, offset}
          | get_opt

  @default_fetch_max_bytes 1 * 1024 * 1024
  # create_topic/delete_topic: max ms to wait for metadata to show the change
  @default_metadata_wait 5_000
  @default_fetch_all_max_messages 10_000

  @typedoc "Options of `send/4` and `send_sync/4`."
  @type send_opt ::
          {:key, String.t() | nil}
          # default: current time
          | {:timestamp, pos_integer}
          | {:partition, partition | :any}
          | {:headers, [{String.t(), String.t() | nil}]}
          # send/4 only: `pid` gets `{tag, {:ok, Grada.RecordMetadata.t()} | {:error, term}}`
          | {:callback, {pid, term}}

  @typedoc "A request record, for Grada's own modules."
  @type request :: tuple

  @doc """
  Called for every record received by a consumer.

  Return values:

  * `:ok` — record processed; nothing is committed now (a member of
    `subscribe/3` auto-commits its position, `enable_auto_commit`).
  * `:commit` — commit `offset + 1` for this record (requires `group_id`).
    A consumer started with `start_at: :committed` resumes from there.

  Prefer committing from `c:after_poll/3` rather than per record (per-record
  commits are much slower). Do **not** mix both on the same consumer —
  commits only move forward, so the later one wins, but it is wasteful.

  If this callback raises, the consumer retries the same record after a
  short sleep. Wrap your code in `try` if you want to skip on error.
  """
  @callback handle_record(Grada.ConsumerRecord.t()) :: :ok | :commit

  @doc """
  Optional: when defined, called once for the records of each record batch
  (in offset order) instead of `c:handle_record/1` for each, as the records
  a Java `poll()` returns.

  Return values:

  * `:ok` — records processed; nothing is committed now (see
    `c:handle_record/1`).
  * `:commit` — commit the offset after the last of them.

  If this callback raises, the consumer retries the same records after a
  short sleep.
  """
  @callback handle_records(topic(), partition(), [Grada.ConsumerRecord.t()]) :: :ok | :commit

  @optional_callbacks handle_records: 3

  @doc """
  Called after the records of one fetch have been handled (after
  `c:handle_record/1` for each of them), like the end of a Java `poll()` loop.

  The third argument is `next_offset` — the offset of the first record *not
  yet consumed*: last handled offset + 1, or past the transaction markers and
  aborted records that follow it, as Java's position.

  Return values:

  * `:ok` — continue from `next_offset`; nothing is committed now (see
    `c:handle_record/1`).
  * `:commit` — commit `next_offset` (as `commitSync()`) and continue.
  * `{:seek, n}` — continue from `n` instead. `n` must be greater than the
    last handled offset (otherwise it is ignored). Useful to skip ahead.

  If this callback raises, the whole batch is fetched again after a short sleep.
  """
  @callback after_poll(topic(), partition(), next_offset :: offset()) ::
              :ok | :commit | {:seek, offset()}

  @doc """
  Called after every offset commit: a callback's `:commit`, or a group
  member's auto-commit (Java `OffsetCommitCallback.onComplete`). `offset` is the
  committed next-to-consume offset. The default does nothing.
  """
  @callback on_commit(topic(), partition(), offset(), :ok | {:error, term}) :: any

  ## ===================================================================
  ## Public
  ## ===================================================================

  @doc group: "Service"
  @doc """
  Returns a child specification for a new service, suitable for an application
  supervisor. `MyClient.child_spec/1` calls it, so the service module can be
  a child itself.

  ## Examples

      children = [
        {MyClient, bootstrap_servers: ["kafka1:9092", "kafka2:9092"], group_id: "my-app"}
      ]

      Supervisor.start_link(children, strategy: :one_for_one)
  """
  @spec child_spec(service_id, [config_opt]) :: Supervisor.child_spec()
  def child_spec(service_id, config), do: Grada.ServiceSup.child_spec({service_id, config})

  @doc group: "Service"
  @doc """
  Starts the supervisor for a new service, linked to the caller process.
  Prefer `child_spec/2` in an application.

  ## Examples

      {:ok, _pid} = Grada.start_link(MyClient, bootstrap_servers: ["localhost:9092"])
  """
  @spec start_link(service_id, [config_opt]) :: {:ok, pid} | {:error, term}
  def start_link(service_id, config), do: Grada.ServiceSup.start_link(service_id, config)

  @doc group: "Service"
  @doc """
  Stops a service by stopping its main supervisor. To send the records
  still buffered first, stop the producers with `Grada.Producer.stop_all/1`,
  which waits for them.

  If the service is managed by another supervisor, that supervisor may restart it.
  """
  @spec stop(service_id) :: :ok | {:error, term}
  def stop(service_id), do: Grada.ServiceSup.stop(service_id)

  @doc group: "Topics and cluster"
  @doc """
  Returns the brokers from the last successful metadata fetch (Java
  `Admin.describeCluster`).

  Metadata is refreshed every `metadata_max_age_ms`. Pass `use_cache: false`
  to force a refresh first.

  ## Examples

      iex> MyClient.describe_cluster()
      {:ok, %{1 => %{host: "localhost", port: 9092}}}
  """
  @spec describe_cluster(service_id, [get_opt]) :: {:ok, brokers} | {:error, term}
  def describe_cluster(service_id, opts \\ []) do
    case Keyword.get(opts, :use_cache, true) do
      true ->
        Grada.Service.get_brokers(service_id)

      false ->
        case update_metadata(service_id) do
          {:ok, brokers, _topics} -> {:ok, brokers}
          {:error, error} -> {:error, error}
        end
    end
  end

  @doc group: "Topics and cluster"
  @doc """
  Returns the topics of the cluster with their partitions, from the last
  metadata (Java `listTopics`). Pass `use_cache: false` to refresh it first.

  ## Examples

      iex> {:ok, topics} = MyClient.list_topics()
      iex> Map.keys(topics)
      ["events", "orders"]
  """
  @spec list_topics(service_id, [get_opt]) :: {:ok, topics} | {:error, term}
  def list_topics(service_id, opts \\ []) do
    case Keyword.get(opts, :use_cache, true) do
      true ->
        Grada.Service.get_topics(service_id)

      false ->
        case update_metadata(service_id) do
          {:ok, _brokers, topics} -> {:ok, topics}
          {:error, error} -> {:error, error}
        end
    end
  end

  @doc group: "Topics and cluster"
  @doc """
  Refreshes the metadata now and returns the new broker and topic maps. A
  refresh in progress is shared, not repeated, and refreshes start at least
  100 ms apart, as Java's refresh backoff.
  """
  @spec update_metadata(Grada.service_id()) ::
          {:ok, Grada.brokers(), Grada.topics()} | {:error, term}
  def update_metadata(service_id), do: Grada.Service.update_metadata(service_id)

  @doc group: "Topics and cluster"
  @doc """
  Returns the partitions of a topic with their leader and replicas (Java
  `Admin.describeTopics`), or `{:error, :topic_not_found}`.

  ## Examples

      iex> MyClient.describe_topic("events")
      {:ok,
       %{
         partitions: %{
           0 => %{leader: 1, leader_epoch: 0, isr: [1], replicas: [1]},
           1 => %{leader: 1, leader_epoch: 0, isr: [1], replicas: [1]}
         }
       }}
  """
  @spec describe_topic(service_id, topic, [get_opt]) :: {:ok, topic_meta} | {:error, term}
  def describe_topic(service_id, topic, opts \\ []) do
    case Keyword.get(opts, :use_cache, true) do
      true ->
        Grada.Service.get_topic(service_id, topic)

      false ->
        case update_metadata(service_id) do
          {:ok, _brokers, %{^topic => meta}} -> {:ok, meta}
          {:ok, _brokers, _topics} -> {:error, :topic_not_found}
          {:error, error} -> {:error, error}
        end
    end
  end

  @doc group: "Topics and cluster"
  @doc """
  Returns the partition ids of a topic, in order (Java `partitionsFor`).

  ## Examples

      iex> MyClient.partitions_for("events")
      {:ok, [0, 1, 2]}
  """
  @spec partitions_for(service_id, topic, [get_opt]) :: {:ok, [partition]} | {:error, term}
  def partitions_for(service_id, topic, opts \\ []) do
    case describe_topic(service_id, topic, opts) do
      {:ok, %{error: error}} -> {:error, error}
      {:ok, %{partitions: partitions}} -> {:ok, partitions |> Map.keys() |> Enum.sort()}
      {:error, error} -> {:error, error}
    end
  end

  # Number of partitions
  @doc false
  def get_partitions(service_id, topic, opts \\ []) do
    case partitions_for(service_id, topic, opts) do
      {:ok, partitions} -> {:ok, length(partitions)}
      {:error, error} -> {:error, error}
    end
  end

  # partition => leader broker id
  @doc false
  def get_topic_leaders(service_id, topic, opts \\ []) do
    case describe_topic(service_id, topic, opts) do
      {:ok, %{error: error}} ->
        {:error, error}

      {:ok, %{partitions: partitions}} ->
        leaders = Enum.map(partitions, fn {part, %{leader: leader}} -> {part, leader} end)
        {:ok, Map.new(leaders)}

      {:error, error} ->
        {:error, error}
    end
  end

  @doc false
  def get_topic_leader(service_id, topic, partition, opts \\ []) do
    case get_topic_leaders(service_id, topic, opts) do
      {:ok, %{^partition => leader}} when is_integer(leader) and leader >= 0 ->
        {:ok, leader}

      {:ok, %{^partition => _}} ->
        {:error, :leader_not_available}

      {:ok, _leaders} ->
        {:error, :partition_not_found}

      {:error, error} ->
        {:error, error}
    end
  end

  @doc group: "Offsets"
  @doc """
  Returns the first offset of every partition of a topic (Java
  `beginningOffsets`): `0` until records are deleted by retention or
  `Grada.Admin.delete_records/3`.

  ## Examples

      iex> MyClient.beginning_offsets("events")
      {:ok, %{0 => 0, 1 => 0, 2 => 0}}
  """
  @spec beginning_offsets(service_id, topic, [get_opt]) ::
          {:ok, %{partition => offset}} | {:error, term}
  def beginning_offsets(service_id, topic, opts \\ []),
    do: offsets_for(service_id, topic, :first, opts)

  @doc group: "Offsets"
  @doc """
  Returns the log end offset (the offset the next record will get) of every
  partition of a topic (Java `endOffsets`). For an empty partition it equals
  the beginning offset.

  ## Examples

      iex> MyClient.end_offsets("events")
      {:ok, %{0 => 1, 1 => 0, 2 => 4}}
  """
  @spec end_offsets(service_id, topic, [get_opt]) ::
          {:ok, %{partition => offset}} | {:error, term}
  def end_offsets(service_id, topic, opts \\ []),
    do: offsets_for(service_id, topic, :next, opts)

  @doc group: "Offsets"
  @doc """
  Returns, for every partition of a topic, the offset of the first record
  whose timestamp is at or after `timestamp` (ms), or `nil` when there is none
  (Java `offsetsForTimes`).

  ## Examples

  Where each partition was an hour ago, to replay from there with `seek/4`:

      iex> MyClient.offsets_for_times("events", System.os_time(:millisecond) - 3_600_000)
      {:ok, %{0 => 0, 1 => nil, 2 => 3}}
  """
  @spec offsets_for_times(service_id, topic, timestamp, [get_opt]) ::
          {:ok, %{partition => offset | nil}} | {:error, term}
  def offsets_for_times(service_id, topic, timestamp, opts \\ []) when is_integer(timestamp) do
    with {:ok, offsets} <- offsets_for(service_id, topic, timestamp, opts) do
      {:ok, Map.new(offsets, fn {p, o} -> {p, if(o < 0, do: nil, else: o)} end)}
    end
  end

  defp offsets_for(service_id, topic, pos, opts) do
    with {:ok, partitions} <- partitions_for(service_id, topic, opts) do
      cached_opts = Keyword.put(opts, :use_cache, true)

      Enum.reduce_while(partitions, {:ok, %{}}, fn partition, {:ok, acc} ->
        case get_offset(service_id, topic, partition, pos, cached_opts) do
          {:ok, offset} -> {:cont, {:ok, Map.put(acc, partition, offset)}}
          {:error, error} -> {:halt, {:error, error}}
        end
      end)
    end
  end

  @doc group: "Offsets"
  @doc """
  Returns the offset committed by `group` for every partition of a topic, or
  `nil` for partitions it never committed (Java `committed`): the next
  offset the group will consume. `Grada.Admin.list_consumer_group_offsets/2`
  returns them for every topic of the group.

  While the group coordinator is not ready (a new group, a coordinator that
  moved), it retries for up to 5 seconds, as `Grada.Admin` does.

  ## Examples

      iex> MyClient.committed("events", "my-group")
      {:ok, %{0 => nil, 1 => nil, 2 => 1}}
  """
  @spec committed(service_id, topic, group, [get_opt]) ::
          {:ok, %{partition => offset | nil}} | {:error, term}
  def committed(service_id, topic, group, opts \\ []) do
    with {:ok, partitions} <- partitions_for(service_id, topic, opts) do
      Enum.reduce_while(partitions, {:ok, %{}}, fn partition, {:ok, acc} ->
        fetch = fn -> fetch_stored_offset(service_id, group, topic, partition) end

        case Grada.Groups.retry_coordinator(fetch) do
          {:ok, offset} -> {:cont, {:ok, Map.put(acc, partition, offset)}}
          {:error, error} -> {:halt, {:error, error}}
        end
      end)
    end
  end

  # ListOffsets for one partition: :first (earliest) or :next (latest)
  @doc false
  def get_offset(service_id, topic, partition, pos, opts \\ []) do
    case get_topic_leader(service_id, topic, partition, opts) do
      {:ok, broker_id} ->
        isolation = isolation_level(Grada.Config.get_config(service_id).isolation_level)

        request =
          req_offset(
            topics: [
              req_offset_topic(
                name: topic,
                partitions: [req_offset_partition(partition: partition, time: pos)]
              )
            ],
            isolation_level: isolation
          )

        case request(service_id, request, [{:broker_id, broker_id} | opts]) do
          {:ok, %{^topic => %{^partition => %{error: error}}}} ->
            {:error, error}

          {:ok, %{^topic => %{^partition => %{offsets: [offset]}}}} ->
            {:ok, offset}

          {:ok, _} ->
            {:error, :unexpected_response}

          {:error, error} ->
            {:error, error}
        end

      {:error, error} ->
        {:error, error}
    end
  end

  # first/next/total for every partition of a topic
  @doc false
  def get_offsets(service_id, topic, opts \\ []) do
    case get_partitions(service_id, topic, opts) do
      {:ok, partitions} ->
        do_get_offsets(
          partitions - 1,
          service_id,
          topic,
          Keyword.put(opts, :use_cache, true),
          %{}
        )

      {:error, error} ->
        {:error, error}
    end
  end

  defp do_get_offsets(partition, _service_id, _topic, _opts, acc) when partition < 0,
    do: {:ok, acc}

  defp do_get_offsets(partition, service_id, topic, opts, acc) do
    case get_offset(service_id, topic, partition, :first, opts) do
      {:ok, first} ->
        case get_offset(service_id, topic, partition, :next, opts) do
          {:ok, next} ->
            acc = Map.put(acc, partition, %{first: first, next: next, total: next - first})

            case partition > 0 do
              true ->
                do_get_offsets(partition - 1, service_id, topic, opts, acc)

              false ->
                {:ok, acc}
            end

          {:error, error} ->
            {:error, error}
        end

      {:error, error} ->
        {:error, error}
    end
  end

  # first/next/total plus the group's committed offset (stored_next, nil when
  # never committed) for every partition; used by Grada.Consumer
  @doc false
  def get_stored_offsets(service_id, topic, group, opts \\ []) do
    case get_topic_leaders(service_id, topic, opts) do
      {:ok, leaders} ->
        partitions = map_size(leaders)

        get_stored_offsets(
          partitions - 1,
          service_id,
          group,
          topic,
          Keyword.put(opts, :use_cache, true),
          %{}
        )

      {:error, error} ->
        {:error, error}
    end
  end

  defp get_stored_offsets(partition, _service_id, _group, _topic, _opts, acc)
       when partition < 0,
       do: {:ok, acc}

  defp get_stored_offsets(partition, service_id, group, topic, opts, acc) do
    with {:ok, first} <- get_offset(service_id, topic, partition, :first, opts),
         {:ok, next} <- get_offset(service_id, topic, partition, :next, opts),
         {:ok, stored} <- fetch_stored_offset(service_id, group, topic, partition) do
      info = %{first: first, next: next, total: next - first, stored_next: stored}
      acc = Map.put(acc, partition, info)
      get_stored_offsets(partition - 1, service_id, group, topic, opts, acc)
    end
  end

  defp fetch_stored_offset(service_id, group, topic, partition) do
    case Grada.Groups.offset_fetch(service_id, group, topic, partition) do
      {:ok, :no_offset} ->
        {:ok, nil}

      {:ok, _meta, offset} ->
        {:ok, offset}

      {:error, error} ->
        {:error, error}
    end
  end

  @doc group: "Consuming"
  @doc """
  Fetches the records of a partition from `offset`, once: one Fetch request
  to its leader, as `{offset, key, value, %{attributes, timestamp,
  headers}}`. Useful for tools and tests; to consume continuously, use a
  consumer (the `:assign` config or `subscribe/3`).

  Options:

  * `:max_bytes` — default **1 MiB**; at least one record batch is returned
    even when it is bigger
  * `:min_bytes` — default `0`
  * `:max_wait_time` — default `100` ms, how long the broker waits for
    `:min_bytes`

  Requesting an offset before the beginning or after the end offset (see
  `beginning_offsets/3`, `end_offsets/3`) returns `{:error,
  :offset_out_of_range}`. Requesting the end offset returns an empty list.

  ## Examples

      iex> MyClient.fetch("events", 0, 0)
      {:ok,
       [
         {0, "user-1", "hello",
          %{attributes: 0, timestamp: 1793199827963, headers: [{"trace", "abc"}]}}
       ]}

      iex> MyClient.fetch("events", 0, 1000)
      {:error, :offset_out_of_range}
  """
  @spec fetch(service_id, topic, partition, offset, [fetch_opt]) ::
          {:ok, [message]} | {:error, term}

  def fetch(service_id, topic, partition, offset, opts \\ []) do
    case do_fetch(service_id, topic, partition, offset, opts) do
      {:ok, messages, _next_offset} -> {:ok, messages}
      {:error, error} -> {:error, error}
    end
  end

  # Also returns the offset after the last complete batch (nil if none), which
  # moves past control batches and aborted transactions that yield no messages
  defp do_fetch(service_id, topic, partition, offset, opts) do
    max_bytes = Keyword.get(opts, :max_bytes, @default_fetch_max_bytes)

    case get_topic_leader(service_id, topic, partition, opts) do
      {:ok, broker_id} ->
        req =
          req_fetch(
            topics: [
              req_fetch_topic(
                name: topic,
                partitions: [
                  req_fetch_partition(
                    partition: partition,
                    offset: offset,
                    max_bytes: max_bytes
                  )
                ]
              )
            ],
            max_wait_time: Keyword.get(opts, :max_wait_time, 100),
            isolation_level: isolation_level(Grada.Config.get_config(service_id).isolation_level),
            min_bytes: Keyword.get(opts, :min_bytes, 0),
            max_bytes: max_bytes
          )

        case request(service_id, req, [{:broker_id, broker_id} | opts]) do
          {:ok, %{^topic => %{^partition => %{error: error}}}} ->
            {:error, error}

          {:ok, %{^topic => %{^partition => %{messages: messages} = data}}} ->
            {:ok, fetch_remove_old(messages, offset), Map.get(data, :next_offset)}

          {:ok, _} ->
            {:error, :unexpected_response}

          {:error, error} ->
            {:error, error}
        end

      {:error, error} ->
        {:error, error}
    end
  end

  # Filter messages returned in same batch but with previous offset
  defp fetch_remove_old(messages, min_offset),
    do:
      for(
        req_message(
          attributes: attrs,
          offset: offset,
          key: key,
          value: value,
          timestamp: ts,
          headers: headers
        ) <- messages,
        offset >= min_offset,
        do: {offset, key, value, %{attributes: attrs, timestamp: ts, headers: headers}}
      )

  # Repeatedly fetch until an empty batch, max_messages (default 10_000), or
  # until_offset. Returns a flat list of messages, or {:error, reason}.
  @doc false
  def fetch_all(service_id, topic, partition, offset, opts \\ []) do
    max_messages = Keyword.get(opts, :max_messages, @default_fetch_all_max_messages)
    until_offset = Keyword.get(opts, :until_offset)

    fetch_all_loop(service_id, topic, partition, offset, opts, [], 0, max_messages, until_offset)
  end

  defp fetch_all_loop(
         service_id,
         topic,
         partition,
         offset,
         opts,
         acc,
         count,
         max_messages,
         until_offset
       ) do
    if count >= max_messages or (until_offset != nil and offset >= until_offset) do
      fetch_all_result(acc, max_messages, until_offset)
    else
      case do_fetch(service_id, topic, partition, offset, opts) do
        {:ok, [], next_offset} when is_integer(next_offset) and next_offset > offset ->
          fetch_all_loop(
            service_id,
            topic,
            partition,
            next_offset,
            Keyword.put(opts, :use_cache, true),
            acc,
            count,
            max_messages,
            until_offset
          )

        {:ok, [], _next_offset} ->
          fetch_all_result(acc, max_messages, until_offset)

        {:ok, msgs, _next_offset} ->
          {last, _, _, _} = List.last(msgs)
          next_count = count + length(msgs)
          next_offset = last + 1

          fetch_all_loop(
            service_id,
            topic,
            partition,
            next_offset,
            Keyword.put(opts, :use_cache, true),
            [msgs | acc],
            next_count,
            max_messages,
            until_offset
          )

        {:error, error} ->
          {:error, error}
      end
    end
  end

  # Whole batches were fetched: trim to max_messages and until_offset
  defp fetch_all_result(acc, max_messages, until_offset) do
    acc
    |> Enum.reverse()
    |> List.flatten()
    |> Enum.take_while(fn {offset, _, _, _} -> until_offset == nil or offset < until_offset end)
    |> Enum.take(max_messages)
  end

  @doc group: "Producing"
  @doc """
  Sends a record to `topic` through the batched producer (Java `send`).

  Returns `:ok` once the record is handed to its partition producer, before
  Kafka acknowledges it. To learn the outcome, pass `callback: {pid, tag}`
  (Java `send(record, callback)`): `pid` then gets
  `{tag, {:ok, %Grada.RecordMetadata{}}}` or `{tag, {:error, reason}}`. Or
  use `send_sync/4` to wait for it.

  Options: `:key` (default `nil`), `:partition` (default: murmur2 of the key
  as in Java, or the sticky partitioner for a `nil` key), `:timestamp`,
  `:headers`, `:callback`.

  Relevant config: `acks`, `enable_idempotence`, `batch_size`, `linger_ms`,
  `buffer_memory`, `compression_type` (see [Compression](compression.html)).
  Retriable errors are retried until `delivery_timeout_ms` (see
  [Producing](producing.html)).

  When the records not acknowledged yet fill `buffer_memory`, it waits
  until acknowledgements make room, as Java. If that wait runs out and the
  record is still in the open batch, the record is dropped and this returns
  `{:error, :timeout}`. If its batch has already been closed, this returns
  `:ok`. It returns an error, without sending, for an unknown topic
  (`:topic_not_found`) or while producers are paused
  (`:service_not_available`, see `pause/3`).

  ## Examples

      :ok = MyClient.send("events", "hello", key: "user-1")

      :ok = MyClient.send("events", "hello", key: "user-1", callback: {self(), :sent})

      receive do
        {:sent, {:ok, %Grada.RecordMetadata{partition: p, offset: o}}} -> {p, o}
        {:sent, {:error, reason}} -> reason
      end
  """
  @spec send(service_id, topic, value, [send_opt]) :: :ok | {:error, term}
  def send(service_id, topic, value, opts \\ []),
    do: Grada.Producer.send(service_id, topic, value, opts)

  @doc group: "Producing"
  @doc """
  Like `send/4`, but waits until Kafka acknowledges the batch holding the
  record (Java `send(record).get()`). The wait is `delivery_timeout_ms`
  plus a few seconds. If it runs out while the record is still in the open
  batch, the record is dropped and this returns `{:error, :timeout}`, so
  the caller can retry. If the batch is already closed or in flight, this
  returns the produce result, waiting for the acknowledgement when it has
  not arrived yet. The offset in the returned `Grada.RecordMetadata` is
  `:unknown` when `acks` is `0`.

  The record is still batched with others; only this caller blocks, so many
  processes calling it at once still get the throughput of batching.

  ## Examples

      iex> MyClient.send_sync("events", "world", key: "user-1", headers: [{"trace", "abc"}])
      {:ok,
       %Grada.RecordMetadata{
         topic: "events",
         partition: 2,
         offset: 1,
         timestamp: 1793199806195
       }}

      iex> MyClient.send_sync("events", "x", partition: 0)
      {:ok, %Grada.RecordMetadata{topic: "events", partition: 0, offset: 0, timestamp: 1793199806326}}

      iex> MyClient.send_sync("missing-topic", "x")
      {:error, :topic_not_found}
  """
  @spec send_sync(service_id, topic, value, [send_opt]) ::
          {:ok, Grada.RecordMetadata.t()} | {:error, term}
  def send_sync(service_id, topic, value, opts \\ []),
    do: Grada.Producer.send_sync(service_id, topic, value, opts)

  @doc false
  def get_api_versions(service_id, opts \\ []),
    do: request(service_id, req_api_versions(), opts)

  @typedoc "Options of `create_topic/3`."
  @type create_topic_opt ::
          {:num_partitions, pos_integer}
          | {:replication_factor, pos_integer}
          | {:timeout, pos_integer}
          # default 5_000, 0 disables
          | {:metadata_wait, non_neg_integer}

  @doc group: "Topics and cluster"
  @doc """
  Creates a topic (Java `Admin.createTopics`).

  Options: `:num_partitions` (default the broker's `num.partitions`) and
  `:replication_factor` (default `1`), `:timeout` (ms the broker waits for
  the topic to be created, default `5_000`), `:metadata_wait`.

  On success the service metadata is refreshed until every partition of the
  topic has a leader that answers ListOffsets, for at most `:metadata_wait` ms (default `5_000`; `0`
  skips it), so the topic can be used right away. Running out of time still
  returns `:ok`; the periodic refresh (`metadata_max_age_ms`) catches up later.

  To change its configs, see `Grada.Admin.incremental_alter_configs/3`.

  ## Examples

      iex> MyClient.create_topic("events", num_partitions: 3, replication_factor: 3)
      :ok

      iex> MyClient.create_topic("events")
      {:error, :topic_already_exists}
  """
  @spec create_topic(service_id, topic, [create_topic_opt]) :: :ok | {:error, term}
  def create_topic(service_id, topic, opts \\ []) do
    request =
      req_create_topics(
        topics: [
          req_create_topic(
            topic: topic,
            # -1: the broker's num.partitions (CreateTopics v4+, Kafka 2.4)
            num_partitions: Keyword.get(opts, :num_partitions, -1),
            replication_factor: Keyword.get(opts, :replication_factor, 1)
          )
        ],
        timeout: Keyword.get(opts, :timeout, 5000)
      )

    case request(service_id, request, opts) do
      {:ok, %{^topic => :ok}} ->
        await_topic_metadata(service_id, topic, :present, opts)

      {:ok, %{^topic => error}} ->
        {:error, error}

      {:error, error} ->
        {:error, error}
    end
  end

  @typedoc "Options of `delete_topic/3`."
  @type delete_topic_opt ::
          {:timeout, pos_integer}
          # default 5_000, 0 disables
          | {:metadata_wait, non_neg_integer}

  @doc group: "Topics and cluster"
  @doc """
  Deletes a topic and its records (Java `Admin.deleteTopics`).

  On success the service metadata is refreshed until the topic is gone, for
  at most `:metadata_wait` ms (default `5_000`; `0` skips it). See
  `create_topic/3`.

  ## Examples

      iex> MyClient.delete_topic("events")
      :ok
  """
  @spec delete_topic(service_id, topic, [delete_topic_opt]) :: :ok | {:error, term}
  def delete_topic(service_id, topic, opts \\ []) do
    request = req_delete_topics(topics: [topic], timeout: Keyword.get(opts, :timeout, 5000))

    case request(service_id, request, opts) do
      {:ok, %{^topic => :ok}} ->
        await_topic_metadata(service_id, topic, :absent, opts)
        Grada.Service.forget_topic(service_id, topic)

      {:ok, %{^topic => error}} ->
        {:error, error}

      {:error, error} ->
        {:error, error}
    end
  end

  @metadata_wait_step 100

  # Brokers apply CreateTopics/DeleteTopics asynchronously, so poll metadata
  # instead of refreshing once
  defp await_topic_metadata(service_id, topic, state, opts) do
    wait = Keyword.get(opts, :metadata_wait, @default_metadata_wait)
    deadline = System.monotonic_time(:millisecond) + wait
    do_await_topic_metadata(service_id, topic, state, wait, deadline)
  end

  defp do_await_topic_metadata(_service_id, _topic, _state, 0, _deadline), do: :ok

  defp do_await_topic_metadata(service_id, topic, state, wait, deadline) do
    ready? =
      case update_metadata(service_id) do
        {:ok, _brokers, topics} ->
          topic_metadata_ready?(topics, topic, state) and
            (state == :absent or partition_leaders_active?(service_id, topic, topics))

        {:error, _} ->
          false
      end

    cond do
      ready? ->
        :ok

      System.monotonic_time(:millisecond) >= deadline ->
        Logger.debug("metadata for topic #{topic} not #{state} after #{wait} ms")
        :ok

      true ->
        Process.sleep(@metadata_wait_step)
        do_await_topic_metadata(service_id, topic, state, wait, deadline)
    end
  end

  # Metadata can name a leader before that broker serves the partition
  # (:not_leader_for_partition); ListOffsets on every partition confirms it
  defp partition_leaders_active?(service_id, topic, topics) do
    %{^topic => %{partitions: partitions}} = topics

    Enum.all?(Map.keys(partitions), fn partition ->
      match?({:ok, _}, get_offset(service_id, topic, partition, :next))
    end)
  end

  # :present means every partition has a leader
  @doc false
  @spec topic_metadata_ready?(Grada.topics(), topic, :present | :absent) :: boolean
  def topic_metadata_ready?(topics, topic, :absent), do: not Map.has_key?(topics, topic)

  def topic_metadata_ready?(topics, topic, :present) do
    case Map.get(topics, topic) do
      %{error: _} ->
        false

      %{partitions: partitions} when map_size(partitions) > 0 ->
        Enum.all?(partitions, fn
          {_, %{error: _}} -> false
          {_, %{leader: leader}} -> is_integer(leader) and leader >= 0
        end)

      _ ->
        false
    end
  end

  defp request(service_id, request, opts) do
    group = Keyword.get(opts, :conn_group, :shared)
    conn = %{service_id: service_id, group: group}

    conn =
      case Keyword.get(opts, :broker_id) do
        nil ->
          conn

        broker_id ->
          Map.put(conn, :broker_id, broker_id)
      end

    conn =
      case Keyword.get(opts, :timeout) do
        timeout when is_integer(timeout) and timeout > 0 -> Map.put(conn, :timeout, timeout)
        _ -> conn
      end

    Grada.Connection.send_request(conn, request)
  end

  @doc group: "Consuming"
  @doc """
  Subscribes to `topics` as a member of a consumer group (Java `subscribe`).

  Joins the group, takes part in rebalances, and runs one `Grada.Consumer`
  per assigned partition with `start_at: :committed`. Records go to the
  service module's `c:handle_record/1` and `c:after_poll/3`.

  Options:

  * `:group_id` — defaults to the service `group_id`
  * `:session_timeout_ms`, `:heartbeat_interval_ms`
  * `:enable_auto_commit` — default `true`, as Java `enable.auto.commit`:
    each partition's position is committed at most every
    `:auto_commit_interval_ms` (default `5_000`) after a delivery, and when
    its worker stops. Callbacks can still commit with `:commit`
  * `:auto_offset_reset` — `:latest` (default) or `:earliest`, where partitions
    without a committed offset start
  * `:rebalance_listener` — pid notified of assignments (see `Grada.Group.Consumer`)
  * `:name` — optional GenServer name

  and those of `Grada.Group.Consumer.start_link/2`.

  Returns `{:ok, pid}` of the `Grada.Group.Consumer` process, linked to the
  caller: start it under a supervisor, or pass the pid to `unsubscribe/1`.

  ## Examples

      {:ok, pid} = MyClient.subscribe(["orders", "payments"], group_id: "billing")

  As a supervised child, after the service (its `group_id` is the default):

      children = [
        {MyClient, bootstrap_servers: ["localhost:9092"], group_id: "billing"},
        %{id: :billing, start: {MyClient, :subscribe, [["orders"]]}}
      ]
  """
  @spec subscribe(service_id, [topic], [Grada.Group.Consumer.start_opt()]) ::
          GenServer.on_start()
  def subscribe(service_id, topics, opts \\ []) when is_list(topics) do
    group_id = Keyword.get_lazy(opts, :group_id, fn -> config_group_id(service_id) end)
    opts = opts |> Keyword.put(:topics, topics) |> Keyword.put(:group_id, group_id)
    Grada.Group.Consumer.start_link(service_id, opts)
  end

  defp config_group_id(service_id), do: Map.fetch!(Grada.Config.get_config(service_id), :group_id)

  @doc group: "Service"
  @doc """
  What the client is doing now, from its own processes (no broker
  requests), for dashboards and health checks:

    * `:service` and `:bootstrap_servers`
    * `:paused` — `%{producers: boolean, consumers: boolean}` (`pause/3`)
    * `:brokers` — `%{broker_id => %{host, port, connections}}`, the
      brokers of the last metadata and the connections open to each, by
      use (`:shared`, `:fetcher`, `{:sender, {n, acks}}`, `{:coordinator, group}`)
    * `:producers` — `buffer_memory`, `buffered_bytes` (records not
      acknowledged yet, every partition) and `partitions`: per partition its
      `broker_id`, `open_bytes` (records in the open batch), batches `ready`
      to send, `in_flight` and `retrying`, send/4 callers `waiting` for
      room, and the idempotent `producer_id` and `next_sequence`
    * `:consumers` — `fetch_max_bytes`, `buffered_bytes` (fetched, not
      processed yet) and `partitions`: per partition its `broker_id`,
      `position` (next offset), `high_watermark`, `lag` (`nil` until its
      first fetch), `last_committed`, `group_id`, `generation_id` and
      `paused`
    * `:groups` — the members started with `subscribe/3`: `group_id`,
      `topics`, `member_id`, `group_instance_id`, `generation_id` and their
      `assignment`

  A process that does not answer within 5 seconds (a member in a
  rebalance) is listed with `error: :timeout`. `Grada.Telemetry.measure/1`
  gives the totals as telemetry measurements.

  ## Examples

      iex> MyClient.status()
      %{
        service: MyClient,
        bootstrap_servers: ["localhost:9092"],
        paused: %{producers: false, consumers: false},
        brokers: %{
          1 => %{host: "localhost", port: 9092, connections: [:fetcher, :shared, {:sender, {0, -1}}]}
        },
        producers: %{
          buffer_memory: 33554432,
          buffered_bytes: 0,
          partitions: [
            %{topic: "events", partition: 0, broker_id: 1, open_bytes: 0, ready: 0,
              in_flight: 0, retrying: 0, waiting: 0, producer_id: 2, next_sequence: 1}
          ]
        },
        consumers: %{
          fetch_max_bytes: 52428800,
          buffered_bytes: 0,
          partitions: [
            %{topic: "events", partition: 0, broker_id: 1, position: 1, high_watermark: 1,
              lag: 0, last_committed: nil, group_id: "billing", generation_id: 1, paused: false}
          ]
        },
        groups: [
          %{group_id: "billing", topics: ["events"], member_id: "grada-5d0fc0ae-...",
            group_instance_id: nil, generation_id: 1, assignment: [{"events", 0}]}
        ]
      }
  """
  @spec status(service_id) :: map
  def status(service_id), do: Grada.Status.status(service_id)

  @doc group: "Consuming"
  @doc """
  Leaves the group and stops a consumer started with `subscribe/3`: its
  partitions go to the other members.

  ## Examples

      {:ok, pid} = MyClient.subscribe(["orders"], group_id: "billing")
      :ok = MyClient.unsubscribe(pid)
  """
  @spec unsubscribe(pid) :: :ok
  def unsubscribe(pid), do: Grada.Group.Consumer.stop(pid)

  @doc group: "Service"
  @doc """
  Pauses (`true`) or resumes (`false`) the producers, the consumers or
  `:all` of a service.

  While paused, producers reject new records with
  `{:error, :service_not_available}` (batches already accepted are still
  sent) and consumers stop fetching, those fetching already included: a
  delivery received while paused is dropped and read again after
  resuming. To pause one partition, see
  `pause/4`.

  ## Examples

      iex> MyClient.pause(:producers)
      :ok
      iex> MyClient.send_sync("events", "z")
      {:error, :service_not_available}
      iex> MyClient.pause(:producers, false)
      :ok
  """
  @spec pause(service_id, :producers | :consumers | :all, boolean) :: :ok
  def pause(service_id, kind, paused \\ true)

  def pause(service_id, :all, paused) do
    Grada.Config.set_paused(service_id, :producers, paused)
    Grada.Config.set_paused(service_id, :consumers, paused)
  end

  def pause(service_id, kind, paused) when kind in [:producers, :consumers],
    do: Grada.Config.set_paused(service_id, kind, paused)

  @doc group: "Consuming"
  @doc """
  The consumer of a partition (assigned or of a group) continues from
  `offset`, as Java `seek()`: a fetch in flight from the old position is
  dropped. It does not wait for the consumer (a delivery being processed
  finishes first), so the partition's own callbacks can call it. Returns
  `{:error, :consumer_not_found}` if the partition has no consumer in this
  node.

  ## Examples

  Replays a partition from where it was an hour ago:

      {:ok, %{0 => offset}} = MyClient.offsets_for_times("events", System.os_time(:millisecond) - 3_600_000)
      :ok = MyClient.seek("events", 0, offset)
  """
  @spec seek(service_id, topic, partition, offset) :: :ok | {:error, :consumer_not_found}
  def seek(service_id, topic, partition, offset),
    do: Grada.Consumer.seek(service_id, topic, partition, offset)

  @doc group: "Consuming"
  @doc """
  Pauses (`true`) or resumes (`false`) fetching one partition, as Java
  `pause()` / `resume()`: while paused nothing of it reaches the callbacks,
  and it continues from where it was. Its group membership is kept. As
  `seek/4`, it does not wait for the consumer and returns
  `{:error, :consumer_not_found}` if the partition has no consumer.

  ## Examples

      :ok = MyClient.pause("events", 0, true)
      :ok = MyClient.pause("events", 0, false)
  """
  @spec pause(service_id, topic, partition, boolean) :: :ok | {:error, :consumer_not_found}
  def pause(service_id, topic, partition, paused),
    do: Grada.Consumer.pause(service_id, topic, partition, paused)

  @doc group: "Service"
  @doc """
  Returns whether the producers (default) or the consumers of a service
  are paused (`pause/3`).

  ## Examples

      iex> MyClient.paused?(:consumers)
      false
  """
  @spec paused?(service_id, :producers | :consumers) :: boolean
  def paused?(service_id, kind \\ :producers) when kind in [:producers, :consumers],
    do: Grada.Config.paused?(service_id, kind)

  @doc false
  defmacro __using__(options) do
    quote do
      @behaviour Grada

      def child_spec(config), do: Grada.child_spec(__MODULE__, config)

      def start_link(config), do: Grada.start_link(__MODULE__, config)

      def stop(), do: Grada.stop(__MODULE__)

      def describe_cluster(opts \\ []), do: Grada.describe_cluster(__MODULE__, opts)

      def list_topics(opts \\ []), do: Grada.list_topics(__MODULE__, opts)

      def describe_topic(topic, opts \\ []), do: Grada.describe_topic(__MODULE__, topic, opts)

      def update_metadata(), do: Grada.update_metadata(__MODULE__)

      def partitions_for(topic, opts \\ []), do: Grada.partitions_for(__MODULE__, topic, opts)

      def beginning_offsets(topic, opts \\ []),
        do: Grada.beginning_offsets(__MODULE__, topic, opts)

      def end_offsets(topic, opts \\ []), do: Grada.end_offsets(__MODULE__, topic, opts)

      def offsets_for_times(topic, timestamp, opts \\ []),
        do: Grada.offsets_for_times(__MODULE__, topic, timestamp, opts)

      def committed(topic, group, opts \\ []),
        do: Grada.committed(__MODULE__, topic, group, opts)

      def fetch(topic, partition, offset, opts \\ []),
        do: Grada.fetch(__MODULE__, topic, partition, offset, opts)

      # No default for opts: a send/2 here would clash with Kernel.send/2 in
      # the client module
      def send(topic, value, opts), do: Grada.send(__MODULE__, topic, value, opts)

      def send_sync(topic, value, opts \\ []),
        do: Grada.send_sync(__MODULE__, topic, value, opts)

      def create_topic(topic, opts \\ []),
        do: Grada.create_topic(__MODULE__, topic, opts)

      def delete_topic(topic, opts \\ []),
        do: Grada.delete_topic(__MODULE__, topic, opts)

      def subscribe(topics, opts \\ []), do: Grada.subscribe(__MODULE__, topics, opts)

      def unsubscribe(pid), do: Grada.unsubscribe(pid)

      def pause(kind \\ :all, paused \\ true), do: Grada.pause(__MODULE__, kind, paused)

      def pause(topic, partition, paused), do: Grada.pause(__MODULE__, topic, partition, paused)

      def seek(topic, partition, offset), do: Grada.seek(__MODULE__, topic, partition, offset)

      def paused?(kind \\ :producers), do: Grada.paused?(__MODULE__, kind)

      def status(), do: Grada.status(__MODULE__)

      # generate an atom to be used later with persistent_term
      @config_key Module.concat(__MODULE__, ConfigKey)

      def __grada__(:use_opts), do: unquote(options)
      def __grada__(:config_key), do: @config_key

      @impl Grada
      def handle_record(_record), do: :ok

      @impl Grada
      def after_poll(_topic, _partition, _next_offset), do: :ok

      @impl Grada
      def on_commit(_topic, _partition, _offset, _result), do: :ok

      defoverridable handle_record: 1
      defoverridable after_poll: 3
      defoverridable on_commit: 4
      defoverridable child_spec: 1
      defoverridable start_link: 1
      defoverridable stop: 0
    end
  end
end

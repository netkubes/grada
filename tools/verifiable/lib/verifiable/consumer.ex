defmodule Verifiable.Consumer do
  @moduledoc """
  Grada version of Kafka's `VerifiableConsumer` (kafkatest).

  Joins `--group-id` on `--topic` with `Grada.subscribe/3` and reports
  `partitions_assigned` / `partitions_revoked`, `records_consumed` after each
  fetched batch, `offsets_committed` for every commit (when
  `--enable-autocommit` is off; Grada commits after each batch either way),
  and `record_data` per record with `--verbose`. Stops after `--max-messages`.
  """
  use GenServer

  alias Verifiable.{Config, Events}

  @switches [
    topic: :string,
    group_id: :string,
    group_instance_id: :string,
    bootstrap_server: :string,
    broker_list: :string,
    session_timeout: :integer,
    enable_autocommit: :boolean,
    max_messages: :integer,
    assignment_strategy: :string,
    reset_policy: :string,
    verbose: :boolean,
    consumer_config: :string,
    command_config: :string,
    group_protocol: :string,
    group_remote_assignor: :string
  ]

  def main(argv) do
    argv = Enum.map(argv, &String.replace(&1, ~r/^--consumer\.config$/, "--consumer-config"))
    {opts, _rest, _invalid} = OptionParser.parse(argv, switches: @switches)

    topic = opts[:topic] || raise "missing --topic"
    group_id = opts[:group_id] || raise "missing --group-id"
    props = Config.properties(opts[:command_config] || opts[:consumer_config])

    {:ok, _} = GenServer.start_link(__MODULE__, opts, name: __MODULE__)
    Verifiable.Signals.install(&shutdown/0)

    :ok =
      Config.start_client(
        Config.servers(opts),
        [group_id: group_id] ++ Config.grada_options(props)
      )

    :ok = Config.wait_topic(topic)
    Events.emit("startup_complete")

    {:ok, group} =
      Verifiable.Client.subscribe(
        [topic],
        [
          group_id: group_id,
          auto_offset_reset: reset_policy(opts[:reset_policy]),
          session_timeout_ms: Keyword.get(opts, :session_timeout, 30_000),
          rebalance_listener: Process.whereis(__MODULE__),
          # it commits after each batch itself (:commit)
          enable_auto_commit: false
        ] ++ static_member(opts[:group_instance_id]) ++ strategies(opts[:assignment_strategy])
      )

    :persistent_term.put({__MODULE__, :group}, group)
    ref = Process.monitor(__MODULE__)

    receive do
      {:DOWN, ^ref, :process, _, _} -> :ok
    end
  end

  # Outside the GenServer: leaving the group waits for the Grada workers, which
  # may be blocked in handle_record/1 calling this GenServer
  defp shutdown() do
    if :persistent_term.get({__MODULE__, :stopping}, false) == false do
      :persistent_term.put({__MODULE__, :stopping}, true)
      GenServer.cast(__MODULE__, :stopping)

      case :persistent_term.get({__MODULE__, :group}, nil) do
        nil -> :ok
        pid -> catch_exit(fn -> Grada.unsubscribe(pid) end)
      end

      Events.emit("shutdown_complete")
      System.halt(0)
    end
  end

  defp catch_exit(fun) do
    fun.()
  catch
    :exit, _ -> :ok
  end

  # kafkatest passes "None" when the node has no instance id
  defp static_member(id) when id in [nil, "None"], do: []
  defp static_member(id), do: [group_instance_id: id]

  # Java assignor class names, comma-separated, to Grada's assignors
  defp strategies(nil), do: []

  defp strategies(classes) do
    names =
      for class <- String.split(classes, ",") do
        case class |> String.trim() |> String.split(".") |> List.last() do
          "RangeAssignor" -> "range"
          "RoundRobinAssignor" -> "roundrobin"
          "CooperativeStickyAssignor" -> "cooperative-sticky"
          other -> raise "unsupported --assignment-strategy #{other}"
        end
      end

    [partition_assignment_strategy: names]
  end

  defp reset_policy(nil), do: :earliest
  defp reset_policy("earliest"), do: :earliest
  defp reset_policy("latest"), do: :latest

  ## Called from Grada consumer processes

  def handle_record(%Grada.ConsumerRecord{} = record) do
    GenServer.call(__MODULE__, {:record, record}, :infinity)
    :ok
  end

  def after_poll(topic, partition, next_offset),
    do: GenServer.call(__MODULE__, {:after_poll, topic, partition, next_offset}, :infinity)

  # Without --enable-autocommit every commit is reported, as the Java tool does
  # for its commitSync after each poll
  def on_commit(topic, partition, offset, result),
    do: GenServer.cast(__MODULE__, {:committed, topic, partition, offset, result})

  ## GenServer

  @impl true
  def init(opts) do
    {:ok,
     %{
       group_id: opts[:group_id],
       autocommit: Keyword.get(opts, :enable_autocommit, false),
       verbose: Keyword.get(opts, :verbose, false),
       max: Keyword.get(opts, :max_messages, -1),
       total: 0,
       # {topic, partition} => {count, min, max} since the last records_consumed
       pending: %{},
       done: false
     }}
  end

  # Past --max-messages the record is ignored; it is not committed either
  @impl true
  def handle_call({:record, _record}, _from, %{done: true} = state), do: {:reply, :ok, state}

  def handle_call({:record, record}, _from, state) do
    %Grada.ConsumerRecord{topic: t, partition: p, offset: o} = record

    if state.verbose do
      Events.emit("record_data", %{
        "key" => record.key,
        "value" => record.value,
        "topic" => t,
        "partition" => p,
        "offset" => o
      })
    end

    pending =
      Map.update(state.pending, {t, p}, {1, o, o}, fn {c, mn, mx} ->
        {c + 1, min(mn, o), max(mx, o)}
      end)

    total = state.total + 1
    done = state.max >= 0 and total >= state.max
    {:reply, :ok, %{state | pending: pending, total: total, done: done}}
  end

  # Grada commits right after this returns; on_commit/4 reports the result.
  # Once stopping, records were ignored, so nothing is committed (they are
  # redelivered to the next owner, as unprocessed records in Java).
  def handle_call({:after_poll, _topic, _partition, _next_offset}, _from, %{done: true} = state) do
    state = emit_consumed(state)
    Process.send_after(self(), :max_messages, 100)
    {:reply, :ok, state}
  end

  def handle_call({:after_poll, _topic, _partition, _next_offset}, _from, state) do
    {:reply, :commit, emit_consumed(state)}
  end

  @impl true
  # While leaving the group, records still in flight are not reported
  def handle_cast(:stopping, state), do: {:noreply, %{state | done: true}}

  def handle_cast({:committed, _t, _p, _o, _result}, %{autocommit: true} = state),
    do: {:noreply, state}

  def handle_cast({:committed, topic, partition, offset, result}, state) do
    offsets = [%{"topic" => topic, "partition" => partition, "offset" => offset}]

    fields =
      case result do
        :ok -> %{"offsets" => offsets, "success" => true}
        {:error, error} -> %{"offsets" => offsets, "success" => false, "error" => inspect(error)}
      end

    Events.emit("offsets_committed", fields)
    {:noreply, state}
  end

  @impl true
  def handle_info({:grada_rebalance, _pid, event, tps}, state) do
    state = if event == :partitions_revoked, do: emit_consumed(state), else: state
    partitions = for {t, p} <- tps, do: %{"topic" => t, "partition" => p}
    Events.emit(Atom.to_string(event), %{"partitions" => partitions})
    {:noreply, state}
  end

  def handle_info(:max_messages, state) do
    spawn(&shutdown/0)
    {:noreply, state}
  end

  defp emit_consumed(%{pending: pending} = state) when map_size(pending) == 0, do: state

  defp emit_consumed(state) do
    partitions =
      for {{t, p}, {c, mn, mx}} <- state.pending do
        %{"topic" => t, "partition" => p, "count" => c, "minOffset" => mn, "maxOffset" => mx}
      end

    count = Enum.reduce(partitions, 0, &(&1["count"] + &2))
    Events.emit("records_consumed", %{"count" => count, "partitions" => partitions})
    %{state | pending: %{}}
  end
end

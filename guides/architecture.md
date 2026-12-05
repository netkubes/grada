# Architecture

How Grada is shaped at runtime: its processes, how a record travels to
Kafka and back, and where state is kept. For people extending or
debugging Grada; using it needs none of this.

## Processes

```
Grada.Application
├── Registry Grada.ProcReg     unique names of every process below
└── Registry Grada.ProcMeta    lookups: connections, producers, consumers

Grada.ServiceSup  (one per service, started by your supervisor)
├── Grada.ConnectionSup
│   └── Grada.Connection       one per broker and use (shared, fetcher, sender, coordinator)
├── Grada.Service              metadata, API versions, assign consumers
├── Grada.ProducerSup
│   ├── Grada.Producer         one per partition you produce to
│   └── Grada.Sender           one per broker (connections_per_broker)
└── Grada.ConsumerSup
    ├── Grada.Consumer         one per partition consumed
    └── Grada.Fetcher          one per broker

Grada.Group.Consumer  (one per subscribe/3, linked to its caller)
└── Grada.Group.Coordinator    Join, Sync, Heartbeat, Leave
```

The service stops in reverse order: consumers first (each group worker
commits its position), then producers, while the metadata and connections
are still there.

```mermaid
flowchart LR
    App[Callers] -->|send/4| P[Producer per partition]
    P -->|encoded batches| S[Sender per broker]
    S --> C1[Connection]
    C1 --> K[(Brokers)]
    K --> C2[Connection]
    C2 --> F[Fetcher per broker]
    F -->|undecoded records| Co[Consumer per partition]
    Co -->|callbacks| M[Your module]
```

A service is the module that calls `use Grada`. Producers, senders,
fetchers and connections start on demand and are `:temporary`: one that
fails is not restarted by its supervisor, the next use starts it again
(consumers of `assign`, with the next metadata).

## Producing

1. **The caller** (`send/4`) picks the partition (murmur2 of the key, or
   the sticky partitioner), adds the record's size to the shared buffer
   count (`:atomics`), and sends the record to the partition's producer as
   a plain message. The producer and its counters are found in
   `:persistent_term`, without a call.
2. **The partition producer** encodes each record into its open batch. At
   `batch_size` or `linger_ms` it closes the batch (header, CRC32-C,
   compression) into one binary, numbers it (idempotence) and hands it to
   its broker's sender. Records keep arriving meanwhile; its mailbox is off
   the heap, so a full buffer costs the GC nothing.
3. **The sender** packs the ready batches of every partition of its broker
   into each Produce request, up to `max_request_size`, with up to
   `max_in_flight_requests_per_connection` requests in flight on its
   connection. It splits each response per partition and sends each
   producer its result as a priority message (EEP 76, OTP 28+), ahead of
   the records queued for it.
4. **The producer** replies to the `send_sync/4` callers and `send/4`
   callbacks of each batch, and frees its bytes in the buffer, which wakes
   callers waiting for room.

A retriable error (a leader that moved, a lost connection) makes the
producer refresh its leader and send every unacknowledged batch again, in
order, with the same sequence numbers: no duplicates, no reordering, until
`delivery_timeout_ms`.

## Consuming

1. **The partition consumer** resolves its start offset (`:committed` asks
   the group coordinator) and subscribes its partition at its leader's
   fetcher.
2. **The fetcher** keeps one Fetch in flight for every partition of its
   broker, with a fetch session (KIP-227): after the first request it only
   lists the partitions whose position changed. It reads ahead up to two
   deliveries per partition, within `fetch_max_bytes` for the whole
   client, and long-polls only when nothing came back.
3. It splits the response per partition into sub-binaries (no copy) and
   sends each consumer its records **undecoded**.
4. **The consumer** decodes one record batch at a time, calls your
   callbacks, commits if they return `:commit` (a group worker also
   auto-commits its position, `enable_auto_commit`), and gives the delivery
   back to the fetcher. Partitions are decoded and processed in parallel,
   one process each; an idle consumer hibernates.

Leadership changes and out-of-range offsets are recovered in the consumer
process ([Errors](errors.md#consumers)).

## Consumer groups

`subscribe/3` starts a `Grada.Group.Consumer`, which starts a
`Grada.Group.Coordinator`:

1. the coordinator finds the group coordinator broker, joins the group
   (JoinGroup) with the topics and assignors, and, if elected leader, runs
   the assignor (`Grada.Group.Assignor`) for every member (SyncGroup);
2. the group consumer starts a `Grada.Consumer` for each assigned
   partition, with `start_at: :committed`, which commits its position
   every `auto_commit_interval_ms` and when it stops (`enable_auto_commit`);
3. heartbeats keep the membership; a rebalance stops the workers of the
   partitions given up (all of them with eager assignors, only those that
   move with cooperative-sticky) and starts the new ones;
4. a worker that stops by itself is started again while its partition is
   assigned; the workers are linked to the group consumer, so they go down
   with it even when it is killed;
5. the leader's coordinator checks the metadata every `metadata_max_age_ms`
   and rebalances when a subscribed topic gains partitions or appears;
6. when the group consumer stops, it stops its workers; its coordinator
   (linked to it) then leaves the group (LeaveGroup), unless it is a static
   member, also when the group consumer was killed.

`Grada.Group.Member` is the behaviour between the coordinator and the
process that runs the workers, for other kinds of members.

## Connections and metadata

`Grada.Connection` owns one socket (TCP or TLS, after SASL if
configured): length-prefixed frames, correlation ids, many requests in
flight, responses matched in any order, and an idle timeout
(`connections_max_idle_ms`). Connections are per broker address and per
use: `:shared` for metadata and admin, `:fetcher`, `{:sender, {n, acks}}` and
`{:coordinator, group}`, so a long poll never delays a Produce. After a
failed connect, new ones to that broker back off (`reconnect_backoff_ms`).

`Grada.Service` fetches the metadata at start (retrying with backoff while
no broker answers), every `metadata_max_age_ms`, and on demand; concurrent
refreshes share one request. It negotiates the API versions once, and
starts the consumers of `assign` after every metadata update.

## State

| Where | What |
|---|---|
| `:persistent_term` | The merged config, negotiated API versions, topic metadata, the group coordinators, each producer's pid and counters: read on every call, written rarely |
| `:atomics` | The producers' pause flag and shared buffer count; the consumers' buffered bytes |
| ETS `Grada.Connection` | Reconnect backoff per broker address (failures, retry time) |
| Registries | Names of every process (`Grada.ProcReg`) and lookups by service (`Grada.ProcMeta`) |
| Processes | Batches and sequences (producers), positions and commits (consumers), fetch sessions (fetchers), in-flight requests (connections, senders) |

## Modules

| Module | Role |
|---|---|
| `Grada` | Public API and `use Grada` |
| `Grada.Admin` | Admin client |
| `Grada.Telemetry` | Events, gauges, `Telemetry.Metrics` definitions |
| `Grada.Config` | Config merge, pause flags, shared counters |
| `Grada.Service`, `Grada.ServiceSup` | Metadata, API versions, the per-service tree |
| `Grada.Connection`, `Grada.ConnectionSup` | Sockets and request correlation |
| `Grada.Sasl` | SASL handshakes |
| `Grada.Producer`, `Grada.Sender`, `Grada.ProducerSup` | Producing |
| `Grada.Consumer`, `Grada.Fetcher`, `Grada.ConsumerSup` | Consuming |
| `Grada.Groups` | Group coordinator lookup and offset requests |
| `Grada.Group.Consumer`, `Grada.Group.Coordinator`, `Grada.Group.Member`, `Grada.Group.Assignor`, `Grada.Group.Protocol` | Consumer groups |
| `Grada.Encode`, `Grada.Decode`, `lib/grada/requests.ex`, `Grada.Compression` | The wire format ([Kafka Protocol](protocol.md)) |
| `Grada.Util` | Registry helpers, priority messages, `safe_call/3` |

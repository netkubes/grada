# Performance Tuning

Grada's producer and fetch defaults are Java's, and they already give about Java's
throughput (see [Benchmarks](../benchmarks.md)). This guide is about the
knobs that move it: throughput against latency, memory, CPU, and how many
partitions.

Measure before and after: the `[:grada, :producer, :batch]` and
`[:grada, :consumer, :fetch]` events give records, bytes and latency per
batch, and `status/1` shows where records wait ([Monitoring](../monitoring.md)).

## Producing

### Send without waiting

`send/4` returns as soon as the record is queued; `send_sync/4` waits for
Kafka's acknowledgement. From one process, a loop of `send_sync/4` sends
one record per round trip. Use `send/4` for streams of records, with a
`callback:` if you need each outcome, and `send_sync/4` where the caller
must wait anyway (a request handler): many processes calling it at once
still share batches.

### Batches: `linger_ms` and `batch_size`

A partition's batch is sent when it reaches `batch_size` bytes (16 KB) or
when its first record has waited `linger_ms` (5 ms), whichever comes
first.

* **More throughput**: larger batches cost fewer requests and compress
  better. Raise `batch_size` (64-256 KB) and `linger_ms` (10-50 ms) when
  records arrive faster than one batch per `linger_ms`.
* **Less latency**: `linger_ms: 0` sends each record at once, at the cost of
  more, smaller requests. Under load, batches still fill up while
  requests are in flight.

### Compression

Compression trades CPU for fewer bytes, and with records of 1 KB or more
it often wins outright: on one broker of the reference machine of
[Benchmarks](../benchmarks.md), Grada produced 1 KB records faster with lz4
(541 k/s) than without (382 k/s), and consumed them at 1.9 M/s.

| Codec | Use |
|---|---|
| `:lz4` | The usual choice: fast both ways |
| `:zstd` | Smallest data, more CPU; good for slow links and long retention |
| `:snappy` | Fast, older; when the topic or other clients already use it |
| `:gzip` | Only for compatibility: slow |

They need their optional dependency (see [Compression](../compression.md)).

### Acks and in-flight requests

`acks: :all` (the default, with idempotence) waits for the in-sync
replicas: with replication it costs throughput (on 3 brokers, 601 k
against 905 k records/s with `acks: 1`), and it is what makes an
acknowledged record survive a broker failure. Keep it unless losing
records is acceptable.

`max_in_flight_requests_per_connection` (5) lets requests overlap the
round trip; with idempotence Grada keeps it at 5 at most. `connections_per_broker`
(1) opens more producer connections to each broker, since a broker handles
one request per connection at a time; try 2 when one broker takes the
load of many busy partitions.

### Memory: `buffer_memory`

`buffer_memory` (32 MB) bounds the records not acknowledged yet, every
partition together. When it is full, `send/4` waits until
acknowledgements make room: it is the producer's backpressure. Raise it
when bursts are larger than it and the brokers can absorb them; lower it
to bound memory. Closed batches are binaries off the process heaps, so a
full buffer costs the garbage collector nothing.

### Many partitions

Each partition has its own producer process and its own batch. With
hundreds of partitions and few records each, batches stay small: raise
`linger_ms` so they fill up. Keys spread records over partitions with
murmur2, as Java; records without a key go to one partition until its
batch is full (the sticky partitioner), which keeps batches large.

## Consuming

### Parallelism is per partition

Every partition has its own consumer process, so a topic's partitions are
decoded and processed in parallel: Grada consumed 8 partitions of 100 B
records at 10.3 M/s on one broker, and one partition at 3.6 M/s. More
partitions means more parallelism, across the members of a group as well.
Within a partition, records are processed in order, one batch at a time.

### Batch your processing

`handle_records/3` gets the records of a record batch in one call: insert
them in one database statement instead of one per record. Do not commit
per record: a commit is a round trip to the group coordinator. Group
members auto-commit every `auto_commit_interval_ms` (5 s); when you
commit yourself, do it once per fetch (`after_poll/3` returning
`:commit`).

### Fetch sizes and memory

| Option | Default | Effect |
|---|---|---|
| `fetch_max_bytes` | 50 MB | Most bytes fetched and not processed yet, every partition together: the consumers' memory bound |
| `max_partition_fetch_bytes` | 1 MB | Bytes of one partition per Fetch response |
| `fetch_max_wait_ms` | 500 ms | How long the broker waits for data before answering |

With many partitions, `fetch_max_bytes` decides the memory: each partition
reads ahead up to two responses, within that total. Lower it (and
`max_partition_fetch_bytes`) to bound memory; raise them when large
records or slow processing leave consumers waiting. A lower
`fetch_max_wait_ms` brings records sooner when traffic is low.

Idle consumers hibernate after a second, so a thousand quiet partitions
take a few MB.

## The BEAM

### Busy waiting

The BEAM's schedulers spin briefly while they wait for work, which shows
as CPU. On a machine shared with other services, these flags cut Grada's
CPU by 15-20 % at the same throughput:

```bash
ELIXIR_ERL_OPTIONS="+sbwt none +sbwtdcpu none +sbwtdio none" mix run --no-halt
```

(in a release, in `rel/vm.args.eex`).

### Priority messages

On OTP 28 and later, acknowledgements reach a busy partition producer
ahead of the records queued for it (EEP 76), which keeps a single caller
producing to one partition fast (1 038 k records/s on one broker, see
[Benchmarks](../benchmarks.md)). Grada uses it automatically.

## A starting point

| Goal | Settings |
|---|---|
| Throughput | `send/4`, `batch_size: 131_072`, `linger_ms: 20`, `compression_type: :lz4` |
| Latency | `linger_ms: 0`, `fetch_max_wait_ms: 50`, `send_sync/4` where needed |
| Low memory | `buffer_memory: 8_388_608`, `fetch_max_bytes: 8_388_608`, `max_partition_fetch_bytes: 262_144` |
| Many partitions | `linger_ms: 50`, a lower `fetch_max_bytes` |

Then measure: these are starting points, not answers.

# Test Suite

Grada is tested at several levels, from pure functions to a real cluster
whose brokers are killed while clients run, and against the Java client
wherever it can be: the same bytes on the wire, the same partitions for
the same keys, the same faults survived. This page lists every level, what
it checks and how to run it.

| Level | Where | Size | Needs | Runs in CI |
|---|---|---|---|---|
| [Unit](#unit-tests) | `test/*.exs` | 157 tests | nothing | yes |
| [Property](#property-tests) | `test/property_test.exs` | 9 properties | nothing | yes |
| [Golden: Java's bytes](#golden-tests-against-the-java-client) | `test/protocol_golden_test.exs` | 356 cases in 36 tests | nothing | yes |
| [Fake broker](#fake-broker) | `test/fake_broker_test.exs` | 69 tests | nothing | yes |
| [Docs](#docs) | `test/docs_test.exs`, `test/reference_docs_test.exs`, `test/guides_test.exs` | 11 tests, 6 doctests | nothing | yes |
| [Integration](#integration-tests) | `test/integration/` | 61 tests | one broker | Kafka 3.8.1 and 4.1.1 |
| [Examples](#examples) | `examples/*/test` | 2 projects | one broker | yes |
| [Fault injection](fault-injection.md) | `test/cluster/` | 9 scenarios | 3 brokers + toxiproxy | no |
| [Kafka system tests](kafka-system-tests.md) | `test/kafkatest/` | 21 tests | Kafka's ducktape | no |
| [Benchmarks](../benchmarks.md) | `bench/` | 11 scenarios × 7 clients, and their parallel variants | 1 or 3 brokers | no |

`mix test` runs every level that needs nothing, in about 15 seconds.
`test/perf/` has produce and consume profiling probes against the fake
broker, tagged `:perf` and left out by default
(`mix test test/perf/produce_probe_test.exs --include perf`).

## Unit tests

Pure functions and single processes, with no socket:

* **Protocol**: the versions used stay within what Kafka 4 accepts
  (KIP-896) and commit offsets in Kafka, never ZooKeeper; request and
  response bodies by version (`protocol_versions_test.exs`); record
  batches, v2 and the legacy formats (`decode_fetch_test.exs`); varints;
  CRC32-C vectors.
* **Compression**: every codec, through the fetch decoder too;
  xerial-framed (32 KiB blocks) and raw snappy; LZ4 frames with
  independent 64 KiB blocks and without content size, as the Java client
  writes them; levels; unknown codecs and corrupt data are errors, never
  exceptions.
* **Producer policy**: murmur2 partitioning (the Java client's partition
  for a key), the sticky partitioner, retriable and sequence errors.
* **Consumer policy**: commits only move forward, `{:seek, n}` only
  skips ahead, the stop conditions of `fetch_all`.
* **Groups**: the consumer protocol (subscription and assignment bytes),
  the range, round-robin and cooperative-sticky assignors
  (`group_assignor_test.exs`), committed offsets and coordinator errors,
  the coordinator cache.
* **Connections and SASL**: TLS options (peer verification with the OS CA
  store, SNI, `ssl_verify`, user `socket_opts`, a `cacertfile` replacing
  the OS store), host resolution; SCRAM
  client messages, the server signature and nonce checks, server errors,
  user name escaping.
* **Service and utilities**: the backoff of the first metadata, when a
  created or deleted topic shows in the metadata, config merging, priority
  messages (EEP 76), calls to dead processes.

## Property tests

Seeded random generators (`:rand`), so a failure prints the seed that
reproduces it:

* random record batches round trip through `Encode` and `Decode`, for every
  codec, and legacy magic-1 batches too;
* a Fetch response cut at any byte keeps its complete batches only, never
  crashing;
* random bytes never hang the decoder;
* a flipped byte inside a batch is caught by its CRC;
* varint and zigzag round trip over the whole int64 range;
* the pure-Elixir CRC32-C agrees with the `crc32cer` NIF;
* every codec round trips random data;
* murmur2 partitions are always in range.

## Golden tests against the Java client

`test/golden/cases.py` describes requests and responses of every API at
every version Grada supports; `test/golden/generate.sh` has the Java client
(`kafka-clients` 4.1.1, from the `apache/kafka` image) serialize them with
its own message classes into `golden.tsv`, 356 cases. Grada's requests must
be **byte for byte** the Java client's, and its decoders must read the
Java-encoded responses to the expected values.

```bash
test/golden/generate.sh    # regenerate (Docker), after adding cases
mix test test/protocol_golden_test.exs
```

## Fake broker

`test/support/fake_broker.exs` is a broker in the test process: it accepts
connections, decodes Grada's requests and answers what each test scripts,
including errors, delays, dropped connections and no answer at all. It
tests what a real broker cannot be made to do on demand:

* **Producer**: concurrent `send_sync/4` calls sharing one Produce request,
  `batch_size` and `linger_ms`, one request per broker for every ready
  partition, up to `max_in_flight_requests_per_connection` in flight,
  retries in order after a lost connection or a lost response, stored
  once (idempotence), an epoch bump after a dropped batch, waiting for
  a leader, waiting for `buffer_memory` room, `send/4` callbacks.
* **Consumer**: one connection and one fetch session per broker (KIP-227),
  a session the broker lost, long polls only after an empty response,
  `fetch_max_bytes` across partitions, `handle_records/3`, `seek/4` and
  `pause/4` (also from a busy consumer and from its own callbacks),
  auto-commit when the client stops, hibernation of idle consumers, a
  broker failing while a consumer resolves its start offset.
* **Connections**: pipelined requests, timeouts, a broker closing the
  socket, reconnect backoff as Java's, idle connections closing.
* **Metadata**: concurrent refreshes sharing one request, a topic missing
  from one response.
* **Throttling** (KIP-219) of producers and consumers.
* **Observability**: every telemetry event, `measure/1`, `metrics/0`
  through a Prometheus reporter, and `status/1`.

## Docs

* `docs_test.exs`: every module and visible function is documented, and
  every public function has a `@spec`.
* `reference_docs_test.exs`: the [Configuration Reference](../configuration-reference.md)
  lists every option with the default in `mix.exs`, the
  [Telemetry Reference](../telemetry.md) every event the code emits and
  every metric of `metrics/0`, and the [Errors](../errors.md) guide only
  reasons the code can return.
* `guides_test.exs`: every Elixir block of the guides parses, and calls
  only public functions of Grada (or of a client module) that exist.
* Doctests of `Grada.Compression` and `Grada.Group.Assignor`.

CI also builds the docs with `mix docs --warnings-as-errors`: no broken
references.

## Integration tests

Tagged `:integration`, against one KRaft broker with plaintext, TLS and
SASL listeners (`test/integration/docker-compose.yml`):

```bash
test/integration/gen-certs.sh
docker compose -f test/integration/docker-compose.yml up -d --wait
mix test --only integration
```

CI runs them on Kafka **3.8.1** and **4.1.1**
(`KAFKA_VERSION=4.1.1 docker compose ...`).

* **API** (31): offsets of `send_sync/4`, keys, null values, headers and
  timestamps, acks 0, 1 and `:all`, records above the broker's size,
  batches split at `max_request_size`, keys landing on the Java client's
  partitions, offsets by time, fetch limits, every `start_at`, commits,
  `assign` from config, pause; consumer groups: two members splitting
  partitions and handing them over, a member stopped by its supervisor
  leaving at once, static membership and fencing, `max_poll_interval_ms`,
  cooperative-sticky and round-robin, resuming from committed offsets,
  auto-commit on and off, a killed member, a worker started again,
  partitions added to a subscribed topic, a member that cannot join;
  `Grada.Admin` on groups, `status/1` and telemetry, idle connections, two
  services at once.
* **Admin** (12): topic and broker configs, partitions, records, group
  offsets, log dirs, leader elections and reassignments, ACLs (with
  `StandardAuthorizer`), client quotas, topics usable right after
  `create_topic/3` and gone right after `delete_topic/3`.
* **SASL** (6): PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 over TLS, OAUTHBEARER,
  a wrong password and a disabled mechanism rejected.
* **TLS** (3): peer and hostname verification against the broker's CA, an
  unknown CA rejected, `ssl_verify: false`.
* **Compression** (9): every codec read and written, checked against
  Kafka's own console producer and consumer.

## Examples

The tutorials' projects in `examples/` have their own tests, run in CI
against `examples/docker-compose.yml`: `hello_kafka` sends, consumes and
fetches; `order_processor` places 500 orders and checks that each is
processed once and the group's lag reaches 0. See
[Your First Grada App](../tutorials/first-app.md).

## Beyond one broker

* [Fault Injection](fault-injection.md): a 3-broker cluster where
  leaders, coordinators and controllers are killed, paused, isolated and
  restarted while a producer and a group of consumers run, for Grada and
  the Java client alike.
* [Kafka System Tests](kafka-system-tests.md): Apache Kafka's own client
  tests (ducktape) with Grada as the client.
* [Benchmarks](../benchmarks.md): throughput and CPU against Java,
  librdkafka, brod and kafka_ex.

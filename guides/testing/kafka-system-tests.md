# Kafka System Tests

Apache Kafka's own system tests (`tests/kafkatest`, run with
[ducktape](https://github.com/confluentinc/ducktape)) are how Kafka checks
its clients against brokers that fail and restart. They drive clients
through two programs, `VerifiableProducer` and `VerifiableConsumer`, and
let any client stand in for the Java ones (`VerifiableClientApp`). That is
how librdkafka and confluent-kafka-python are checked too.

Grada's stand-ins are `tools/verifiable`: the same command-line arguments
and the same JSON events as Kafka's. With them, the consumer-group and
replication tests run unchanged against Grada.

## Result

**21 of 21 pass**, on Kafka 3.8.1 with KRaft controllers
(`metadata_quorum: ISOLATED_KRAFT`), in 18 minutes:

| Test | Runs | What it checks |
|---|---:|---|
| `OffsetValidationTest.test_broker_rolling_bounce` | 1 | Committed offsets stay valid while every broker restarts in turn |
| `OffsetValidationTest.test_broker_failure` | 2 | ...while a broker is killed or stopped, clean and hard |
| `OffsetValidationTest.test_consumer_bounce` | 2 | ...while consumers restart, all at once or one by one |
| `OffsetValidationTest.test_consumer_failure` | 2 | ...while a consumer fails, with and without auto commit |
| `OffsetValidationTest.test_group_consumption` | 1 | A group consumes every record, each partition assigned once |
| `OffsetValidationTest.test_static_consumer_bounce_with_eager_assignment` | 4 | A restarted static member (`group.instance.id`) rejoins without a rebalance; a dynamic one causes one |
| `OffsetValidationTest.test_static_consumer_persisted_after_rejoin` | 2 | A static member keeps its identity after rejoining |
| `AssignmentValidationTest.test_valid_assignment` | 3 | Each partition goes to one member, with the range, round-robin and cooperative-sticky assignors |
| `ReplicationTest.test_replication_with_broker_failure` | 4 | Every acknowledged record survives a leader's clean and hard shutdown and bounce (idempotent producer) |

Left out: the KIP-848 consumer protocol (Grada speaks the classic one),
the plain `StickyAssignor` (Grada has cooperative-sticky), SASL, and
`test_fencing_static_consumer`, which needs more nodes than the test
machine has.

## Running them

The ducker nodes are Ubuntu containers without Erlang, so the verifiable
clients run from a self-contained release:

```bash
git clone --depth 1 --branch 3.8.1 https://github.com/apache/kafka.git ~/kafka
test/kafkatest/build-release.sh    # the release, into ~/kafka/grada-verifiable
test/kafkatest/run.sh              # ducker nodes, the tests of tests.txt (needs a JDK)
```

`test/kafkatest/tests.txt` lists the test ids and parameters, and
`test/kafkatest/results/report.txt` is the report of the last run.

## What they found

Kafka counts a consumer as joined when it reports its assignment, even an
empty one: eight consumer tests failed until Grada notified
`:partitions_assigned` after every rebalance, as Java's listener does. A
static member fenced by another with its `group_instance_id` now stops, as
Java's `FencedInstanceIdException`.

# kafkatest with Grada clients

Kafka's own system tests (`tests/kafkatest`, run with ducktape) drive clients
through `VerifiableProducer` / `VerifiableConsumer`. Any client can stand in
for the Java ones through `VerifiableClientApp` (`--globals`): here they are
Grada's `tools/verifiable`, so the official consumer-group and replication
tests run against Grada.

The ducker nodes are Ubuntu 22.04 containers without Erlang, so the tools
run from a self-contained release built in a jammy image. (Debian 11, the
usual ducker base, is archived: its package mirrors no longer resolve.)

```bash
git clone --depth 1 --branch 3.8.1 https://github.com/apache/kafka.git ~/kafka
test/kafkatest/build-release.sh          # -> ~/kafka/grada-verifiable
test/kafkatest/run.sh                    # starts ducker nodes, runs the subset (needs a JDK)
```

`run.sh` runs the subset in `tests.txt` (one ducktape test id and parameter
set per line) and copies ducktape's report to `test/kafkatest/results/`.

## The subset

The classic group protocol (no KIP-848), all with `metadata_quorum:
ISOLATED_KRAFT`:

| Test | What it checks |
|---|---|
| `client/consumer_test.py` `OffsetValidationTest` | Committed offsets stay valid while brokers or consumers fail and bounce, and every partition is assigned once |
| `OffsetValidationTest.test_static_consumer_*` | A bounced static member (`group.instance.id`) rejoins without a rebalance; a dynamic one causes one; a static member survives a broker rolling bounce |
| `AssignmentValidationTest` | Each partition is assigned to one member with the range, roundrobin and cooperative-sticky assignors |
| `core/replication_test.py` `test_replication_with_broker_failure` | Every acknowledged record survives leader shutdown and bounce, clean and hard (idempotent producer) |

Left out: the KIP-848 consumer protocol, the plain `StickyAssignor`
(Grada has cooperative-sticky only), SASL, and
`test_fencing_static_consumer` (10 nodes).

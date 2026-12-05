# Verifiable producer / consumer for Grada

Grada implementations of Kafka's `VerifiableProducer` and `VerifiableConsumer`,
the client programs Apache Kafka's system tests (`tests/kafkatest`, ducktape)
drive to check a client. Same command-line arguments and the same
newline-delimited JSON events on stdout (logs go to stderr), so they can be
plugged into kafkatest with `VerifiableClientApp`, and are reused by Grada's
fault-injection tests (`test/cluster/chaos.sh`).

```bash
cd tools/verifiable && mix compile

bin/verifiable-producer --topic t --bootstrap-server localhost:9092 \
  --max-messages 1000 --throughput 500 [--acks -1] [--producer.config p.properties]

bin/verifiable-consumer --topic t --group-id g --bootstrap-server localhost:9092 \
  [--max-messages N] [--reset-policy earliest|latest] [--enable-autocommit] [--verbose]
```

Producer events: `startup_complete`, `producer_send_success` (topic, partition,
offset, key, value), `producer_send_error`, `shutdown_complete`, `tool_data`.
Consumer events: `startup_complete`, `partitions_assigned` / `partitions_revoked`,
`records_consumed`, `offsets_committed`, `record_data` (`--verbose`),
`shutdown_complete`. Both stop cleanly on SIGTERM.

Properties files understood: `compression.type`, `linger.ms`, `batch.size`,
`acks`, `request.timeout.ms`, `fetch.max.wait.ms`, `security.protocol=SSL`.

`scripts/verify.py PRODUCER_LOG CONSUMER_LOG...` checks that every acked record
was consumed (consumers with `--verbose`) and counts duplicates;
`scripts/rebalance.sh` runs a two-consumer rebalance + SIGTERM scenario.

The project shares Grada's `deps/` and `mix.lock`, and `bin/*` run with
`--no-compile`: run `mix compile` here after changing Grada.

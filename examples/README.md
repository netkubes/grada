# Examples

Projects of the tutorials, each a Mix project that uses Grada from this
checkout (`{:grada, path: "../.."}`; in your project, `{:grada, "~> 0.2"}`).
They need a Kafka broker on `localhost:9092` (or `KAFKA_BOOTSTRAP=host:port`):

```bash
docker compose -f examples/docker-compose.yml up -d --wait
```

| Example | Tutorial | What it shows |
|---|---|---|
| [`hello_kafka`](hello_kafka) | [Your First Grada App](../guides/tutorials/first-app.md) | A client, a topic, `send_sync/4`, consuming with `assign`, `fetch/5` |
| [`order_processor`](order_processor) | [A Consumer Group Service](../guides/tutorials/consumer-group-service.md) | `subscribe/3`, committing after processing, rebalances between nodes, processing that tolerates repeats |
| [`cluster_explorer.livemd`](cluster_explorer.livemd) | — | A Livebook: brokers, topics, records, groups and lag, configs, status and telemetry |

Each project's test runs it against the broker:

```bash
cd examples/hello_kafka && mix deps.get && mix test
```

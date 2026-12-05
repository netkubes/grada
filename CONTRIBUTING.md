# Contributing

Thanks for helping with Grada. Issues and pull requests are welcome at
[github.com/netkubes/grada](https://github.com/netkubes/grada).

## Before a pull request

```bash
mix format
mix compile --warnings-as-errors
mix test                 # unit, property, golden and fake broker tests: no Kafka needed
mix dialyzer
mix docs --warnings-as-errors
```

With a change that talks to Kafka, run the integration tests too:

```bash
test/integration/gen-certs.sh
docker compose -f test/integration/docker-compose.yml up -d --wait
mix test --only integration
KAFKA_VERSION=4.1.1 docker compose -f test/integration/docker-compose.yml up -d --wait
mix test --only integration
```

CI runs all of this, and the examples' tests, on every pull request. The
[Test Suite](guides/testing/test-suite.md) guide describes each level, and
the fault-injection and Kafka system tests for changes to recovery or
groups.

## Guidelines

- **Names follow the Java client** (`linger.ms` is `linger_ms`, `send`,
  `subscribe`, `committed`...), and so does behaviour where it matters:
  partitioning, retries, idempotence, groups.
- **Keep the hot path simple and fast.** Producing and consuming changes
  should come with numbers (`bench/`, [Benchmarks](guides/benchmarks.md)).
- **Protocol changes** come with golden cases against the Java client
  (`test/golden/cases.py`, regenerated with `test/golden/generate.sh`).
- **Public functions** have a `@doc` (with examples where useful) and a
  `@spec`; internal ones are `@doc false`. `test/docs_test.exs` checks it,
  and the reference guides are checked against the code by
  `test/reference_docs_test.exs`.
- Commit messages say what changed and why, in a sentence or two.

## Reporting a bug

Include the Grada, Elixir, OTP and Kafka versions, the client config
(without credentials), and what `MyClient.status()` and the logs show.
Security issues: see [SECURITY.md](SECURITY.md).

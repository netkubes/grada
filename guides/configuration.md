# Configuration

Grada resolves configuration per **service** (your `use Grada` module) and
stores the result in `:persistent_term` for cheap reads from any process.

## Precedence

Later sources win:

1. Application env of **`:grada`** — shared defaults for every service
2. **`otp_app`** env for the service module — only if
   `use Grada, otp_app: :my_app`
3. Keyword list / map passed to **`start_link/1`** or the child spec

```elixir
# config/config.exs — global defaults (all services inherit these)
config :grada,
  security_protocol: :plaintext,
  acks: :all,
  request_timeout_ms: 60_000

# config/runtime.exs — per-service (requires otp_app)
config :my_app, MyClient,
  bootstrap_servers: [System.fetch_env!("KAFKA_HOST") <> ":9092"],
  assign: [[topic: "events", start_at: :committed]]
```

```elixir
defmodule MyClient do
  use Grada, otp_app: :my_app
end

# Child spec can still override at runtime:
{MyClient, linger_ms: 50}
```

> **Multi-cluster tip.** Global `:grada` env is intentionally shared. Prefer
> per-service start config (or `otp_app`) for `bootstrap_servers` and `assign` so
> clusters do not leak into each other.

## Options

The [Configuration Reference](configuration-reference.md) lists every
option with its default: connection, security, consumer, producer,
`assign` entries and `subscribe/3`. Names follow the Java client
(`linger.ms` is `linger_ms`).

## SASL

With `security_protocol: :sasl_plaintext` or `:sasl_ssl`, every new
connection authenticates before its first request (`Grada.Sasl`):

```elixir
security_protocol: :sasl_ssl,
sasl_mechanism: "SCRAM-SHA-512",
sasl_username: "alice",
sasl_password: System.fetch_env!("KAFKA_PASSWORD")
```

For `"OAUTHBEARER"`, `sasl_oauthbearer_token: {MyApp.Tokens, :fetch, []}`
is called for each new connection and returns `{:ok, token}`. When the
broker limits the session (`connections.max.reauth.ms`, or the token's
expiry), a connection closes at 90 % of its lifetime and its users open a
new one, which authenticates again; idempotent producers retry what was in
flight without duplicates. GSSAPI (Kerberos) is not supported.

## Consumer entries

`assign` lists partitions to consume without a group (Java `assign()`),
started with the service and after every metadata refresh:

```elixir
assign: [
  [topic: "events", start_at: :committed],
  [topic: "audit", partitions: [0, 1], start_at: :earliest]
]
```

`start_at: :committed` reads the committed offset from the group coordinator
and falls back to `auto_offset_reset` when nothing is committed. See
[Offsets & Consumer Groups](offsets-and-groups.md) and the
[keys of an entry](configuration-reference.md#assign-entries).

## Dynamic reconfiguration

The config is merged once, when the service starts. To change it, restart
the service with the new options (`Grada.stop/1`, then start it again, or
let its supervisor restart it).

For consumers there is also `Grada.Consumer.start/4`, which starts the
consumer of a partition besides those of `assign`, with options of its own,
and `Grada.Consumer.stop/2`, which stops every consumer of a topic.

## Pause flags

```elixir
Grada.pause(MyClient, :producers, true)
Grada.pause(MyClient, :consumers, true)
Grada.pause(MyClient, :all, false)

MyClient.paused?(:producers)
```

While producers are paused, `send/4` returns `{:error, :service_not_available}`.
While consumers are paused, no new consumer starts and running ones stop
fetching: a delivery being processed finishes, one received while paused
is dropped and read again after resuming. Use this for graceful drains
before stopping a service.

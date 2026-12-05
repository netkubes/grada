# TLS & Security

Grada supports plain TCP and TLS, each with or without SASL authentication
(`security_protocol: :plaintext | :ssl | :sasl_plaintext | :sasl_ssl`). SASL
is configured in [Configuration: SASL](configuration.md#sasl).

## Enabling TLS

```elixir
{MyClient,
 bootstrap_servers: ["kafka.example.com:9093"],
 security_protocol: :ssl}
```

Or via config:

```elixir
config :grada,
  security_protocol: :ssl,
  ssl_verify: true
```

## Peer verification (default)

When `security_protocol` is `:ssl` or `:sasl_ssl` and `ssl_verify: true`
(the default), connections use:

| Setting | Value |
|---|---|
| `verify` | `:verify_peer` |
| CA store | `:public_key.cacerts_get()` (OS trust store) |
| SNI | broker hostname (`server_name_indication`) |

That matches modern TLS expectations: the certificate must chain to a trusted
CA and the hostname must match.

## Local / self-signed brokers

For a dev broker with a self-signed cert:

```elixir
security_protocol: :ssl,
ssl_verify: false
```

Or override at the socket layer:

```elixir
security_protocol: :ssl,
socket_opts: [verify: :verify_none]
```

`socket_opts` are **merged on top of** the defaults (user keys win), so you
can also point at a private CA:

```elixir
security_protocol: :ssl,
socket_opts: [
  cacertfile: "/etc/ssl/kafka/ca.pem",
  # verify: :verify_peer is already the default when ssl_verify: true
]
```

A `cacertfile` replaces the OS store (the default `cacerts` is dropped).
DER certificates in `cacerts:` work too.

## How options are assembled

`Grada.Connection` builds the final list roughly as:

1. TLS defaults from `ssl_verify` (when protocol is TLS)
2. Merge `socket_opts` from service config (overrides)
3. Append low-level framing options (`{packet, 4}`, `active: false`, binary, …);
   the socket switches to `active: :once` after SASL

TCP connections only use the framing options plus any `socket_opts` you pass
(no verify/SNI).

## Timeouts

| Option | Default | Applies to |
|---|---|---|
| `socket_connection_setup_timeout_ms` | `30_000` | TCP/TLS handshake |
| `request_timeout_ms` | `30_000` | Waiting for a Kafka response on an open connection |
| `connections_max_idle_ms` | `60_000` | Tear down unused sockets |

## Security checklist

- Prefer `ssl_verify: true` in production
- Never disable verification just to "make it work" on the public internet
- Remember: **TLS ≠ authentication of the client** — without SASL (or mTLS),
  anyone who can open a TLS connection to the listener is a Kafka client
- With `:sasl_plaintext`, PLAIN sends the password in clear; use `:sasl_ssl`
  (or SCRAM)
- Network policies / private subnets remain important

## Not available

- SASL GSSAPI (Kerberos) and AWS MSK IAM
- Broker certificate pinning helpers

## Client certificates (mTLS)

There is no config key of its own: pass the certificate and key as `:ssl`
options in `socket_opts`:

```elixir
security_protocol: :ssl,
socket_opts: [
  certfile: "/etc/ssl/kafka/client.pem",
  keyfile: "/etc/ssl/kafka/client-key.pem"
]
```

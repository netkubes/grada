# Installation

## Dependency

Add Grada to your `mix.exs`:

```elixir
def deps do
  [
    {:grada, "~> 0.2"}
  ]
end
```

Then fetch and compile:

```bash
mix deps.get
mix compile
```

## Optional dependencies

Grada needs no native code. These NIFs make some things faster or
possible; add the ones you want to your own deps, and Grada uses them:

| Dependency | For | Licence |
|---|---|---|
| `{:crc32cer, "~> 0.1.10"}` | CRC32-C of record batches with less CPU (a pure-Elixir version is always there) | Apache-2.0 |
| `{:snappyer, "~> 1.2"}` | snappy compression | Apache-2.0 |
| `{:lz4b, "~> 0.0.13"}` | lz4 compression | **GPL-3.0-or-later** |
| `{:ezstd, "~> 1.2"}` | zstd compression | MIT |
| `{:telemetry_metrics, "~> 1.0"}` | `Grada.Telemetry.metrics/0`, for Prometheus or LiveDashboard | Apache-2.0 |

**Licence note:** `lz4b` is licensed under GPL-3.0-or-later, unlike Grada
(Apache-2.0) and the other optional dependencies. Grada does not include
it, but an application that adds it is distributed with GPL code; check
that this suits you before adding it.

gzip needs nothing: it is OTP's `:zlib`. See [Compression](compression.md)
and [Monitoring](monitoring.md).

## Requirements

- Elixir 1.17 or later, on OTP 26 or later: CI tests Elixir 1.17 with
  OTP 26 up to Elixir 1.20 with OTP 29. OTP 28 or later gives faster
  acknowledgements to busy producers (priority messages)
- Kafka: tested on 3.8.1 and 4.1.1. The protocol versions Grada uses to
  produce and consume exist since Kafka 0.11-1.0, and some admin calls
  need Kafka 2.4 or 2.6, but older brokers than those tested are not
  checked (see [Kafka Protocol](protocol.md))

Grada starts `:ssl`, `:public_key` and `:crypto` itself.

## Building the documentation

From a checkout of Grada:

```bash
mix deps.get
mix docs
```

The HTML goes to `doc/`: open `doc/index.html`.

# Compression

Grada reads data compressed by any Kafka client and can compress what it
produces. Supported codecs:

| Codec | Dependency | Consume | Produce |
|---|---|---|---|
| `:gzip` | none (OTP `:zlib`) | ✅ | ✅ |
| `:snappy` | `{:snappyer, "~> 1.2"}` | ✅ | ✅ |
| `:lz4` | `{:lz4b, "~> 0.0.13"}` | ✅ | ✅ |
| `:zstd` | `{:ezstd, "~> 1.2"}` | ✅ v2 batches only | ✅ v2 batches only |

**Licence note:** `lz4b` is licensed under GPL-3.0-or-later, unlike Grada
(Apache-2.0) and the other optional dependencies. Grada does not include
it, but an application that adds it is distributed with GPL code; check
that this suits you before adding it.

The NIF dependencies are optional dependencies of Grada: add the ones you
need to your own `mix.exs`, and Grada uses them:

```elixir
def deps do
  [
    {:grada, "~> 0.2"},
    # only the codecs you use
    {:lz4b, "~> 0.0.13"},
    {:ezstd, "~> 1.2"}
  ]
end
```

`Grada.Compression.available?/1` tells you whether a codec can be used at
runtime.

## Consuming

Nothing to configure. Consumers, `fetch/5` and group consumers
decompress transparently:

- **v2 record batches** (Fetch ≥ v4) for every codec.
- **Legacy wrappers** (magic 0 and 1) for gzip, snappy and lz4. Inner
  offsets and `LogAppendTime` timestamps are resolved as the Java client does.

Snappy data is accepted with or without xerial framing.

If a codec is not available, or a batch cannot be decompressed, the
partition reports `:unsupported_compression_type` or `:invalid_message`
instead of crashing the consumer. Messages decoded before the bad batch are
still delivered, and the consumer keeps retrying from the bad batch.

### zstd

With Kafka ≥ 2.1, zstd batches are read as-is through Fetch v10. Fetch v4–v9
cannot carry zstd; Grada never picks those versions when the broker offers
v10.

## Producing

Set the codec for the whole service, as Java's `compression.type`:

```elixir
{MyClient,
 bootstrap_servers: ["kafka:9092"],
 compression_type: :lz4,
 # optional, codec-specific (gzip 0-9, lz4 0-12, zstd 1-22)
 compression_lz4_level: 6}
```

Every batch sent by `send/4` and `send_sync/4` is then compressed. As in the
Java client, the codec belongs to the producer, not to each record.

The configuration is checked when the service starts. It raises
`ArgumentError` when:

- the codec is unknown,
- its optional dependency is not loaded, or
- a level is outside its codec's range (gzip 0-9, lz4 0-12, zstd 1-22).

On the wire:

- the records section of each v2 batch is compressed and the codec is set in
  the batch attributes. zstd needs Produce v7, negotiated automatically with
  Kafka ≥ 2.1; older brokers reject it with `:unsupported_compression_type`.

Wire formats match the Java client: xerial framing for snappy, and LZ4 frames
with independent 64 KiB blocks.

Which codec to choose, and what it costs: [Performance
Tuning](howto/performance-tuning.md#compression).

# Kafka Protocol

Grada speaks the Kafka binary protocol itself, with no other library:
hand-written binary patterns in `lib/grada/encode.ex` and
`lib/grada/decode.ex`, and request records in `lib/grada/requests.ex`. Its
requests are checked byte for byte against the Java client's, for every
version below ([Test Suite](testing/test-suite.md)).

## Versions

When a service starts, Grada asks a broker for the versions it supports
(`ApiVersions`) and uses, for each API, the highest version both support:

| API | Key | Versions |
|---|---:|---|
| PRODUCE | 0 | 3-11 |
| FETCH | 1 | 4-12 |
| LIST_OFFSETS | 2 | 1-7 |
| METADATA | 3 | 0-12 |
| OFFSET_COMMIT | 8 | 2-8 |
| OFFSET_FETCH | 9 | 1-7 |
| FIND_COORDINATOR | 10 | 0-4 |
| JOIN_GROUP | 11 | 0-9 |
| HEARTBEAT | 12 | 0-4 |
| LEAVE_GROUP | 13 | 0-5 |
| SYNC_GROUP | 14 | 0-5 |
| DESCRIBE_GROUPS | 15 | 0-6 |
| LIST_GROUPS | 16 | 0-4 |
| SASL_HANDSHAKE | 17 | 0-1 |
| API_VERSIONS | 18 | 0 |
| CREATE_TOPICS | 19 | 2-7 |
| DELETE_TOPICS | 20 | 1-6 |
| DELETE_RECORDS | 21 | 0-2 |
| INIT_PRODUCER_ID | 22 | 0-4 |
| DESCRIBE_ACLS | 29 | 1-3 |
| CREATE_ACLS | 30 | 1-3 |
| DELETE_ACLS | 31 | 1-3 |
| DESCRIBE_CONFIGS | 32 | 1-4 |
| DESCRIBE_LOG_DIRS | 35 | 1-4 |
| SASL_AUTHENTICATE | 36 | 0-2 |
| CREATE_PARTITIONS | 37 | 0-3 |
| DELETE_GROUPS | 42 | 0-2 |
| ELECT_LEADERS | 43 | 1-2 |
| INCREMENTAL_ALTER_CONFIGS | 44 | 0-1 |
| ALTER_PARTITION_REASSIGNMENTS | 45 | 0 |
| LIST_PARTITION_REASSIGNMENTS | 46 | 0 |
| OFFSET_DELETE | 47 | 0 |
| DESCRIBE_CLIENT_QUOTAS | 48 | 0-1 |
| ALTER_CLIENT_QUOTAS | 49 | 0-1 |

Flexible versions (KIP-482: compact strings and arrays, tagged fields) are
used wherever the broker offers them. SASL runs before `ApiVersions`, on
each new connection.

### Brokers

* **Tested**: Kafka 3.8.1 and 4.1.1, in CI and on a 3-broker cluster.
* **Oldest**: the lowest versions above are those Kafka 4 still accepts
  (KIP-896 removed the older ones). Those for producing and consuming exist
  since Kafka 0.11-1.0 (record batches v2, OffsetCommit v2), though brokers
  older than the tested ones are not checked. Some admin calls need newer
  brokers: ACLs and `Grada.Admin.describe_log_dirs/2` Kafka 2.0;
  `Grada.Admin.incremental_alter_configs/3` 2.3;
  `Grada.Admin.elect_leaders/3`, partition reassignments,
  `Grada.Admin.delete_consumer_group_offsets/3` and `create_topic/3`
  without `:num_partitions` 2.4; client quotas and
  `Grada.Admin.list_consumer_groups/2` with `:states` 2.6.
* **Not used yet**: Produce v12+ (KIP-890), Fetch v13+ (topic ids) and
  ListOffsets v8+. They are newer than what Grada needs, and brokers still
  accept the versions above.

## Record formats

### Record batches (magic 2)

What Grada writes, and what Kafka has stored since 0.11:

- CRC32-C (Castagnoli), with the optional `crc32cer` NIF or a pure-Elixir
  implementation;
- varint / zigzag lengths and deltas;
- headers, timestamps, and the idempotent producer's id, epoch and
  sequence;
- compression of the whole batch: gzip, snappy, lz4 or zstd
  ([Compression](compression.md)).

### Legacy message sets (magic 0 and 1, read only)

Written by producers older than 0.11 and possibly still in old logs.
Grada decodes them (CRC32, no headers) when a fetch returns them: the
decoder picks the format of each entry by its magic byte.

### Transactions

Grada does not produce transactionally, but reads with `isolation_level:
:read_committed` by default: control batches are skipped, and records of
aborted transactions are filtered out with the aborted transactions list
of the Fetch response.

## Framing and correlation

Each request and response is length-prefixed (`{packet, 4}` on the
socket). Each request gets a correlation id, and responses are matched by
it, so several requests are in flight on one connection at once (Produce
up to `max_in_flight_requests_per_connection`). Flexible responses have a
v1 header (tagged fields after the correlation id).

## Errors

Error codes become atoms (`:not_leader_for_partition`,
`:offset_out_of_range`...). [Errors](errors.md) lists those you can get and
what Grada does about each.

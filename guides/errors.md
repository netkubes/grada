# Errors

Grada's functions return `{:error, reason}` rather than raising, and
retry by themselves what can succeed later. This page lists the reasons
you can get, what Grada already does about each, and what is left to you.

## Where errors show up

| Where | What you get |
|---|---|
| Return values | `{:error, reason}` from `Grada` and `Grada.Admin` functions |
| `send/4` with `callback: {pid, tag}` | `{tag, {:error, reason}}` when a record is dropped |
| `send_sync/4` | `{:error, reason}`: the error that dropped the record, at once for a non-retriable one; `:timeout` when `delivery_timeout_ms` passed |
| `c:Grada.on_commit/4` | `{:error, reason}` of a commit: a callback returned `:commit`, or a group member's auto-commit |
| Telemetry | `result: {:error, reason}` in the metadata of most events ([Telemetry Reference](telemetry.md)) |
| Logs | Warnings for retries and recoveries, errors for what Grada gave up on |

Consumers never return errors to you: they recover by themselves (see
[Consumers](#consumers)), and their callbacks are retried when they raise.

## Shapes

| Shape | From | Example |
|---|---|---|
| `atom` | Most functions | `{:error, :topic_not_found}` |
| `{:kafka_error, atom}` | `Grada.committed/4` | `{:error, {:kafka_error, :group_authorization_failed}}` |
| `{atom, message}` | `Grada.Admin`, when the broker sends a message | `{:error, {:invalid_config, "Invalid value abc for configuration retention.ms: Not a number of type LONG"}}` |
| `{{topic, partition}, atom}` | `Grada.Admin`, for the first partition that failed | `{:error, {{"events", 0}, :not_leader_for_partition}}` |
| `{partition, atom}` | `Grada.Admin.delete_records/3` (one topic) | `{:error, {0, :offset_out_of_range}}` |
| `{topic, atom}` | `Grada.Admin.list_consumer_group_lag/2` | `{:error, {"events", :not_leader_for_partition}}` |
| `{broker_id, atom}` | `Grada.Admin.describe_log_dirs/2` | `{:error, {1, :cluster_authorization_failed}}` |
| `{group, atom}` | `Grada.Admin.describe_consumer_groups/2` | `{:error, {"billing", :group_authorization_failed}}` |
| `{binding, {atom, message}}` | `Grada.Admin.create_acls/2` | `{:error, {%{resource_type: :topic, ...}, {:security_disabled, "No Authorizer is configured"}}}` |

Kafka error codes are atoms of their protocol names in snake case
(`UNKNOWN_TOPIC_OR_PARTITION` is `:unknown_topic_or_partition`), a few with
their older names:

| Atom | Kafka name |
|---|---|
| `:not_leader_for_partition` | `NOT_LEADER_OR_FOLLOWER` |
| `:group_coordinator_not_available` | `COORDINATOR_NOT_AVAILABLE` |
| `:not_coordinator_for_group` | `NOT_COORDINATOR` |
| `:group_load_in_progress` | `COORDINATOR_LOAD_IN_PROGRESS` |
| `:message_size_too_large` | `MESSAGE_TOO_LARGE` |
| `:invalid_message` | `CORRUPT_MESSAGE` |
| `:invalid_message_size` | `INVALID_FETCH_SIZE` |

## Grada's errors

| Reason | Meaning | What to do |
|---|---|---|
| `:topic_not_found` | The topic is not in the metadata | Create it (`Grada.create_topic/3`); a topic created elsewhere shows up with the next refresh (`metadata_max_age_ms`) |
| `:partition_not_found` | `send/4` with a `:partition` the topic does not have | Use a partition from `Grada.partitions_for/3` |
| `:service_not_available` | Producers are paused (`Grada.pause/3`) | Resume them; batches already accepted are still sent |
| `:message_size_too_large` | The record is bigger than `max_request_size` (or the broker's `message.max.bytes`) | Raise both limits, or send smaller records |
| `:timeout` | No response within `request_timeout_ms`; a record that waited `delivery_timeout_ms`; `send/4` that waited that long (plus 5 s) for room in `buffer_memory` | Retried inside producers and consumers; elsewhere retry, or check the broker |
| `:no_brokers_found`, `:no_brokers_available` | No broker of the metadata, or of `bootstrap_servers`, could be reached | Check addresses, network and TLS/SASL settings; the `[:grada, :connection, :connect]` events give the reason |
| `:broker_not_found` | A broker's host name does not resolve | Check the addresses and DNS; retried inside producers and consumers |
| `:broker_id_unknown` | The metadata names a broker that it does not list | Transient while the cluster changes; retried inside producers and consumers |
| `:process_not_found` | The partition producer stopped while it was called | Transient: retry |
| `:not_started` | `Grada.stop/1` of a service that is not running | — |
| `:producer_stop_timeout`, `:consumer_stop_timeout` | `Grada.Producer.stop_all/1` or `Grada.Consumer.stop_all/1` waited 30 s | Some partition is still busy; see `Grada.status/1` |
| `{:codec_unavailable, codec}` | `Grada.Compression.compress/3` without the codec's dependency | Add it (`Grada.Compression.dependency/1`) |

A `compression_type` without its dependency, or an unknown one, raises
`ArgumentError` when the service starts.

Transport errors are the reasons of `:gen_tcp` and `:ssl`: `:closed`,
`:econnrefused`, `:econnreset`, `:ehostunreach`, ... They mean the request
may succeed on another connection or broker, and producers and consumers
retry them. A TLS handshake failure is OTP's
`{:tls_alert, {alert, description}}` (also in the
`[:grada, :connection, :connect]` event): a configuration problem
(certificates, host name, protocol), which is not retried.

## Kafka errors you are likely to see

| Reason | Meaning | Grada | What to do |
|---|---|---|---|
| `:not_leader_for_partition` | The broker is no longer the partition's leader | Refreshes the leader and retries | Nothing |
| `:leader_not_available` | The partition has no leader (election in progress) | Retries | Nothing, unless it lasts: too few replicas alive |
| `:not_enough_replicas`, `:not_enough_replicas_after_append` | Fewer in-sync replicas than `min.insync.replicas`, with `acks: :all` | Retries until `delivery_timeout_ms` | Bring brokers back, or lower `min.insync.replicas` |
| `:request_timed_out` | The broker could not complete it in time (replication, with `acks: :all`) | Retries | Check the replicas' load |
| `:unknown_topic_or_partition` | The broker does not have it (just created or deleted) | Retries while producing | Check the topic exists |
| `:offset_out_of_range` | The offset is before the first or after the last one | `fetch/5` returns it; consumers start again from their `start_at` | Use `Grada.beginning_offsets/3` or `Grada.end_offsets/3` |
| `:out_of_order_sequence_number` | A batch arrived ahead of its sequence | Retries it with the same sequence numbers while an earlier batch is pending; on the oldest pending batch (a gap at the broker) bumps the epoch and resends from sequence 0, as Java | Nothing |
| `:unknown_producer_id`, `:invalid_producer_epoch` | The broker lost the idempotent producer's id or epoch | Bumps the epoch and resends pending batches from sequence 0. A batch already stored under the previous epoch can be written again | Nothing |
| `:topic_authorization_failed`, `:group_authorization_failed`, `:cluster_authorization_failed` | The principal lacks an ACL | Not retried | Add the ACL (`Grada.Admin.create_acls/2`) |
| `:sasl_authentication_failed`, `:unsupported_sasl_mechanism` | SASL credentials or mechanism rejected | The connection fails | Fix `sasl_*` options |
| `:topic_already_exists` | `create_topic/3` of an existing topic | — | Ignore it if that is what you wanted |
| `:invalid_partitions`, `:invalid_replication_factor` | Bad `create_topic/3` or `Grada.Admin.create_partitions/3` values | — | A replication factor no larger than the number of brokers; partitions can only grow |
| `:policy_violation`, `:invalid_config` | The broker rejected a topic or config change | — | See the message in `{error, message}` |
| `:group_coordinator_not_available`, `:not_coordinator_for_group`, `:group_load_in_progress` | The group coordinator is starting or moved | Retried for up to 5 s by `Grada.Admin`, `Grada.committed/4` and group members | Retry later if it lasts |
| `:rebalance_in_progress`, `:illegal_generation`, `:unknown_member_id` | A commit or heartbeat of an old generation | The member joins again | Nothing; records since the last commit are consumed again |
| `:non_empty_group` | Deleting a group with members | — | Stop its members first |
| `:group_id_not_found` | The group does not exist | — | — |
| `:group_subscribed_to_topic` | Deleting offsets of a topic the group consumes | — | Stop the group, or unsubscribe it from the topic |
| `:security_disabled` | ACL calls on a broker without an authorizer | — | Configure `authorizer.class.name` on the brokers |
| `:unsupported_version` | The broker does not support a request version Grada needs | — | See [Kafka Protocol](protocol.md) for the versions used |
| `:throttling_quota_exceeded` | A controller mutation quota (topic or partition creation) | — | Retry later |

## Consumers

A partition consumer never stops for an error:

* a leadership change, broker down, lost connection or timeout refreshes
  the leader and fetches again;
* `:offset_out_of_range` (its records were deleted by retention, or the
  log was truncated) starts it again from its `start_at` (a group
  member's committed offset, or the first offset if that one was
  deleted; an offset `start_at` goes to `auto_offset_reset`), and from
  `:latest` if that fails;
* a callback that raises, or returns something it may not, is called
  again with the same records after 5 seconds: catch the exception in the
  callback to skip a record.

The `result` of `[:grada, :consumer, :fetch]` events and the logs show
what happened.

## Producers

A batch that fails with a retriable error (the leadership and replica
errors above, `:out_of_order_sequence_number`, and transport errors) is
retried, after a backoff, until `delivery_timeout_ms` from its creation.
An idempotent retry of the same epoch keeps its sequence numbers, so the
broker drops a batch it already stored. `:unknown_producer_id`,
`:invalid_producer_epoch`, and `:out_of_order_sequence_number` on the
oldest pending batch bump the producer epoch and resend pending batches
from sequence 0; a batch already stored under the previous epoch
can be written again. Then, or at once for any other error, its records
are dropped: `send_sync/4` callers and `send/4` callbacks get the error,
and a `[:grada, :producer, :batch]` event has it in `result`.

# Changelog

## [0.11.0] - 2026-12-18

Second architecture and semantics batch for the 2026-12-17 review (D-02
tombstone, D-03, D-05, D-06 remainder, D-07, Q-01 remainder,
Q-02/Q-04/Q-06/Q-07). Intentional breaking changes below (pre-1.0 semver).

### Added

- **Layered error model (D-05)**: `ErrorLayer`
  (`Transport`/`Protocol`/`Broker`/`Authentication`/`Configuration`/
  `ClientState`) and `KafkaError::layer()`; structured `KafkaError::Io`
  (keeps `io::ErrorKind`, message and source), `TlsError` (keeps address,
  `ErrorKind`, message and source), and `Protocol(ProtocolFailure)` with
  `ProtocolFailureKind` (InsufficientData/DataTooLarge/CrcMismatch/Framing/
  InvalidData/UnsupportedVersion/Encode). `ErrorSource` is a cloneable
  type-erased cause reachable through `std::error::Error::source()`;
  `KafkaError::io`, `io_context`, `io_message`, `protocol_kind`, `tls` and
  `broker` constructors are provided. Broker errors expose
  `KafkaError::broker_code()`. Central classification:
  `is_retryable()`, `is_terminal()`, `is_connection_error()`,
  `is_connection_corrupted()`, `broker_code_is_retryable()` and
  `broker_code_needs_metadata_refresh()`; producer, consumer, admin,
  transaction, group RPC and cluster connection code all use this policy.
  `KafkaError`, `ErrorLayer`, `ProtocolFailureKind` and `BufferResource` are
  `#[non_exhaustive]`. New crate-root re-exports: `BrokerConnError`,
  `BrokerConnErrors`, `BufferResource`, `ErrorLayer`, `ErrorSource`,
  `ProtocolFailure`, `ProtocolFailureKind`, `SaslError`.
- **Standard consumer group protocol (D-03)**: consumer subscription metadata
  is now `i16 version + ConsumerProtocolSubscription` (v2: sorted topics,
  `user_data=None`, previous assignment in the standard `owned_partitions`
  field, real `generation_id`); `ConsumerProtocolAssignment` is encoded and
  decoded with its leading `i16` version prefix (v0/v1 emitted, Java v3
  accepted). `Sticky` assignment derives previous ownership from standard
  `owned_partitions`, so assignment payloads interoperate with Java
  `StickyAssignor`/`RangeAssignor`/`RoundRobinAssignor` on the wire (mixed
  Rust/Java groups are covered by `tests/java_interop.rs`). Assignment honors
  every member's subscription topics (the union is assigned, each topic only
  among its subscribers;  `Range`, Java-style global `RoundRobin` and
  `Sticky`), and sticky ownership conflicts prefer the higher
  `generation_id` (`-1` for members without a generation).
- **Consumer group resilience (D-03/D-05)**: heartbeat failures for
  `NOT_COORDINATOR`/`COORDINATOR_NOT_AVAILABLE`/`COORDINATOR_LOAD_IN_PROGRESS`
  invalidate the coordinator and trigger a rejoin; coordinator addresses
  refreshed by offset commits are propagated to the heartbeat actor.
  Retryable JoinGroup/SyncGroup/coordinator lookup failures preserve the
  member id, generation and previous assignment (with jittered backoff)
  instead of clearing the membership; only `UNKNOWN_MEMBER_ID`,
  `ILLEGAL_GENERATION` (generation only) or non-retryable failures reset it.
- **Tombstones (D-02)**: `ConsumerRecord.value` and `ProducerRecord.value` are
  `Option<Bytes>` (`None` = Kafka null value/tombstone, `Some(Bytes::new())`
  = empty value). `ProducerRecord::tombstone(topic)`, `with_value`,
  `without_value` and `is_tombstone` support producing tombstones; null
  values are preserved through batching, retries, compression, transactions
  and `READ_COMMITTED` filtering.
- **Configuration validation and fallible factories (D-07)**:
  `ProducerConfig::validate()` and `ConsumerConfig::validate()` reject
  unusable/contradictory configurations (zero buffers/queues, `acks` outside
  -1/0/1, idempotence/transaction conflicts, out-of-range timeouts, empty
  group id, zero poll/fetch limits, heartbeat >= session timeout in group
  mode, ...) with `KafkaError::InvalidConfiguration`.
  `Client::producer`, `producer_default`, `consumer` and `consumer_default`
  validate before any RPC/spawn and return `Result`.
- **Observable handle results (D-07)**: `OffsetHandle::get` ->
  `Result<Option<i64>>`, `OffsetHandle::set` -> `Result<()>` (validated and
  acknowledged by the orchestrator); `GroupHandle::assignment`,
  `generation` and `member_id` return `Result`. A terminated consumer reports
  `ConnectionClosed` instead of default values.
- **Shared coordinator and DNS resolution (D-06)**: `cluster::coordinator`
  centralizes the `FindCoordinator` request, legacy/v4+ response parsing,
  async DNS, retry/deadline policy and error mapping for consumer groups,
  admin and transactions. All hostname resolution (bootstrap servers,
  coordinator lookups, metadata and broker pool) now goes through async
  `cluster::address`; `resolve_host_port` accepts `host:port` and
  `[::1]:port`, and DNS failures are transport-layer `Io` errors with their
  source preserved.
- **Module splits (Q-01)**: `src/connection/mod.rs` is split into
  `handle`, `reactor`, `sequential`, `builder` and `handshake`; `src/admin.rs`
  is split into topic/group/offset/acl/config/record modules (public
  `kafka_client::admin::*` paths unchanged). `src/producer`, `src/consumer`,
  `krb5-gss::gss` and `krb5-gss::kerberos::crypto` were already split in
  0.10/0.11.
- **Tests and CI (Q-07)**: `tests/java_interop.rs` plus
  `tests/fixtures/interop/InteropConsumer.java` exercise mixed Rust/Java
  consumer groups (two rebalance directions; gated by `KAFKA_INTEROP_JAVA=1`);
  `tests/fault_injection.rs` covers metadata/topic recreation recovery;
  connection tests cover slow/truncated/disconnected brokers and request
  timeouts; broker tests cover reconnect single-flight and exponential
  backoff. `tests/consumer_semantics.rs` adds tombstone and transactional
  tombstone coverage. New tests are wired into CI and
  `tests/run-all-tests.sh`: `fault_injection` (plus `admin`, `producer_api`,
  `transactions` and `consumer_api`, which were missing from the single-node
  CI job) runs in CI; `tests/run-all-tests.sh` now also starts the
  single-node compose stack for `fault_injection` and `java_interop` (which
  skips cleanly unless `KAFKA_INTEROP_JAVA=1` plus Java and `kafka-clients`
  are available). `java_interop` is opt-in locally (`KAFKA_INTEROP_JAVA=1`);
  it runs in a dedicated CI job with Temurin Java and `kafka-clients` jars
  extracted from the Kafka image, and its Java fixture also asserts that
  handoff commits
  produced no `JAVA WARN`/`JAVA ERROR` lines.
- **Full CI matrix and shared integration harness**: GitHub Actions now runs
  lint/format/rustdoc, workspace unit + protocol + doc tests, MSRV tests
  (Rust 1.100) and `cargo-nextest --profile ci` integration matrices on every
  push/PR. Modern Kafka jobs cover 3.9.0, 4.0.0, 4.1.0, 4.2.0, 4.3.0 and
  4.4.0 for single-node, 3-broker, SASL, TLS, ACL, Kerberos, multi-broker
  Kerberos and Java interop; legacy ZooKeeper-mode jobs cover Kafka 2.8.0,
  3.0.0, 3.3.0 and 3.6.0 via `tests/docker-compose.legacy-*.yml`. Integration
  tests use the shared `tests/common` harness for unique topic/group names,
  cleanup, hard-deadline waits and `run_with_timeout`, and
  `tests/run-all-tests.sh` mirrors the workflow locally.
- **Protocol crates 0.3.1**: path-qualified field types in the derive macro
  use their wire-level type; `Record::decode` is bounded to the declared
  record length; `RecordBatch::decode_all` decodes multi-batch records
  payloads; nullable-version transition and multi-batch golden tests.
  `FetchResponse` partition records are now `Option<Vec<RecordBatch>>` and
  the derive supports `encoded_as_bytes` on `Option<Vec<T>>` (concatenated
  payload, summed size, loop decode rejecting trailing/truncated bytes);
  every record batch in a fetch response is decoded and delivered (no silent
  truncation to the first batch). `FetchSnapshotResponse`/`ShareFetchResponse`
  and `ProduceRequest` keep their single-batch representations.
  `VersionRange::try_parse` returns a structured `ProtocolError` (and
  `VersionRange::parse` falls back to `VersionRange::All` instead of panicking
  on malformed input); malformed `#[kafka(...)]` derive attributes now produce
  compile errors instead of being silently ignored, and malformed version
  ranges or unsupported/type-mismatched default expressions are compile
  errors rather than silent `All`/zero fallbacks. Protocol, derive, codegen,
  test and example comments are in English (Q-06).
  `krb5-gss` 0.3.1 is an internal module split (public paths unchanged);
  `kafka_client` depends on `kafka-client-protocol(-core)` and `krb5-gss`
  0.3.1.

### Changed

- **Breaking (errors)**: `KafkaError::Io(String)` is now
  `Io { kind, message, source }`; `TlsError { addr, details }` is now
  `TlsError { addr, kind, message, source }`; `Protocol(String)` and
  `ProtocolError(String)`, plus `Utf8(String)` and `Base64(String)`, are
  merged into `Protocol(ProtocolFailure)` (with `InsufficientData`,
  `DataTooLarge`, `CrcMismatch`, `Utf8`, `Base64` and other causes
  represented by `ProtocolFailureKind`); `AdminError` becomes
  `BrokerError { operation, code, message }`; `BrokerErrors` becomes
  `BrokerConnErrors`; producer buffer-limit failures are
  `BufferLimitExceeded { resource, limit, requested }` instead of
  `DataTooLarge`. `Display` output for protocol/transport errors changed
  accordingly. `KafkaError` is `#[non_exhaustive]`.
- **Behavior (errors)**: retryability follows one central policy:
  `UNKNOWN_SERVER_ERROR` (`-1`) and `REBALANCE_IN_PROGRESS` are retryable,
  decode/validation/TLS/auth/config errors are terminal, and only
  framing/correlation corruption triggers the cluster layer's
  reconnect-and-retry-once path. Consumer fetches now surface terminal
  transport/protocol errors to `poll()` instead of retrying forever; SASL
  SCRAM failures keep their `SaslError` instead of being flattened into
  `AuthenticationFailed`; group/transaction coordinator lookups preserve
  broker error codes (`GroupError` / `BrokerError`). Under TLS/SASL_SSL, a
  TCP connection failure (refused/timeout/reset) is now a retryable
  `KafkaError::Io`, while only TLS handshake/certificate/configuration
  failures are the terminal `KafkaError::TlsError`.
- **Breaking (consumer group protocol)**: `PartitionAssignmentStrategy::
  CooperativeSticky` is removed; it only performed eager sticky balancing
  under a misleading protocol name. `Sticky` is eager sticky over the
  standard subscription and negotiates `sticky`; KIP-429 incremental
  rebalancing is not implemented. 0.10 and 0.11 members cannot share a group
  (0.10 used a private `user_data` assignment encoding and unversioned
  SyncGroup assignments).
- **Behavior (consumer group)**: heartbeat `NOT_COORDINATOR`/`COORDINATOR_*`
  errors now invalidate the coordinator and trigger a rejoin instead of being
  ignored; retryable Join/Sync/coordinator-discovery failures preserve the
  membership and previous assignment; heterogeneous topic subscriptions are
  assigned across the subscribing members; sticky conflicts prefer the higher
  generation. Consumer paths without a coordinator now report
  `GroupError(COORDINATOR_NOT_AVAILABLE)`.
- **Breaking (protocol 0.3.1)**: `FetchResponse` `PartitionData.records` is
  `Option<Vec<RecordBatch>>`; parsing rejects trailing/truncated batch bytes
  instead of ignoring them. Derive attributes with invalid version ranges or
  unsupported default expressions fail compilation instead of falling back
  silently.
- **Breaking (records)**: `ConsumerRecord.value`/`ProducerRecord.value` are
  `Option<Bytes>`; `ProducerRecord::new` keeps its `Bytes` value parameter
  (use `tombstone()`/`with_value()` for null/other values).
- **Breaking (client API)**: `Client::close(self)` consumes the client;
  `Client::producer`/`producer_default` and `Client::consumer`/
  `consumer_default` return `Result`; `OffsetHandle`/`GroupHandle` query
  methods return `Result`; `NewTopic` with `replica_assignments` always
  sends `num_partitions=-1`/`replication_factor=-1` regardless of the
  values passed to `NewTopic::new`.
- **Breaking (producer config)**: `acks = 0/1` is rejected while idempotence
  is enabled (the default); disable idempotence with
  `with_idempotence(false)` first. `with_acks(0/1)` no longer silently keeps
  `acks=-1`. `transactional_id` must be non-empty. `Producer::new`
  validates before querying the broker.
- **Behavior (producer)**: `retries` now counts retries after the initial
  attempt (`0` = no retry for non-idempotent producers, `1` = one retry; each
  `MESSAGE_TOO_LARGE` split half gets its own `1 + retries` budget;
  transaction control-plane RPCs keep `max(1, retries)` total attempts, as
  documented). Retryable missing-topic/stale-leader failures refresh metadata
  between attempts (bounded by the deadline) and re-resolve topic ids/leaders,
  so a send during a topic-recreate window can recover within the same call
  instead of waiting for `delivery_timeout_ms`; aggregate `MESSAGE_TOO_LARGE`
  responses split directly instead of re-sending the oversized chunk. If the
  deadline expires during retries, the last real produce error is reported
  instead of an overwriting `RequestTimeout`.
- **Breaking (consumer config)**: configurations that could panic or wedge
  the orchestrator (`max_poll_records=0`, zero `retry_backoff`, timeouts
  outside `[1ms, i32::MAX ms]`, zero fetch
  budgets, empty group id, `heartbeat_interval >= session_timeout` in group
  mode) are rejected at construction. `max_wait = 0` is accepted, and
  `auto_commit_interval` only needs to be non-zero when auto-commit is active
  in group mode; the orchestrator only starts the auto-commit timer then.
- **Behavior (cluster/connection)**: connection, cluster, SASL, transport
  and wire code no longer panic on non-test paths; dead cluster/SCRAM
  helpers are removed; metadata topic ids without names are no longer mapped
  to an empty topic name; broker address lookup uses the resolved socket
  address; a missing KDC host falls back to realm/localhost as documented.
- **Behavior (coordinator lookup)**: consumer/admin group lookups report a
  missing coordinator host/port as `GroupError(COORDINATOR_NOT_AVAILABLE)`
  (consumer previously returned `NoCoordinator`); transaction lookups return
  the structured `BrokerError` when retryable coordinator codes exhaust the
  attempt budget before the deadline (previously `RequestTimeout`; an elapsed
  deadline still yields `RequestTimeout`) and retry DNS failures as transport
  errors within the deadline (terminal TLS/auth/config/protocol errors are
  not retried). `send_offsets_to_transaction` resolves the consumer-group
  coordinator through the same transaction-bounded policy, so its broker
  errors surface as `GroupError` (with the original code), a missing
  coordinator as `GroupError(COORDINATOR_NOT_AVAILABLE)`, and exhausted
  retryable codes as the structured `GroupError` rather than `RequestTimeout`
  / `NoCoordinator`. Malformed bootstrap strings and port 0 now fail with
  `InvalidConfiguration` (previously `Io`/accepted); DNS lookup failures are
  normalized to a retryable transport `Io(AddrNotAvailable)` with the
  resolver error preserved as `source` (so `is_retryable()` agrees with the
  transaction retry policy).
- **Docs/comments (Q-06)**: remaining source, protocol-crate, test and
  example comments are in English.

### Fixed

- Stale topic-id recovery after a topic is deleted and recreated with the same
  name (new topic UUID):
  - `tests/fault_injection.rs` now covers the full matrix: a group consumer's
    `subscribe()` no longer fails with `UNKNOWN_TOPIC_ID` during OffsetFetch
    (metadata is refreshed and the request rebuilt with the new id, bounded to
    two stale retries with a short backoff); broker error codes are evaluated
    before topic-name resolution, so a missing name/id during the recreate
    window still yields a retryable `GroupError` instead of a terminal protocol
    error;
  - an active direct consumer whose broker-side fetch session still referenced
    the old topic id now drops the incremental session, force-refreshes
    metadata and sends a full request with the new id (previously it looped
    forever on `Incremental partitions=0` with `UNKNOWN_TOPIC_ID`).
    `UNKNOWN_TOPIC_OR_PARTITION` instead uses a debounced refresh and retries
    normally, escalating to a session reset only when the topic id or leader
    changed; unresolvable fetch entries are counted per broker and reported
    as structured errors after two recovery attempts;
  - a producer retries with topic ids re-resolved from current metadata and
    refreshes metadata between attempts (including `PartitionNotFound`/
    `TopicNotFound` while a recreated topic is still appearing), so a single
    `send()` self-heals within the delivery deadline instead of waiting for
    the metadata TTL (sequence/idempotence/transaction and deadline semantics
    unchanged);
  - offset commits rebuild their topic ids from current metadata per attempt
    and retry stale-topic responses after a bounded refresh, while preserving
    other coordinator/retryable error handling and final error codes; the
    committed position is submitted to the recreated topic's new id.
- Consumer group coordinators are resolved asynchronously (the consumer
  previously used blocking `to_socket_addrs`), through one shared
  implementation used by consumer, admin and transaction producers.
- `From<io::Error>` and TLS/transport error paths no longer lose the original
  `io::ErrorKind` or inner source; error chains are traversable via
  `std::error::Error::source()`.
- Metadata cache no longer reports an empty topic name for a name-less topic
  id; `get_broker_by_address` works with hostname-advertised brokers.
- SCRAM primitives return `SaslError::MechanismNotSupported` for non-SCRAM
  mechanisms instead of panicking.
- Test robustness: the transactional failure test in
  `tests/producer_accumulator.rs` uses a delivery timeout that tolerates
  first-time transaction-coordinator creation on a fresh broker.
- Kerberos KDC interop: `krb5-gss` now encodes and decodes `EncKdcRepPart`
  `TicketFlags` as the RFC 4120 BIT STRING used by real KDCs (MIT krb5,
  SunJGSS), while still accepting the legacy INTEGER form.
- Consumer legacy broker interop: `OffsetFetch` requests for negotiated
  versions below v8 now populate the flat `group_id` field (previously empty,
  which broke offset fetches on Kafka 2.x/3.x legacy brokers).
- Transactional producer: `commit_transaction`/`abort_transaction` on an
  empty transaction (no `AddPartitionsToTxn`/`AddOffsetsToTxn` reached the
  broker) now finish locally instead of sending `EndTxn` while the
  coordinator is still in the `Empty` state, which returned
  `INVALID_TXN_STATE` (code 48) on Kafka 3.9+.
- CI environment: legacy ZooKeeper matrices set
  `KAFKA_OPTS=-XX:-UseContainerSupport` on Confluent Platform 7.3.0
  ZooKeeper/Kafka containers so Azul Zulu 11.0.16 does not crash with a
  cgroup v2 NPE while initializing platform MBeans.
- Tests: topic-config alteration assertions on KRaft 4.2 poll
  `describe_configs` until the config propagates instead of racing the
  metadata cache; the admin config race seen in CI is fixed.

## [0.10.0] - 2026-12-18

Architecture and semantics overhaul for the P2 items of the 2026-12-17
review (D-01, D-02, D-04, D-06 groundwork, P-04, P-05, Q-01 producer/consumer
split, Q-05). Intentional breaking changes below (pre-1.0 semver).

### Added

- **Producer accumulator (D-01)**: `ProducerConfig` gains `compression`
  (`CompressionType`, default `None`), `buffer_memory` (32 MiB),
  `buffer_records` (100k), `max_in_flight_requests` (5) and
  `command_queue_capacity` (1024), with `with_compression`,
  `with_buffer_memory`, `with_buffer_records`, `with_max_in_flight` and
  `with_command_queue_capacity`. Buffer space is bounded and applies
  backpressure; the command channel is bounded. All partitions ready for a
  broker are merged into one `ProduceRequest` with per-partition batches and
  real compression (gzip/Snappy xerial/LZ4 frame/Zstd). Producer code is split
  into `config`/`accumulator`/`broker`/`retry`/`txn`/`mod`.
- **Consumer fetch sessions and isolation (D-02)**:
  `IsolationLevel::{ReadUncommitted, ReadCommitted}` (re-exported at crate
  root), `ConsumerConfig::{isolation_level, max_poll_interval,
  enable_fetch_sessions}` with `with_isolation_level` / `with_read_committed`
  / `with_max_poll_interval` / `with_fetch_sessions`. KIP-227 incremental
  fetch sessions, `READ_COMMITTED` aborted-transaction filtering via control
  batches, `Consumer::seek_and_wait`, and `ConsumerConfig`-driven ListOffsets
  isolation / OffsetFetch `require_stable`. `src/consumer/reactor.rs` is
  replaced by focused modules (orchestrator, fetcher, fetch_session,
  fetch_state, read_committed, positions, delivery, epochs, poll_state,
  backoff, group_rpc).
- **Admin observability (D-04)**: `GroupOffsets` (`Deref` to
  `[GroupOffset]`, plus per-partition `GroupOffsetError`), `GroupList`
  (`groups` + `errors`), `OffsetCommitResult`, `AdminBrokerError`,
  `AdminGroupDescription::error_message`, `DeleteRecordsResult::error_message`.
  `fetch_group_offsets` and `list_groups` now return these wrappers.
- **Cluster (D-06 groundwork)**: single-flight broker reconnects with
  exponential backoff, non-blocking DNS (`tokio::net::lookup_host`) shared by
  the broker pool and metadata cache, `ClusterClient::send_to_broker_once`
  (no replay on protocol/correlation errors) and `ClusterClient::api_version`.
- **Protocol (P-04/P-05)**: `Message::protocol_default()` (derive-generated
  from `#[kafka(default = ...)]`); Kafka-4.4-validated golden tests for
  nullable/tagged fields and all compression codecs. Protocol crates bumped
  to 0.3.0.
- **Tests/CI**: `tests/producer_accumulator.rs` (11 integration tests) and
  `tests/consumer_semantics.rs` (3 integration tests); CI lint/unit/MSRV now
  run on the whole workspace, `cargo doc -D warnings` is checked, and the
  new tests are part of the single-node integration job.

### Changed

- **Breaking (producer)**: adding public fields to `ProducerConfig` breaks
  exhaustive struct literals; use `ProducerConfig::new()`/setters. The
  default `linger_ms` timer starts after `linger_ms` (previously tokio's
  `interval` fired immediately). `delivery_timeout_ms` is clamped to
  [1, 7 days] and counts from enqueue (buffer/leader/in-flight waits
  included). `send_batch` fails with `DataTooLarge` if one call exceeds the
  entire buffer budget; `send_batch` also flushes itself when `batch_size` is
  reached. `flush()`/`commit_transaction()`/`close()` report the first
  failure of any record enqueued before the barrier, including failures
  already observed before the call.
- **Breaking (producer)**: `send_direct` is now a true single-request,
  no-retry direct send (still ordered with buffered records and idempotent
  when enabled). Ambiguous failures (timeout/lost response) no longer roll
  back and reuse sequence numbers: for idempotent producers the identity
  generation is bumped and the producer re-initialises before further
  sends; for transactional producers the transaction becomes failed and must
  be aborted. Fatal identity errors (`UNKNOWN_PRODUCER_ID`,
  `PRODUCER_FENCED`, `INVALID_PRODUCER_EPOCH`, `OUT_OF_ORDER_SEQUENCE_NUMBER`)
  force re-initialisation instead of continuing with the old PID.
- **Breaking (producer transactions)**: while `commit_transaction()` or
  `abort_transaction()` is in flight, `send`/`send_batch`/`send_direct` and
  `begin_transaction` return `InvalidTransactionState`; commit fails and
  stays abortable if any transaction record failed.
- **Breaking (consumer)**: new public `ConsumerConfig` fields (struct
  literals); `poll()` returns records through pull-based delivery and never
  exceeds `max_poll_records` (it used to merge queued batches); `poll()`
  now returns `RebalanceRequired` once when `max.poll.interval` is exceeded
  and rejoins on the next poll, and returns `NoOffsetStored` for
  `auto.offset.reset=none` instead of blocking forever; `subscribe`/`assign`
  return offset-initialisation errors; `try_poll` is non-blocking (bounded
  by a 20 ms facade fallback) and `poll_timeout` enforces its timeout at the
  facade; `ConsumerStream::recv` retries recoverable errors and only ends
  on terminal errors/closed consumer; rebalance commits honour
  `auto_commit=false`; negative seek offsets are rejected; cancelled poll
  futures no longer lose records or advance committed positions; backward
  seek overwrites the delivered position. `Consumer::close` waits for final
  commit/leave/session close/background tasks.
- **Breaking (admin)**: `fetch_group_offsets -> Result<GroupOffsets>`;
  `GroupOffset.log_end_offset/lag: Option<i64>` (lag is `None` when the log
  end offset is unknown or no offset is committed);
  `commit_offsets`/`reset_group_offsets -> Result<Vec<OffsetCommitResult>>`;
  `list_groups -> Result<GroupList>`; `get_broker_config ->
  Result<Option<usize>>`; `describe_topics`/`describe_groups` entries carry
  `error_code`; coordinator lookup failures surface as `GroupError` with the
  original code. ACL/AlterConfigs are controller-preferred, and all
  mutations are sent at most once (no transport/protocol replay).
- **Breaking (protocol crates 0.3.0)**: `impl Message for Option<T>` is now
  a length-prefixed nullable envelope (previous `Some` had no prefix);
  derive-generated tagged fields use the field's own wire format, protocol
  defaults, ascending tag order, and flexible decode restores known tags;
  nullable struct fields use the Kafka flexible marker
  (`0xFF`/`-1` null, `0x01` present); non-`Option` `encoded_as_bytes` fields
  (`FetchSnapshotResponse.unaligned_records`) now include the Kafka length
  prefix. `RecordBatch::with_compression` now encodes compressed batches and
  Snappy uses Kafka-compatible xerial framing (decode also accepts raw
  Snappy). Unknown codec bits and trailing bytes inside a batch are
  rejected; declarations of non-minimal DER etc. are unchanged.
- **Behavior (cluster)**: concurrent requests to an unhealthy broker share
  one reconnect attempt; after a failed attempt the broker is skipped for an
  exponential backoff window and callers receive the last error immediately;
  metadata/broker hostnames resolve asynchronously.

### Fixed

- Producer sequence safety: `DUPLICATE_SEQUENCE_NUMBER` is only treated as
  success for the same pending chunk; `MESSAGE_TOO_LARGE` splitting sends
  left-then-right serially and only rolls back to the root base when nothing
  was accepted; aggregated-request deadlines use the per-partition maximum
  and failures are attributed per partition; `send_direct` refreshes
  metadata on leader errors; extreme timestamps and huge timeouts no longer
  panic.
- Producer cross-broker/lost-failure handling: pending admissions expire,
  acks=0 paths are deadline-bounded, control RPCs are deadline-bounded, and
  failures observed before `flush`/`commit` are reported.
- Consumer: cancelled poll data loss; backward-seek commit skip; KIP-227
  session epoch/known state now commits only on success and never pipelines
  two requests per broker; incremental `assign` keeps buffered records;
  `leave()`/`unsubscribe()` stop group heartbeats and do not auto-rejoin;
  terminal fetch errors surface; empty/control batches and malformed headers
  advance or reject safely; cross-poll fairness; `auto_commit=false`
  respected on rebalance.
- Consumer fetcher now sends Kafka protocol defaults for `FetchPartition`
  (`high_watermark = i64::MAX`) and `ReplicaState` (`-1/-1`); the previous
  Rust all-zero defaults were exposed as follower fetches once tagged
  defaults were encoded.
- Admin: no fallback replay of controller mutations; `NOT_CONTROLLER` retry
  only when every response item is `NOT_CONTROLLER`; `fetch_group_offsets`
  no longer fabricates `unknown-<uuid>` or swallows partition errors; v10
  unknown commit topics are reported locally instead of being sent as nil
  UUIDs; `describe_groups` isolates per-group coordinator failures;
  `delete_records` keeps completed results; `get_broker_config` no longer
  reports `Ok(None)` on partial broker failure.
- Protocol: tagged `Option` double-wrapping; tagged default value gating
  (`ApiVersionsResponse.finalized_features_epoch`, FetchRequest
  `high_watermark`, `ReplicaState`); non-Option `encoded_as_bytes`; codegen
  `nullable_versions` for referenced structs; `RecordBatch::encode` rejects
  invalid codec bits and no longer emits half-written frames on error.
- Docs/CI: `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace` is
  green and enforced in CI; krb5-gss and protocol rustdoc links fixed;
  workspace-wide clippy/unit/MSRV checks.

### Not in this release (tracked for the next iteration)

- D-03: standard `ConsumerProtocolSubscription` (previous assignment is
  still carried in `user_data`) and a real cooperative-sticky rebalance.
- D-02 remainder: tombstone as `Option<Bytes>` on `ConsumerRecord`.
- D-05/D-07: layered error model and remaining API consistency changes
  (`Client::close` consuming self, fallible producer construction, offset
  handles); coordinator lookup/DNS convergence (D-06 remainder).
- Q-items: splitting `admin.rs`/`gss.rs`/`crypto.rs`, remaining dead code
  and unwraps, comment language unification, broader fault-injection tests.
- Producer/consumer event loops still perform a bounded set of control RPCs
  inline (documented); the protocol layer decodes one `RecordBatch` per
  fetch partition response (consumer compensates by advancing one batch per
  round trip).

## [0.9.0] - 2026-12-17

Remaining P1 items from the 2026-12-17 review. This release contains
intentional breaking changes (pre-1.0 semver).

### Added

- **SCRAM channel binding** (R-10): `SCRAM-SHA-256-PLUS` and
  `SCRAM-SHA-512-PLUS` with RFC 5929 `tls-server-end-point` channel binding.
  New `SaslMechanismType::{ScramSha256Plus, ScramSha512Plus}` and
  `SaslCredentials::{scram_sha256_plus, scram_sha512_plus}`; the TLS
  transport derives the binding from the peer certificate (signature-hash
  aware, SHA-256 fallback). `-PLUS` is rejected without a TLS connection.
  Kafka's stock broker only implements `SCRAM-SHA-256/512`, so `-PLUS` only
  works with brokers/proxies that advertise it.
- **`RecordDelivery`** (C-11): `Producer::send_batch` now returns one
  delivery handle per buffered record. `RecordDelivery` is a `Future`
  yielding `Result<RecordMetadata>` (also available as
  `await_metadata()`); failed flushes, missing leaders, transaction aborts
  and oversized records now surface as per-record errors instead of a
  warning log. Insertion is atomic: on `Err` nothing is buffered.
- `ClientConfig::allow_plaintext_sasl` field and
  `ClientBuilder::allow_plaintext_sasl()` /
  `ClientConfig::with_plaintext_sasl_allowed()` opt-in methods.
- `ClientConfig::validate()` — configuration validation before any network
  I/O (also used by `Client::connect`).

### Changed

- **Breaking (security)**: SASL/PLAIN over a non-TLS transport is now
  rejected by default, both in `ClientConfig::validate` and in the
  low-level connection `Builder`. Opt in with `allow_plaintext_sasl`; the
  opt-in logs a warning. SCRAM and GSSAPI over plaintext are unaffected.
- **Breaking (security)**: incomplete mTLS configuration (only
  `client_cert_path` or only `client_key_path`) is now an error instead of
  silently falling back to no client authentication. An empty TLS `domain`
  is rejected, and CA/client cert/key read errors name the offending path.
- **Breaking**: `Producer::send_batch` returns
  `Result<Vec<RecordDelivery>>` instead of `Result<usize>`.
  `flush()`/`commit_transaction()`/`close()` now return an error when at
  least one buffered record failed (previously a fully failed flush could
  report success).
- **Behavior (Kerberos/GSS)**: per-message `SND_SEQ` is enforced for WRAP
  and MIC tokens (shared receive direction). Replayed, out-of-order or
  exhausted sequence numbers are rejected; `NativeGssContext::verify_mic_token`
  now takes `&mut self` and advances the receive sequence.
- **Behavior (Kerberos/ASN.1)**: DER length and INTEGER decoding is strict
  (indefinite length, non-minimal encodings, over-wide length fields and
  truncation are rejected with `KerberosError::Asn1`).
- Dependency/version: `krb5-gss` is now 0.3.0 (redacted `Debug` for
  credential/key types, `zeroize` on drop, stricter error variants).

### Fixed

- **CI**: the Kerberos multi-broker job no longer globs
  `target/<triple>/debug/deps/kerberos_multi-*` for the musl test binary.
  Recent Cargo versions place test executables under
  `target/<triple>/debug/build/<pkg>/<hash>/out/`, which made the glob fail.
  `scripts/build-test-binary.sh` (shared by CI and `tests/run-all-tests.sh`)
  now asks Cargo for the exact path via `--message-format=json`.
- **R-01 residual**: ASN.1 length parsing in `krb5-gss` (`read_len`,
  `take_tlv`, `decode_int`, `unwrap_gss_token`) no longer panics or wraps
  on malformed KDC/GSS tokens; all `1 + length` arithmetic is checked.
- **R-03**: GSS SND_SEQ replay/ordering validation (WRAP and MIC) with
  checked overflow; WRAP negotiation payloads shorter than 4 bytes no
  longer panic.
- **R-07**: credential and key types no longer leak secrets through
  `Debug`; `SaslCredentials`, SCRAM state (`password`, salted password,
  AuthMessage, derived keys/proofs), `KeytabEntry`, `EncryptionKey`,
  `AcquiredTicket` and context session keys are zeroized on drop (best
  effort).
- **R-08**: native root-certificate load failures are surfaced when the
  trust store ends up empty; mTLS half-configuration and file errors are
  actionable.
- **C-11**: pending/delivery channels are structurally paired with their
  records; `send()` and `send_batch()` can no longer misalign on the same
  partition, and batch failures are observable.

## [0.8.1] - 2026-12-17

### Fixed

- **Transactions / EOS**: flush buffered records before `commit_transaction`;
  discard them (and fail pending senders) on `abort_transaction`; set the
  `TRANSACTIONAL` batch attribute bit; send `AddOffsetsToTxn` before
  `TxnOffsetCommit`; reset per-partition sequences when KIP-890 `EndTxn`
  returns a new producer epoch.
- **`acks=0`**: writes are now fire-and-forget (no response is awaited) and
  return `offset = -1`; previously every send waited for the full request
  timeout.
- **Producer retries**: transport errors (`Io`, `ConnectionClosed`,
  `RequestTimeout`, correlation mismatches) are retried like retriable broker
  codes instead of failing the record immediately.
- **Consumer offset commits**: auto-commit and close-time commit now use the
  position of records actually delivered to the caller, never the prefetch
  position; `close()` waits for the final commit. `enable_at_least_once` is a
  deprecated no-op (behavior is now always delivered-position based).
- **Consumer recovery**: a fetch retry timer recovers from missing
  leaders/offsets and late-created topics (no more `poll()` hanging forever);
  failed fetches back off instead of spinning; `seek()`/rebalance discard
  in-flight responses from the previous generation; batches are filtered
  against the requested fetch offset to avoid mid-batch replays.
- **Consumer groups**: rebalances keep `member_id`/generation (no ghost
  members); fatal group errors trigger an automatic rejoin.
- **Producer batches**: per-record reply channels are aligned 1:1 with records
  when `send()` and `send_batch()` target the same partition; `linger = 0` no
  longer panics the producer task.
- **MSRV/CI/docs**: CI MSRV check and README now target Rust 1.100; README
  version/example snippets updated.

- **Protocol decoding**: all scalar reads and compact/unsigned varints are
  bounds-checked; short headers, truncated tagged fields and malformed
  varints return errors instead of panicking. Record batches validate CRC
  before decompression, cap decompressed size, and no longer allocate from an
  untrusted record count.
- **Protocol correctness**: tagged fields use the Kafka raw-length prefix,
  `default = ...` attributes are parsed for all literal forms, and legacy
  nullable strings use their INT16 length (no more `Some("")` / byte drift).
- **Kerberos / GSS**: keys are validated against their enctype before AES use
  (wrong keytab entries no longer panic), KDC replies must match the request
  nonce and service principal, the TGS checksum is truncated by MAC length,
  and GSS_WRAP validates EC against the etype MAC using constant-time
  comparison.
- **KDC / SCRAM / TLS**: the built-in KDC transport applies a configurable
  per-step timeout (default 10s); SCRAM rejects excessive iteration counts,
  salt and nonce sizes; TLS reports native certificate loading errors and
  fails fast when no roots are available.

## [0.8.0] - 2026-08-09

> Additive release: no existing API changed or was removed. The version bump to
> `0.8.0` reflects the new public dependency commitment noted below.
>
> **The raw-frame APIs added here are experimental** (`build_framed`,
> `build_sequential`, `send_raw_frame`, `pub mod wire`). They are expected to
> evolve as proxy/relay use cases become clearer, and may change in a future
> minor release. The stable `Client` / `Producer` / `Consumer` APIs are
> unaffected.
>
> **One caveat for downstream crates defining custom messages.** The
> `#[derive(KafkaMessage)]` macro expands paths rooted at
> `kafka_client_protocol_core` (and `bytes`), so a crate that derives its own
> `Request`/`Response` types must list `kafka-client-protocol-core` in its
> `[dependencies]`. This is the standard serde-style arrangement. Crates that
> only *use* the built-in message types (via `kafka_client::protocol`) need no
> extra dependencies. See the "Custom `Request`/`Response` types" entry below.

### Added

- **Layered public API for raw frame access.** All four layers of the crate are
  now public, so you can drop down exactly as far as a use case requires:
  `Client` (L4) → `connection` (L3) → `wire` (L2) → `transport` (L1). See the
  crate-level docs for the layering diagram and escape hatches.
- **`connection::Builder::build_framed()`** — returns
  `(KafkaFramed, NegotiatedVersions)`: an authenticated, length-prefixed frame
  stream with no reactor. Intended for proxy/gateway use cases doing 1:1 frame
  relay. Because there is no reactor, downstream correlation IDs pass through
  untouched. The stream can be `.split()` into independent read/write halves
  for full-duplex forwarding. See `examples/framed_relay.rs`.
- **`connection::Builder::build_sequential()`** — authenticated connection
  stopped at the one-request-at-a-time stage, before a reactor is spawned.
  Upgrade later via `SequentialConnection::into_pipeline()`.
- **`connection::ConnectionHandle::send_raw_frame(Bytes) -> Result<Bytes>`** —
  send a pre-encoded request frame over an existing pooled connection and get
  the undecoded response back. Note that the caller owns correlation-ID
  uniqueness; prefer `build_framed()` when relaying IDs you do not control.
- **`wire::KafkaFramed`** — a crate-owned wrapper around
  `tokio_util::codec::Framed<NetworkStream, KafkaCodec>`, so the public type
  stays stable even if the underlying codec evolves. It is a **transport
  primitive only**: it sends and receives whole frames, doing nothing more than
  adding/removing the 4-byte length prefix. It performs **no** correlation-ID
  bookkeeping and **no** header encoding — payloads are passed through verbatim
  (suitable for frame relay). Its methods are strictly one-frame-at-a-time and
  serial, with **no** built-in timeouts (apply one at the calling layer). The
  API surface is:
  - `send_frame(Bytes) -> Result<()>` — write one frame verbatim (the codec
    prepends the length prefix) and flush; returns without waiting for any
    response.
  - `recv_frame() -> Result<Bytes>` — read the next frame (length prefix
    stripped) and return its complete payload, still carrying the full response
    header. Blocks indefinitely waiting for the next frame.
  - `into_inner() -> Framed<...>` — the escape hatch that reaches the raw
    `Framed` for `.split()`-based full-duplex relaying.
  - `max_frame_size() -> usize` — the codec's maximum accepted frame size.
  For typed or structured request/response on a multiplexed connection, use
  `ConnectionHandle` instead (see `send_request`, `send_request_frame`,
  `send_raw_frame` below). `build_framed()` and
  `SequentialConnection::into_framed()` return this type.
- **`pub mod wire`** exposing `KafkaCodec`, `KafkaFrame`, `KafkaFramed` and the
  new `DEFAULT_MAX_FRAME_SIZE` constant and `KafkaCodec::max_frame_size()`
  accessor.
- **`connection::Builder::with_max_frame_size()`** — the codec's 100 MiB limit
  is now configurable, for relaying large record batches.
- `tokio_util` is re-exported at the crate root so downstream crates can name
  the `Framed` types produced by `KafkaFramed::into_inner()` without declaring
  their own dependency.
- **Custom `Request`/`Response` types for `send_request`.** A downstream crate
  can now define its own messages via `#[derive(KafkaMessage)]` (and implement
  the public `Request`/`Response` traits manually if needed); the derived types
  satisfy the exact `Req: Request` / `Resp: Response` bounds that
  `send_request` requires, so a user-authored request can be sent with the same
  typed path as a built-in one.
  - `#[derive(KafkaMessage)]` expands to paths rooted at
    `kafka_client_protocol_core` (and `bytes`), both of which the downstream
    crate must list in its `[dependencies]`. `kafka-client-protocol` re-exports
    the derive and the `Request`/`Response`/`Message` traits from core, but the
    generated code references core by its crate name directly, so core must be a
    direct dependency of any crate that *derives* custom messages (this mirrors
    the well-known `serde`/`serde_derive` arrangement).

### Fixed

- **`ConnectionHandle` raw sends no longer hang forever on a lost response.**
  The new `send_raw_frame` applies the same `request_timeout` as
  `send_request`, rather than awaiting the oneshot channel unbounded.

### Internal

- `Builder::build()` now routes through a single private `establish()` pipeline
  shared by `build_sequential()` and `build_framed()`, so every entry point
  performs an identical TCP → TLS → ApiVersions → SASL sequence.
- `Builder` now uses `transport::TransportConnector::connect()` instead of
  hand-rolling TCP/TLS setup, while preserving the documented
  `KafkaError::Io` vs `KafkaError::TlsError` distinction.
- The reactor routes pending responses by correlation ID using a named,
  tested `request_correlation_id()` helper, documenting why request headers read
  bytes `[4..8]` while response headers read `[0..4]`. The `wire` layer's
  `send_raw_frame` performs no such extraction — it forwards pre-encoded bytes
  untouched.

### Note on public dependencies

`build_framed()` returns `wire::KafkaFramed`, a crate-owned wrapper that holds
a `tokio_util::codec::Framed` internally. The `KafkaFramed` method surface
(`send_frame`, `recv_frame`, `max_frame_size`) does not name
`tokio-util`, but the `into_inner()` escape hatch returns a raw `Framed`, so
`tokio-util 0.7` is still part of this crate's public API. A future
`tokio-util 0.8` will therefore be a breaking change for `kafka_client`. This
is a deliberate trade-off: reaching the raw `Framed` is what allows `.split()`
and `Sink`/`Stream` composition, which proxy use cases require, while the
wrapper itself keeps our main type name stable.

### Protocol crate patch bumps

Three protocol crates gained **additive** public API in this release and were
bumped by one patch version (no existing API changed or removed):

- **`kafka-client-protocol-core` 0.2.2 → 0.2.3** — adds `pub use bytes`, so the
  crate (and `#[derive(KafkaMessage)]` expansion) re-exports the `bytes` types
  it relies on, letting downstream crates derive custom messages without
  naming `bytes` paths directly.
- **`kafka-client-protocol` 0.2.2 → 0.2.3** — adds a re-export of the
  structured header types (`RequestHeader`, `ResponseHeader`, `TaggedField`,
  …) used by `ConnectionHandle::send_request_frame`.
- **`kafka-client-protocol-derive` 0.2.1 → 0.2.2** — the macro's generated code
  now roots its paths at `kafka_client_protocol_core` (and `bytes`) instead of
  the bare `::bytes`, so expansion works for downstream crates that list core as
  a direct dependency.

`kafka_client` 0.8.0's dependency constraints are updated accordingly
(`kafka-client-protocol = "0.2.3"`, `kafka-client-protocol-core = "0.2.3"`,
`kafka-client-protocol-derive = "0.2.2"`).

## [0.7.0] - 2026-08-07

> **Version note:** `kafka_client` bumped to `0.7.0` and `krb5-gss` bumped to `0.2.0`
> because this release removes the public `with_strict_aprep` APIs (a breaking change).

### Breaking

- **`krb5-gss`: GSSAPI mutual authentication is now always strict.**
  Removed `GssClient::with_strict_aprep` and `NativeGssContext::with_strict_aprep`
  (and the `strict` parameter of the internal `verify_ap_rep_token`). GSSAPI mutual
  auth is protocol-mandated (the client sends `GSS_C_MUTUAL_FLAG`), so a missing or
  unverifiable AP-REP now always aborts the handshake instead of degrading to a
  warning. This closes the intermediate-attacker path where a non-verifying acceptor
  could be accepted. If you relied on non-strict mode to talk to a non-standard
  acceptor, you must ensure it returns a valid AP-REP.

### Fixed

- **`krb5-gss`: correctly parse RFC 4120 `EncAPRepPart ::= [APPLICATION 27] SEQUENCE`**
  instead of skipping a hard-coded 2-byte offset. The AP-REP enc-part plaintext from
  Java Kafka brokers (SunJGSS) begins with `[APPLICATION 27]` (tag `0x7b`); the decoder
  now genuinely unwraps that application tag rather than blindly jumping 2 bytes.

## [0.6.1] - 2026-08-05

> `kafka-client-protocol` and `kafka-client-protocol-core` are bumped to
> 0.2.2 for this release (adds `RecordBatch::is_control_batch`).

### Fixed

- `AdminClient::create_topics` with `with_replica_assignments` now assigns
  real partition indexes (`0..N-1`) instead of `-1`, making manual replica
  assignments work.
- `send_to_any_broker` no longer aborts on the first broker that fails to
  connect; it records the error and keeps trying the remaining brokers.
- Reconnects (unhealthy broker, force-close, new connection) now reuse the
  broker hostname advertised in metadata, keeping the Kerberos service
  principal (`krb/hostname`) stable across reconnects.
- Brokers that disappear from the metadata response are pruned from the
  broker pool instead of accumulating stale entries forever.
- Every broker request now has a timeout (default 60s, configurable via
  `ClientBuilder::with_request_timeout`); requests that receive no response
  return `KafkaError::RequestTimeout` instead of hanging forever.
- A response frame shorter than 4 bytes no longer panics the connection
  reactor; the connection is closed with a protocol error instead.
- `AdminClient::list_groups` queries brokers in parallel and logs a warning
  when the result is incomplete due to broker failures.
- `AdminClient::describe_groups` resolves coordinators and describes groups
  in parallel instead of one serial round-trip per group.
- `AdminClient::fetch_group_offsets` propagates the broker-reported group
  error code via `KafkaError::GroupError` instead of collapsing it to
  `NoCoordinator`.
- Group-mode `Consumer::subscribe` no longer blocks forever when the
  coordinator never assigns partitions; it times out after
  `rebalance_timeout + session_timeout` and returns `RequestTimeout` while
  the join keeps retrying in the background.
- Consumer now skips control batches (transaction abort/commit markers)
  instead of surfacing them as empty records; the fetch position still
  advances past the markers.
- Consumer group rebalancing:
  - New `PartitionAssignmentStrategy::Sticky` — a real sticky assignor that
    balances partitions while minimizing movement; each member carries its
    previous assignment in the subscription `user_data` so the leader can
    preserve ownership across rebalances.
  - `CooperativeSticky` now uses the same sticky balancing (still on the
    classic JoinGroup/SyncGroup protocol; the incremental KIP-429 phases are
    not implemented).
  - Rebalance race handling: fetch results for partitions reassigned away
    are ignored, offset commits only cover currently assigned partitions,
    and stale cursors/offsets are pruned when a new assignment arrives.
- Idempotent producer: a failed batch rolls the partition sequence number
  back so subsequent sends reuse it (deduplicated by the broker), instead of
  leaving a permanent sequence gap.
- Transactional producer: after an *aborted* transaction the per-partition
  sequence numbers are restored to the transaction-start snapshot, mirroring
  the broker's rollback; previously the next transaction failed with
  `OUT_OF_ORDER_SEQUENCE_NUMBER`. `AddPartitionsToTxn` also recovers from
  fenced producer errors by re-initializing the producer id (epoch bump),
  and `EndTxn` adopts the producer id/epoch returned by v5+ brokers
  (KIP-890).
- `MESSAGE_TOO_LARGE` batches are now split repeatedly (not just once) until
  each record is sent individually.
- SASL PLAIN now sends the authorisation identity (`authzid`, settable via
  `SaslCredentials::with_authzid`) per RFC 4616 instead of always sending an
  empty one.
- Kerberos GSSAPI handshakes now verify the broker's AP-REP (mutual
  authentication) against real Kafka brokers: the SunJGSS enc-part layout
  (2-byte `0x7b 0x24` prefix before the `EncAPRepPart` DER) is accepted, and
  both key usages 12 (SunJGSS) and 15 (RFC 4120) are tried. Strict AP-REP
  verification is enabled on the Kafka connection path.
- Kerberos multi-broker: each broker connection now resolves and remembers
  its own advertised hostname and authenticates with its own
  `kafka/<host>` service principal, instead of a global
  `with_broker_hostname` value baked into the shared credentials (which
  allowed only one broker in a multi-broker cluster to authenticate).
- Hash-key partitioning now matches Java clients: `(murmur2 & 0x7fffffff) %
  partitions` instead of `abs(murmur2) % partitions`, so mixed Java/Rust
  producers agree on partition placement.

### Added

- `ClientBuilder::with_request_timeout` / `ClientConfig::request_timeout`.
- `SaslCredentials::with_authzid`.
- `AdminGroup::state` is now populated from `ListGroupsResponse` when the
  broker reports it.
- **Idempotent producer is now enabled by default** (`acks=-1`, effectively
  unbounded retries bounded by the delivery timeout), like modern Kafka
  clients. Disable with `ProducerConfig::with_idempotence(false)` when
  `acks=0/1` or pre-0.11 brokers are needed.
- **Transactional producer (Kafka EOS / KIP-98)**: `ProducerConfig::
  with_transactional_id` plus `Producer::init_transactions`,
  `begin_transaction`, `commit_transaction`, `abort_transaction`, and
  `send_offsets_to_transaction` (TxnOffsetCommit, the consume-process-produce
  bridge). The client lazily registers partitions with the transaction
  coordinator (`AddPartitionsToTxn`), produces with the transactional id and
  PID/epoch, and recovers from fatal transaction errors by re-initializing
  the producer id (epoch bump).
- `Consumer::group().generation()` / `member_id()` expose the group
  generation and member id needed for transactional offset commits.
- New errors: `KafkaError::TransactionError`, `KafkaError::
  InvalidTransactionState`.
- Admin coverage:
  - ACLs: `create_acls` / `describe_acls` / `delete_acls` with typed
    `AclBinding` / `AclBindingFilter` (`AclResourceType`, `AclOperation`,
    `AclPermissionType`, `AclPatternType`).
  - Configuration: `alter_configs` / `alter_topic_configs` /
    `describe_configs`; `KafkaError::AdminError` for broker-reported errors.
  - `delete_records` (routed to partition leaders) and
    `reset_group_offsets`.
- `AdminClient::create_topics` / `delete_topics` are now routed to the
  controller and retry (with a metadata refresh) when the broker replies
  `NOT_CONTROLLER`, instead of failing on a random non-controller broker.
- `AdminClient::commit_offsets` refreshes metadata when the topic id is
  missing from the cache and retries on `UNKNOWN_TOPIC_ID` (a just-created
  topic may briefly lag the local metadata); the ACL integration test retries
  `describe_acls` to absorb KRaft ACL propagation.
- Integration tests for transactions (`tests/transactions.rs`); the
  `producer_acks` tests now explicitly disable idempotence for `acks=0/1`.
- **Expanded test coverage**:
  - Unit tests: wire frame codec (framing, negative/oversized lengths),
    producer config defaults and record batch building, consumer config
    defaults, negotiated versions, transport security protocol flags,
    `ClientConfig` defaults, error display.
  - Integration tests: `tests/admin.rs` (topic/cluster/broker-config admin,
    group lifecycle with commit/fetch/delete), `tests/producer_api.rs`
    (`send_batch`/`send_direct`/`flush`/`close`), `tests/consumer_api.rs`
    (direct assign, seek, `max_poll_records`, `try_poll`/`poll_timeout`).
    The ACL test lives in its own `tests/acl.rs` against a dedicated
    authorizer-enabled cluster (`tests/docker-compose.acl.yml`, port 9098)
    and skips gracefully on clusters without an authorizer
    (`SECURITY_DISABLED`); `tests/run-all-tests.sh` starts/stops it.
  - `tests/run-all-tests.sh` now includes `admin`, `producer_api`,
    `consumer_api` and `transactions`.
  - New Kerberos multi-broker integration test (`tests/kerberos_multi.rs` +
    `tests/docker-compose.kerberos-multi.yml`): three brokers each advertise
    a distinct hostname with its own `kafka/<host>` service principal; the
    client intentionally sets a global `with_broker_hostname` and must still
    authenticate to all brokers via their per-broker advertised host. The
    test binary is statically compiled on the host (musl target) and run
    inside a compose `test-runner` container on the cluster network, so the
    broker hostnames resolve via container DNS without touching `/etc/hosts`.

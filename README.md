# kafka_client

A pure Rust Kafka client library built on Tokio async runtime. Supports SASL authentication (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, GSSAPI/Kerberos) and TLS encryption.

[![Crates.io](https://img.shields.io/crates/v/kafka_client.svg)](https://crates.io/crates/kafka_client)
[![Documentation](https://docs.rs/kafka_client/badge.svg)](https://docs.rs/kafka_client)
[![License](https://img.shields.io/crates/l/kafka_client.svg)](https://github.com/zzzdong/kafka_client#license)

## Features

- **Pure Rust** - No C bindings or external dependencies required
- **Async/Await** - Built on Tokio for modern async Rust
- **SASL Authentication** - Supports PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, and Kerberos (via GSSAPI)
- **TLS Encryption** - Secure connections with configurable TLS
- **Structured Errors** - Layered `KafkaError` with source chains, centralized retry classification and broker error codes
- **Consumer Groups** - Standard consumer protocol, KIP-227 fetch sessions, `READ_COMMITTED` isolation and eager range/round-robin/sticky assignment
- **Tombstones** - Nullable keys and values (`Option<Bytes>`), distinct from empty values
- **Transactions** - Idempotent and transactional producer with consumer-offset commits (EOS)
- **Compression** - gzip, Snappy (Kafka xerial framing), LZ4 frame and Zstandard
- **Layered Architecture** - Clean separation between transport, protocol, and API layers
- **High-Level API** - Easy-to-use Producer, Consumer, and Admin interfaces
- **Low-Level Access** - Direct protocol access for advanced use cases
- **Connection Pooling** - Efficient broker connection management
- **Metadata Caching** - Automatic cluster metadata refresh

## Installation

Add to your `Cargo.toml`:

```toml
[dependencies]
kafka_client = "0.11"
```

## Quick Start

### Basic Connection

```rust
use kafka_client::Client;

let client = Client::builder(vec!["127.0.0.1:9092".to_string()])
    .with_client_id("my-app")
    .build()
    .await?;

// Query cluster metadata
let brokers = client.metadata().get_all_brokers().await;
println!("Discovered {} brokers", brokers.len());

// `close(self)` consumes the client and releases all broker connections.
// Finish or drop producers/consumers first; to share the client between
// tasks, wrap it in `Arc<Client>` and close the last owner.
client.close().await?;
```

### Producer

```rust
use kafka_client::{Client, ProducerConfig, ProducerRecord};
use bytes::Bytes;

let client = Client::builder(vec!["127.0.0.1:9092".to_string()])
    .build()
    .await?;

// Default config
let producer = client.producer_default().await?;

// Or with custom config
let producer = client.producer(
    ProducerConfig::new().with_acks(-1).with_retries(3)
).await?;

// Send messages
let record = ProducerRecord::new("my-topic", Bytes::from("hello world"));
let metadata = producer.send(record).await?;
println!("Sent to partition {} at offset {}", metadata.partition, metadata.offset);

// Batched sends return one delivery handle per record; failures are observable
let deliveries = producer.send_batch(vec![
    ProducerRecord::new("my-topic", Bytes::from("a")),
    ProducerRecord::new("my-topic", Bytes::from("b")),
]).await?;
producer.flush().await?;
for delivery in deliveries {
    let metadata = delivery.await?;
    println!("Delivered to {}[{}]@{}", metadata.topic, metadata.partition, metadata.offset);
}

// Ensure all messages are delivered
producer.flush().await?;

// Tombstones (null values) are produced with `tombstone` / `with_key`
let tombstone = ProducerRecord::tombstone("my-topic").with_key("user-42");
producer.send(tombstone).await?;
```

`ProducerConfig` also exposes `with_compression(CompressionType)` (gzip,
Snappy, LZ4, Zstandard), bounded buffering (`with_buffer_memory` /
`with_buffer_records`), per-broker `with_max_in_flight`, and
`with_delivery_timeout`. Ready partitions for the same broker are aggregated
into one `ProduceRequest`; `send_direct` bypasses batching and retries.
`ProducerConfig::validate` rejects unusable configurations (zero buffers or
batches, unsupported `acks`, idempotence/transaction conflicts, out-of-range
timeouts) with `KafkaError::InvalidConfiguration` when the producer is created.
`retries` counts retries after the initial attempt: `0` means a non-idempotent
producer sends once and returns the failure, `1` allows one retry, and
idempotent/transactional producers default to effectively unlimited retries
bounded by `delivery_timeout_ms`. Retryable missing-topic or stale-leader
failures refresh metadata between attempts (bounded by the deadline), so a
send started while a recreated topic or its leader is appearing can recover
within the same call.

### Consumer

```rust
use kafka_client::{Client, ConsumerConfig};
use std::time::Duration;

let client = Client::builder(vec!["127.0.0.1:9092".to_string()])
    .build()
    .await?;

// Default consumer (direct mode — no group coordination)
let mut consumer = client.consumer_default()?;

// Or with custom config (group mode)
let mut consumer = client.consumer(
    ConsumerConfig::new()
        .with_group_id("my-consumer-group")
        .with_earliest()
)?;

consumer.subscribe(vec!["my-topic".to_string()]).await?;

// Poll for messages
let records = consumer.poll_timeout(Duration::from_millis(5000)).await?;
for record in records {
    println!("Received: {:?}", record.value);
}
```

`poll()`/`poll_timeout()` return at most `max_poll_records` records per call;
`with_read_committed()` enables `READ_COMMITTED` isolation (aborted
transactional records are filtered out), and `seek_and_wait` invalidates
in-flight fetches before replaying from the requested offset.
`ConsumerRecord.value` is `Option<Bytes>`: `None` is a tombstone (null value),
which is distinct from an empty value (`Some(Bytes::new())`).
`ConsumerConfig::validate` rejects invalid configurations (zero
`max_poll_records`, invalid/overflowing timeouts, zero fetch limits, ...) with
`KafkaError::InvalidConfiguration` when the consumer is created.

#### Consumer groups and assignment

`ConsumerConfig::with_assignment_strategy` selects `Range`, `RoundRobin` or
`Sticky` (eager). `Sticky` exchanges previous ownership through the standard
`ConsumerProtocolSubscription.owned_partitions` field and negotiates the
`sticky` protocol name, matching Java's `StickyAssignor` wire format.
Assignment is computed over the union of all members' subscriptions (members
with different topic subscriptions only receive partitions of topics they
subscribe to), and sticky ownership conflicts prefer the higher reported
generation.
KIP-429 cooperative rebalancing is not implemented, so the former
`CooperativeSticky` variant was removed in 0.11; a Java peer configured only
with `CooperativeStickyAssignor` shares no protocol with this client. Mixed
Rust/Java groups using `Range`, `RoundRobin` or `Sticky` share the standard
wire format and `Sticky` is exercised by `tests/java_interop.rs` in both
leader directions; cross-implementation stickiness is best-effort:
Java's eager `StickyAssignor` carries its previous assignment in `user_data`
rather than `owned_partitions`, so only ownership reported through the
standard field is preserved. Members from 0.10 and earlier are not
protocol-compatible with 0.11 in the same group.

Group coordination tolerates coordinator migration and transient Join/Sync
errors: `NOT_COORDINATOR`/`COORDINATOR_*` heartbeat failures trigger
coordinator rediscovery and a rejoin, and retryable group RPC errors preserve
the member id, generation and sticky ownership instead of resetting the
membership.

`consumer.offsets()` (`get`, `set`, `commit`) and `consumer.group()`
(`assignment`, `generation`, `member_id`, `heartbeat`, `leave`) return
`Result` values: a failed query or a terminated consumer is an error rather
than a default value.

### Admin

```rust
use kafka_client::{Client, admin::NewTopic};

let client = Client::builder(vec!["127.0.0.1:9092".to_string()])
    .build()
    .await?;
let admin = client.admin();

// Create a topic
admin.create_topic(&NewTopic::new("orders", 3, 3)).await?;

// List all topics
let topics = admin.list_topics().await?;
for t in &topics { println!("{}", t.name); }

// Per-partition offset errors are reported instead of silently skipped
let offsets = admin.fetch_group_offsets("my-consumer-group").await?;
for entry in offsets.iter() {
    println!("{}[{}] committed={:?} lag={:?}", entry.topic, entry.partition, entry.committed_offset, entry.lag);
}
for error in &offsets.errors {
    eprintln!("offset error: {error:?}");
}

// Describe cluster
let info = admin.describe_cluster().await?;
println!("{} brokers, controller: {:?}", info.brokers.len(), info.controller_id);
```

### SASL Authentication

```rust
use kafka_client::{Client, SaslMechanismType};

// PLAIN authentication over a trusted (unencrypted) network. PLAIN sends the
// password in clear text, so it is rejected unless explicitly allowed; prefer
// `with_sasl_tls` outside of local/test setups.
let client = Client::builder(vec!["127.0.0.1:9092".to_string()])
    .with_sasl(SaslMechanismType::Plain, "username", "password")
    .allow_plaintext_sasl()
    .build()
    .await?;

// SCRAM-SHA-256 authentication
let client = Client::builder(vec!["127.0.0.1:9092".to_string()])
    .with_sasl(SaslMechanismType::ScramSha256, "username", "password")
    .build()
    .await?;
```

For TLS connections, `SaslMechanismType::ScramSha256Plus` /
`ScramSha512Plus` enable SCRAM channel binding (`tls-server-end-point`,
RFC 5929) and must be combined with `with_sasl_tls`. Apache Kafka's stock
broker currently advertises only the non-`-PLUS` SCRAM mechanisms.

### Kerberos (SASL/GSSAPI) Authentication

Kafka calls this mechanism "GSSAPI" on the wire, but it is backed by Kerberos — the client acquires
a service ticket from a KDC and exchanges it with the broker via the GSS-API framework.
Uses a pure Rust Kerberos implementation — no system `libkrb5` needed.

```rust
use kafka_client::{Client, KerberosCredentials};

let client = Client::builder(vec!["127.0.0.1:9096".to_string()])
    .with_kerberos(
        KerberosCredentials::new("client@EXAMPLE.COM")
            .with_keytab("/path/to/client.keytab")
    )
    .with_kdc("kdc.example.com", 88)
    .with_broker_hostname("kafka-broker.example.com")
    .build()
    .await?;
```

Supported Kerberos encryption types: AES-128/256-CTS-HMAC-SHA1-96 (RFC 3962) and
AES-128/256-CTS-HMAC-SHA256/384 (RFC 8009).

### TLS Encryption

```rust
use kafka_client::{Client, SaslMechanismType, TlsConfig};

let tls = TlsConfig {
    domain: "kafka.example.com".to_string(),
    ..Default::default()
};

// TLS only
let client = Client::builder(vec!["127.0.0.1:9093".to_string()])
    .with_tls_config(tls)
    .build()
    .await?;

// TLS + SASL
let client = Client::builder(vec!["127.0.0.1:9093".to_string()])
    .with_sasl_tls(tls, SaslMechanismType::ScramSha256, "username", "password")
    .build()
    .await?;
```

### Error Handling

`KafkaError` is layered, so callers can decide how to react without string
matching:

```rust
use kafka_client::{ErrorLayer, KafkaError};

match producer.send(record).await {
    Ok(metadata) => println!("sent at {}", metadata.offset),
    Err(error) => {
        // Which layer failed: Transport / Protocol / Broker / Authentication /
        // Configuration / ClientState.
        let layer: ErrorLayer = error.layer();
        // Central retry policy; producer retries call the same predicate.
        if error.is_retryable() {
            eprintln!("transient failure ({layer}): {error}");
        } else {
            // Broker-reported codes are preserved and inspectable.
            if let Some(code) = error.broker_code() {
                eprintln!("broker rejected the request: {code}");
            }
            // Underlying I/O or protocol causes remain reachable through
            // std::error::Error::source().
            return Err(error);
        }
    }
}
```

- `KafkaError::Io` and `KafkaError::TlsError` keep the original
  `std::io::ErrorKind` and message; when the underlying `io::Error` wraps an
  inner error, `std::error::Error::source()` exposes it (OS-level errors
  typically have no inner source). `KafkaError::Protocol` carries a structured
  `ProtocolFailure` (`ProtocolFailureKind`).
- Under TLS/SASL_SSL, TCP connection failures (refused, reset, timeout) are
  retryable `KafkaError::Io` errors; only TLS handshake, certificate and
  configuration failures are the terminal `KafkaError::TlsError`.
- Broker errors keep their `KafkaErrorCode` and context (`ProduceError`,
  `TransactionError`, `OffsetCommitError`, `GroupError`, `BrokerError`).
- `KafkaError::is_retryable()`, `is_terminal()`, `is_connection_error()`,
  `is_connection_corrupted()` and `broker_code_is_retryable()` are the single
  classification policy used by the producer, consumer, admin client and
  connection layer.

## Architecture

The library uses a layered architecture for clean separation of concerns:

```
┌─────────────────────────────────────────┐
│         High-Level API Layer            │
│  (Client, Producer, Consumer, Admin)    │
├─────────────────────────────────────────┤
│         Cluster Layer                   │
│  (ClusterClient, BrokerManager,         │
│   MetadataCache, coordinator lookup)    │
├─────────────────────────────────────────┤
│         Connection Layer                │
│  (ConnectionHandle, reactor, builder)   │
├─────────────────────────────────────────┤
│         Protocol Layer                  │
│  (Wire Codec, Request/Response)         │
├─────────────────────────────────────────┤
│         Transport Layer                 │
│  (TCP, TLS, SASL)                       │
└─────────────────────────────────────────┘
```

## Examples

See the [examples](./examples/) directory for complete working examples:

- `basic_connect.rs` - Simple connection and metadata query
- `produce_consume.rs` - Complete produce/consume workflow
- `large_batch.rs` / `producer_bench.rs` / `stress_test.rs` - Batching, throughput and stress testing
- `sasl_auth.rs` - SASL authentication with different mechanisms
- `tls_connect.rs` - TLS encryption and TLS+SASL
- `admin_operations.rs` - Topic management operations
- `raw_connection.rs` / `sequential_connection.rs` / `request_frame.rs` / `framed_relay.rs` - Low-level connection and framing escape hatches

Run an example:

```bash
# Basic connection
cargo run --example basic_connect

# SASL authentication
SASL_MECHANISM=SCRAM-SHA-256 \
SASL_USERNAME=user \
SASL_PASSWORD=pass \
cargo run --example sasl_auth

# TLS connection
KAFKA_DOMAIN=kafka.example.com \
cargo run --example tls_connect
```

## Documentation

- [API Documentation](https://docs.rs/kafka_client)
- [Examples](./examples/)
- [Changelog](./CHANGELOG.md)

## Requirements

- Rust 1.100 or later
- Kafka 1.0.0 or later (wire compatibility); CI version matrix covers
  Kafka 2.8.0, 3.0.0, 3.3.0, 3.6.0 (legacy ZooKeeper core jobs) and
  3.9.0, 4.0.0, 4.1.0, 4.2.0, 4.3.0, 4.4.0 (full modern jobs) on every
  push/PR
  - GSSAPI/Kerberos requires **SaslHandshake v1** (Kafka 1.0.0+).
    Pre-1.0.0 "bare TCP" GSSAPI and SaslHandshake v0 are not supported.

## Testing

The test suite is split by dependency and topology, and is run locally with
`cargo test` (no extra tooling required). CI uses `cargo-nextest` for the same
targets; its configuration lives in `.config/nextest.toml` and is CI-only.

### Unit and protocol tests (no broker)

Unit tests (including connection fault injection and broker reconnect
single-flight/backoff tests) plus the protocol contract tests run without a
broker:

```bash
cargo test --workspace --lib
cargo test -p kafka-client-protocol --tests
```

### Integration tests

Integration tests are gated behind the `integration_tests` feature and require
a running Kafka broker (single-node or 3-broker; `KAFKA_BOOTSTRAP` /
`KAFKA_CLUSTER_SIZE` select the target). The single-node compose file sets the
broker properties the tests assume
(`offsets.topic.replication.factor=1`, transaction state replication factor 1,
`group.initial.rebalance.delay.ms=0`):

```bash
cd tests && docker compose -f docker-compose.single.yml up -d && cd ..

KAFKA_BOOTSTRAP=127.0.0.1:29092 KAFKA_CLUSTER_SIZE=1 RUST_TEST_THREADS=1 \
  cargo test --features integration_tests --test produce_consume \
  --test consumer_semantics --test admin --test fault_injection \
  -- --test-threads=1
```

All integration tests use the shared harness in `tests/common`:

- unique topic/group names (`common::unique` / `TestContext::unique_topic` /
  `TestContext::unique_group`) so repeated runs never collide with leftovers;
- tracked, best-effort cleanup (`TestContext::close`, `cleanup_topics`,
  `cleanup_groups`) at the end of each test;
- hard-deadline waits (`wait_until`, `wait_for_topic_ready`,
  `wait_for_assignment`, `consume_all_timeout`) that fail with a diagnostic
  instead of continuing optimistically, plus `run_with_timeout` around every
  test body.

The compose workflow is preserved for local development: when the cluster's
environment variable (for example `KAFKA_BOOTSTRAP` or
`KAFKA_BOOTSTRAP_TLS`) is not set, `common::compose::ensure` starts the
corresponding compose stack and waits with a hard deadline; when the variable
is set (managed by `run-all-tests.sh` or CI), compose is skipped and the
existing broker is used directly.

`tests/run-all-tests.sh` starts the docker-compose stacks (single-node,
3-broker, SASL, TLS, ACL, Kerberos and multi-broker Kerberos) and runs the
corresponding target groups through `cargo test` (the same local entry point
as above). Java interop remains opt-in locally via `KAFKA_INTEROP_JAVA=1`; see
below for the prerequisites.

The GitHub CI workflow (`.github/workflows/ci.yml`) gates every push and pull
request on the full matrix using `cargo-nextest`:

- lint: `cargo fmt --check`, workspace clippy (`-D warnings`, including the
  integration test targets), rustdoc (`-D warnings`);
- unit + protocol tests (`cargo nextest run --workspace --lib` and the
  `kafka-client-protocol` integration tests) plus doc tests;
- MSRV (Rust 1.100): build all targets and run workspace unit + protocol tests;
- Kafka version matrix: modern integration jobs run in a `strategy.matrix` on
  `apache/kafka:3.9.0`, `4.0.0`, `4.1.0`, `4.2.0`, `4.3.0` and `4.4.0`
  (`fail-fast: false`; compose jobs receive
  `KAFKA_IMAGE=apache/kafka:<version>` and `KAFKA_VERSION=<version>`,
  service-container jobs use the same image expression, and Java interop
  extracts `kafka-clients` from the matching image version);
- legacy Kafka 2.x/3.x coverage: `integration-legacy-single` and
  `integration-legacy-cluster` run the core produce/consume and consumer-group
  tests on Kafka 2.8.0, 3.0.0, 3.3.0 and 3.6.0 using ZooKeeper-mode
  `confluentinc/cp-kafka`/`cp-zookeeper` images and the
  `tests/docker-compose.legacy-*.yml` stacks;
- broker-semantics-dependent assertions (stale-topic-id recovery, transactional
  isolation and a few broker response-code variations) are gated by
  `KAFKA_VERSION`; the remaining suite runs on every matrix version;
- integration jobs: single-node (`admin`, `producer_api`, `transactions`,
  `consumer_api`, `fault_injection`, producer/consumer basics), 3-broker
  (`offset_commit`, `offset_reset`, `consumer_group`, `consumer_seek`,
  `cluster`), SASL PLAIN (`auth`), TLS mTLS (`tls`), ACL (`acl`), Kerberos
  (`kerberos`, `kerberos_service_ticket`, `reproduce_0x7b`), Kerberos
  multi-broker (`kerberos_multi`) and Java interop (`java_interop`).

Coverage highlights:

- `tests/consumer_semantics.rs` — tombstones, `READ_COMMITTED`, poll cap and
  seek/poll semantics.
- `tests/fault_injection.rs` — metadata recovery after topic delete/recreate
  (consumer offset init, active fetch sessions and producer retries).
- `tests/java_interop.rs` — mixed Rust/Java consumer-group scenarios (both
  leader directions), gated by `KAFKA_INTEROP_JAVA=1`; it needs `java`/`javac`
  (`JAVA_HOME` or `PATH`) and a `kafka-clients` jar (default
  `/usr/share/kafka/libs`, override with `KAFKA_INTEROP_KAFKA_LIBS` or
  `KAFKA_INTEROP_KAFKA_JAR`). Without these prerequisites the test skips
  cleanly locally; CI enables it on a single-node job with Temurin Java and
  the jars extracted from the `apache/kafka` image.

SASL/TLS/ACL/Kerberos integration targets require the corresponding broker
configuration; see [tests/run-all-tests.sh](tests/run-all-tests.sh) and the
CI workflow for the topology each target expects.

## License

Licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](./LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
- MIT License ([LICENSE-MIT](./LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

1. Fork the repository
2. Create your feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request


## Author

- **zzzdong** - [GitHub](https://github.com/zzzdong) - kuwater@163.com

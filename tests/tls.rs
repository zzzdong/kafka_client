//! TLS encryption integration test
//!
//! Tests that the client can connect to a TLS-enabled Kafka broker and
//! perform basic produce/consume operations, including CA certificate
//! verification.
//! Requires TLS single-node cluster (docker-compose.tls.yml).
//!
//! The broker is configured with `ssl.client.auth=required` (mutual TLS),
//! so all clients must present a valid client certificate.
//!
//! # Prerequisites
//!
//! ```bash
//! cd tests
//! ./gen-certs.sh                          # generate TLS certificates
//! ```
//!
//! # Run
//!
//! Auto-starts docker-compose.tls.yml if KAFKA_BOOTSTRAP_TLS not set:
//!   cargo test --test tls --features integration_tests -- --nocapture

#![cfg(feature = "integration_tests")]

mod common;

use common::compose;
use common::{TestContext, run_with_timeout};
use kafka_client::{Client, ProducerConfig, ProducerRecord, TlsConfig, admin::NewTopic};
use std::time::Duration;

/// Ensure TLS cluster is ready (auto-starts if needed)
async fn setup() {
    compose::ensure(&compose::clusters::TLS).await;
}

/// Read TLS bootstrap address from environment.
fn tls_bootstrap_addrs() -> Vec<String> {
    let bootstrap = std::env::var("KAFKA_BOOTSTRAP_TLS")
        .or_else(|_| std::env::var("KAFKA_BOOTSTRAP"))
        .unwrap_or_else(|_| "127.0.0.1:9093".to_string());
    bootstrap.split(',').map(|s| s.trim().to_string()).collect()
}

/// Returns the path to the fixtures/tls directory (absolute path).
fn tls_fixtures_dir() -> &'static str {
    concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/tls")
}

/// Common TLS config with client certificates for mTLS.
/// The broker requires `ssl.client.auth=required`, so every connection
/// must present a client certificate signed by the test CA.
///
/// Certificate verification is always enabled; NoCertificateVerification
/// (dangerous mode) is incompatible with the Kafka broker's TLS stack in
/// rustls 0.23 (causes AlertReceived(HandshakeFailure)).
fn base_tls_config() -> TlsConfig {
    let dir = tls_fixtures_dir();
    TlsConfig {
        domain: "localhost".to_string(),
        ca_cert_path: Some(format!("{}/ca-cert.pem", dir)),
        client_cert_path: Some(format!("{}/broker-cert.pem", dir)),
        client_key_path: Some(format!("{}/broker-key.pem", dir)),
    }
}

/// Build a TLS client with mTLS certs and CA verification.
///
/// Retries internally since TLS broker startup may lag behind TCP ready.
async fn build_tls_client() -> Client {
    let addrs = tls_bootstrap_addrs();
    let tls_config = base_tls_config();

    for attempt in 1..=10 {
        let result = Client::builder(addrs.clone())
            .with_client_id("tls-integration-test")
            .with_tls_config(tls_config.clone())
            .with_metadata_ttl(Duration::from_secs(10))
            .build()
            .await;
        match result {
            Ok(client) => return client,
            Err(e) => {
                if attempt < 10 {
                    eprintln!(
                        "  TLS connect attempt {}/10 failed: {}, retrying...",
                        attempt, e
                    );
                    tokio::time::sleep(Duration::from_secs(3)).await;
                } else {
                    panic!(
                        "Failed to build Client with TLS config after 10 attempts: {}",
                        e
                    );
                }
            }
        }
    }
    unreachable!()
}

#[tokio::test]
async fn test_tls_connect_and_metadata() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::from_client(build_tls_client().await);
        let client = ctx.client();

        client
            .refresh_metadata()
            .await
            .expect("Failed to refresh metadata over TLS connection");

        let brokers = client.metadata().get_all_brokers().await;
        println!("  Metadata OK: {} broker(s) in cluster", brokers.len());
        assert!(!brokers.is_empty(), "Expected at least 1 broker via TLS");

        ctx.close().await.expect("close client");
        println!("=== TLS Connect + Metadata Test PASSED ===");
    })
    .await;
}

#[tokio::test]
async fn test_tls_produce_and_consume() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::from_client(build_tls_client().await);
        let client = ctx.client();

        let topic = ctx.unique_topic("tls-produce-consume-test");
        let result = client
            .admin()
            .create_topic(&NewTopic::new(topic.clone(), 1, 1))
            .await
            .unwrap();
        assert!(
            result.is_success() || result.already_exists(),
            "Create topic '{}' failed: {:?}",
            topic,
            result.error_message
        );
        println!("  Topic '{}' created", topic);
        common::wait_for_topic_ready(client, &topic, 1).await;

        let producer = client
            .producer(ProducerConfig::new())
            .await
            .expect("Failed to create producer");

        for i in 0..5 {
            let record =
                ProducerRecord::new(topic.clone(), bytes::Bytes::from(format!("tls-msg-{}", i)));
            producer
                .send(record)
                .await
                .expect("Failed to produce message via TLS");
        }
        producer.flush().await.expect("Failed to flush producer");
        drop(producer);
        println!("  Produced 5 messages via TLS");

        let group = ctx.unique_group("tls-test-group");
        let all =
            common::consume_all_timeout(client, &group, &topic, 5, Duration::from_secs(20)).await;

        println!("  Consumed {}/5 messages via TLS", all.len());
        assert!(
            all.len() >= 5,
            "Expected at least 5 messages, got {}",
            all.len()
        );

        for r in &all {
            let value = r
                .value
                .as_deref()
                .map(|v| String::from_utf8_lossy(v).into_owned())
                .unwrap_or_else(|| "<tombstone>".to_string());
            println!("    {}", value);
        }

        ctx.close().await.expect("close client");
        println!("=== TLS Produce + Consume Test PASSED ===");
    })
    .await;
}

#[tokio::test]
async fn test_tls_with_ca_cert_verification() {
    run_with_timeout(async {
        setup().await;
        let ctx = TestContext::from_client(build_tls_client().await);
        let client = ctx.client();

        client
            .refresh_metadata()
            .await
            .expect("Failed to refresh metadata with CA cert verification");

        let brokers = client.metadata().get_all_brokers().await;
        println!(
            "  CA-verified TLS (mTLS): {} broker(s) in cluster",
            brokers.len()
        );
        assert!(
            !brokers.is_empty(),
            "Expected at least 1 broker via TLS with CA verification"
        );

        let topic = ctx.unique_topic("tls-ca-verify-test");
        let result = client
            .admin()
            .create_topic(&NewTopic::new(topic.clone(), 1, 1))
            .await
            .unwrap();
        assert!(
            result.is_success() || result.already_exists(),
            "Create topic '{}' failed: {:?}",
            topic,
            result.error_message
        );
        println!("  Topic '{}' created via CA-verified TLS", topic);
        common::wait_for_topic_ready(client, &topic, 1).await;

        let producer = client
            .producer(ProducerConfig::new())
            .await
            .expect("Failed to create producer");

        let record = ProducerRecord::new(topic.clone(), bytes::Bytes::from("ca-verified-msg"));
        producer
            .send(record)
            .await
            .expect("Failed to send via CA-verified TLS");
        producer.flush().await.unwrap();
        drop(producer);

        let group = ctx.unique_group("cg-tls-ca");
        let records = common::consume_all(client, &group, &topic, 1).await;
        assert!(
            !records.is_empty(),
            "Expected at least 1 record via CA-verified TLS"
        );
        println!(
            "  Consumed message: {}",
            records[0]
                .value
                .as_deref()
                .map(|v| String::from_utf8_lossy(v).into_owned())
                .unwrap_or_else(|| "<tombstone>".to_string())
        );

        ctx.close().await.expect("close client");
        println!("=== TLS CA Certificate Verification Test PASSED ===");
    })
    .await;
}

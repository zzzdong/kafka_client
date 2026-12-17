//! SASL authentication integration tests
//!
//! Verifies that the SASL PLAIN / SCRAM authentication mechanisms can connect
//! and perform basic produce/consume operations.
//! Requires a single-node SASL cluster (docker-compose.sasl.yml).
//!
//! Run standalone:
//! ```bash
//! cd tests
//! docker compose -f docker-compose.sasl.yml up -d
//! SASL_MECHANISM=PLAIN SASL_USERNAME=admin SASL_PASSWORD=admin-secret \
//!   KAFKA_BOOTSTRAP_SASL=127.0.0.1:9094 \
//!   cargo test --test auth --features integration_tests -- --nocapture
//! ```
//!
//! Automatic run (attempts to start the cluster automatically):
//!   cargo test --test auth --features integration_tests -- --nocapture

#![cfg(feature = "integration_tests")]

mod common;

use common::compose;
use common::run_with_timeout;
use kafka_client::{
    Client, ConsumerConfig, ProducerConfig, ProducerRecord, SaslMechanismType, admin::NewTopic,
};
use std::time::Duration;

/// Ensure the SASL cluster is ready (auto-start if the environment variables
/// are not set)
async fn setup() {
    compose::ensure(&compose::clusters::SASL).await;
}

/// SASL broker bootstrap address
fn sasl_bootstrap_addrs() -> Vec<String> {
    let bootstrap = std::env::var("KAFKA_BOOTSTRAP_SASL")
        .or_else(|_| std::env::var("KAFKA_BOOTSTRAP"))
        .unwrap_or_else(|_| "127.0.0.1:9094".to_string());
    bootstrap.split(',').map(|s| s.trim().to_string()).collect()
}

/// Read the SASL configuration from environment variables
fn sasl_config_from_env() -> Option<(SaslMechanismType, String, String)> {
    let mechanism = match std::env::var("SASL_MECHANISM").as_deref() {
        Ok("PLAIN") => SaslMechanismType::Plain,
        Ok("SCRAM-SHA-256") => SaslMechanismType::ScramSha256,
        Ok("SCRAM-SHA-512") => SaslMechanismType::ScramSha512,
        _ => return None,
    };
    let username = std::env::var("SASL_USERNAME").unwrap_or_else(|_| "admin".to_string());
    let password = std::env::var("SASL_PASSWORD").unwrap_or_else(|_| "admin-secret".to_string());
    Some((mechanism, username, password))
}

#[tokio::test]
async fn test_sasl_authentication() {
    run_with_timeout(async {
        setup().await;
        let Some((mechanism, username, password)) = sasl_config_from_env() else {
            eprintln!("SKIP: SASL_MECHANISM not set, skipping SASL auth test");
            return;
        };

        let addrs = sasl_bootstrap_addrs();

        println!(
            "=== SASL Auth Test: mechanism={}, user={}, bootstrap={:?} ===",
            mechanism.as_str(),
            username,
            addrs
        );

        let client = Client::builder(addrs.clone())
            .with_client_id("sasl-auth-test")
            .with_sasl(mechanism, &username, &password)
            // The test broker is SASL_PLAINTEXT; PLAIN requires this opt-in.
            .allow_plaintext_sasl()
            .with_metadata_ttl(Duration::from_secs(10))
            .build()
            .await
            .expect("Failed to build Client with SASL auth");

        // 1. Verify metadata can be fetched
        client
            .refresh_metadata()
            .await
            .expect("Failed to refresh metadata after SASL auth");

        let brokers = client.metadata().get_all_brokers().await;
        println!("  Metadata OK: {} broker(s) in cluster", brokers.len());
        assert!(!brokers.is_empty(), "Expected at least 1 broker");

        // 2. Basic produce/consume verification
        let topic = "sasl-auth-test-topic";

        // Create the topic (SASL is a single-node cluster, rf=1)
        let result = client
            .admin()
            .create_topic(&NewTopic::new(topic, 1, 1))
            .await
            .unwrap();
        assert!(
            result.is_success() || result.already_exists(),
            "Create topic failed: {:?}",
            result.error_message
        );
        println!("  Topic '{}' created (rf=1)", topic);
        common::wait_for_topic_ready(&client, topic, 1).await;

        // Produce messages
        let producer = client
            .producer(ProducerConfig::new())
            .await
            .expect("Failed to create producer");

        for i in 0..5 {
            let record = ProducerRecord::new(topic, bytes::Bytes::from(format!("sasl-msg-{}", i)));
            producer
                .send(record)
                .await
                .expect("Failed to produce message via SASL auth");
        }
        producer.flush().await.expect("Failed to flush producer");
        println!("  Produced 5 messages via SASL auth");

        let mut consumer = client
            .consumer(
                ConsumerConfig::new()
                    .with_group_id("sasl-auth-test")
                    .with_earliest(),
            )
            .expect("Failed to create consumer");

        consumer.subscribe(vec![topic.to_string()]).await.unwrap();

        // Wait for assignment
        for i in 0..10 {
            let assignment = consumer
                .group()
                .assignment()
                .await
                .expect("group assignment");
            let has_partitions: usize = assignment.values().map(|v| v.len()).sum();
            if has_partitions > 0 {
                println!("  Consumer joined group after ~{}s", i + 1);
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }

        // Consume messages
        let mut all = Vec::new();
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while all.len() < 5 && std::time::Instant::now() < deadline {
            match consumer.poll_timeout(Duration::from_millis(3000)).await {
                Ok(records) => all.extend(records),
                Err(e) => eprintln!("  WARNING: Poll error: {}", e),
            }
        }

        println!("  Consumed {}/5 messages via SASL auth", all.len());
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

        if let Err(e) = client.close().await {
            eprintln!("  Close warning: {}", e);
        }
        println!("=== SASL Auth Test PASSED ===");
    })
    .await;
}

#[tokio::test]
async fn test_sasl_invalid_credentials_rejected() {
    setup().await;
    // This test verifies that connecting with wrong SASL credentials
    // is gracefully rejected (not a panic or hang).
    let Some((mechanism, _username, _password)) = sasl_config_from_env() else {
        eprintln!("SKIP: SASL_MECHANISM not set, skipping invalid credential test");
        return;
    };

    let addrs = sasl_bootstrap_addrs();

    println!(
        "=== SASL Invalid Credentials Test: mechanism={}, bootstrap={:?} ===",
        mechanism.as_str(),
        addrs
    );

    let result = Client::builder(addrs.clone())
        .with_client_id("sasl-invalid-test")
        .with_sasl(mechanism, "wrong_user", "wrong_password")
        // The test broker is SASL_PLAINTEXT; PLAIN requires this opt-in.
        .allow_plaintext_sasl()
        .with_metadata_ttl(Duration::from_secs(5))
        .build()
        .await;

    match result {
        Ok(_) => {
            // Some brokers might not reject at connect time (e.g., SASL/PLAIN
            // only rejects on first request). Verify metadata refresh fails.
            eprintln!("  NOTE: Build succeeded with invalid credentials, testing metadata...");
            let client = result.unwrap();
            let meta_result = client.refresh_metadata().await;
            assert!(
                meta_result.is_err(),
                "Expected metadata refresh to fail with invalid SASL credentials"
            );
            eprintln!(
                "  Metadata refresh correctly rejected: {:?}",
                meta_result.err().unwrap()
            );
            let _ = client.close().await;
        }
        Err(e) => {
            println!("  Build correctly rejected: {}", e);
        }
    }

    println!("=== SASL Invalid Credentials Test PASSED ===");
}

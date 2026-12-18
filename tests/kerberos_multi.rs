//! Kerberos/GSSAPI multi-broker integration tests.
//!
//! Verifies that each broker advertises a different hostname
//! (broker1/2/3.example.com) with its own service principal
//! (kafka/brokerN.example.com), and that the client authenticates to each
//! broker using that broker's advertised host rather than one shared hostname.
//!
//! Prerequisites:
//! - the tests/docker-compose.kerberos-multi.yml cluster
//! - normally run through the compose `test-runner` service (which resolves
//!   broker1/2/3.example.com and kdc-multi.example.com inside the container
//!   network); running directly on the host requires /etc/hosts entries that
//!   resolve the broker hostnames to 127.0.0.1.
//!
//! Run standalone:
//!   KAFKA_BOOTSTRAP_KERBEROS_MULTI=broker1.example.com:19096 \
//!   KERBEROS_KEYTAB_MULTI=tests/fixtures/kerberos-multi/keytabs/client.keytab \
//!   KERBEROS_KDC_HOST=localhost KERBEROS_KDC_PORT=8889 KAFKA_CLUSTER_SIZE=3 \
//!     cargo test --test kerberos_multi --features integration_tests -- --nocapture

#![cfg(feature = "integration_tests")]

mod common;

use common::{TestContext, run_with_timeout, wait_until};
use kafka_client::KerberosCredentials;
use std::net::ToSocketAddrs;
use std::time::Duration;

const BROKER_HOSTS: [&str; 3] = [
    "broker1.example.com",
    "broker2.example.com",
    "broker3.example.com",
];

/// Check that the broker hostnames resolve (to broker container IPs inside the
/// container network).
fn ensure_hosts_resolve() {
    for host in BROKER_HOSTS {
        format!("{host}:1")
            .to_socket_addrs()
            .unwrap_or_else(|e| {
                panic!(
                    "cannot resolve {host}: {e} — run via the compose test-runner \
                     service, or add the broker hostnames to /etc/hosts"
                )
            })
            .next()
            .unwrap_or_else(|| {
                panic!(
                    "cannot resolve {host}: run via the compose test-runner service, \
                     or add the broker hostnames to /etc/hosts"
                )
            });
    }
}

#[tokio::test]
async fn test_kerberos_multi_broker_gssapi() {
    run_with_timeout(async {
        ensure_hosts_resolve();
        common::compose::ensure(&common::compose::clusters::KERBEROS_MULTI).await;

        let bootstrap = std::env::var("KAFKA_BOOTSTRAP_KERBEROS_MULTI")
            .unwrap_or_else(|_| "broker1.example.com:19096".to_string());
        let keytab_path = std::env::var("KERBEROS_KEYTAB_MULTI")
            .unwrap_or_else(|_| "tests/fixtures/kerberos-multi/keytabs/client.keytab".to_string());
        let kdc_host =
            std::env::var("KERBEROS_KDC_HOST").unwrap_or_else(|_| "localhost".to_string());
        let kdc_port: u16 = std::env::var("KERBEROS_KDC_PORT")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(8889);
        // The KDC container exports the keytab shortly after starting; wait for
        // it when running directly via `compose run` (no external wait step).
        wait_until(
            &format!("Kerberos multi keytab at {keytab_path}"),
            Duration::from_secs(30),
            Duration::from_millis(500),
            || async { std::path::Path::new(&keytab_path).exists().then_some(()) },
        )
        .await;

        // The multi-broker stack uses its own realm (MULTI.EXAMPLE.COM) so it can
        // run in parallel with the single-node Kerberos stack (EXAMPLE.COM) without
        // KDC/keytab interference.
        let realm =
            std::env::var("KERBEROS_REALM").unwrap_or_else(|_| "MULTI.EXAMPLE.COM".to_string());

        let creds = KerberosCredentials::new(format!("client@{realm}"))
            .with_keytab(keytab_path)
            .with_realm(realm.clone());

        // Deliberately set a global broker_hostname: broker2/3 can only
        // authenticate with their own advertised hosts when the "connection-level
        // hostname takes precedence" fix is in effect.
        let client = 'retry: {
            for attempt in 1..=20 {
                match kafka_client::Client::builder(vec![bootstrap.clone()])
                    .with_kerberos(creds.clone())
                    .with_broker_hostname("broker1.example.com")
                    .with_kdc(kdc_host.clone(), kdc_port)
                    .build()
                    .await
                {
                    Ok(c) => break 'retry c,
                    Err(e) => {
                        eprintln!("  [attempt {attempt}/20] connect failed: {e}");
                        tokio::time::sleep(Duration::from_secs(3)).await;
                    }
                }
            }
            panic!("Kerberos multi-broker client failed to connect after 20 attempts");
        };

        let ctx = TestContext::from_client(client);
        let client = ctx.client();

        // Metadata refresh connects to all 3 brokers, each using its own advertised
        // hostname as the service principal.
        // Brokers register with the controller asynchronously after startup, so
        // poll with a hard deadline until all 3 appear.
        let brokers = wait_until(
            "all 3 Kerberos multi-broker cluster brokers in metadata",
            Duration::from_secs(60),
            Duration::from_millis(500),
            || async {
                if let Err(error) = client.refresh_metadata().await {
                    eprintln!("  metadata refresh failed: {error}");
                    return None;
                }
                let brokers = client.metadata().get_all_brokers().await;
                (brokers.len() == 3).then_some(brokers)
            },
        )
        .await;
        assert_eq!(
            brokers.len(),
            3,
            "expected 3 brokers in metadata after startup, got {}: {brokers:?}",
            brokers.len(),
        );
        for b in &brokers {
            assert!(
                b.host.ends_with("example.com"),
                "broker {} should advertise a hostname, got {}",
                b.node_id,
                b.host
            );
        }
        println!("  Connected to all 3 brokers with per-broker principals");

        // Produce/consume: 3 partitions with rf=3; messages land on different
        // leaders, covering the GSSAPI authentication path of every broker.
        let topic = ctx.unique_topic("krb-multi");
        common::create_topic(client, &topic, 3).await;
        common::produce_messages(client, &topic, 6).await;

        let group = ctx.unique_group("cg-krb-multi");
        let records =
            common::consume_all_timeout(client, &group, &topic, 6, Duration::from_secs(30)).await;
        assert_eq!(records.len(), 6, "all messages should be consumable");

        ctx.close().await.unwrap();
    })
    .await;
}

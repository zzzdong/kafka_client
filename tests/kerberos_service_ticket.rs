//! Standalone Kerberos service-ticket acquisition test.
//!
//! Verifies that the `krb5-gss` crate's `KerberosClient::acquire_service_ticket`
//! can successfully obtain a service ticket from a real KDC through
//! `TokioKdcTransport`.
//!
//! This test **does not require a full Kafka broker**; it only needs the KDC
//! container running.
//!
//! Prerequisites: docker-compose.kerberos.yml is running (KDC container)
//! Environment variables:
//! - KERBEROS_KEYTAB (default tests/fixtures/kerberos/keytabs/client.keytab)
//! - KERBEROS_KDC_HOST (default localhost)
//! - KERBEROS_KDC_PORT (default 8888)

#![cfg(feature = "integration_tests")]

mod common;

use common::run_with_timeout;
use krb5_gss::{KerberosClient, KerberosCredentials, TokioKdcTransport};

/// Resolve an environment variable or fall back to the default
fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

#[tokio::test]
async fn test_kerberos_service_ticket() {
    run_with_timeout(async {
        common::compose::ensure(&common::compose::clusters::KERBEROS).await;

        let keytab_path = env_or(
            "KERBEROS_KEYTAB",
            "tests/fixtures/kerberos/keytabs/client.keytab",
        );
        let kdc_host = env_or("KERBEROS_KDC_HOST", "localhost");
        let kdc_port: u16 = std::env::var("KERBEROS_KDC_PORT")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(8888);

        // Verify the keytab file exists
        assert!(
            std::path::Path::new(&keytab_path).exists(),
            "Keytab not found at {keytab_path}. Is the KDC container running?"
        );

        // Build Kerberos credentials
        let creds = KerberosCredentials::new("client@EXAMPLE.COM")
            .with_keytab(&keytab_path)
            .with_realm("EXAMPLE.COM");

        // Create the KDC transport
        let transport = TokioKdcTransport::new(&kdc_host, kdc_port);

        // Create the KerberosClient
        let client =
            KerberosClient::new(&creds).expect("Should create KerberosClient from valid keytab");

        // Target service: kafka/localhost@EXAMPLE.COM (the principal registered in the KDC)
        // Note: the KDC registers kafka/localhost@EXAMPLE.COM, so the service sname is "kafka/localhost"
        let service = "kafka/localhost";

        eprintln!("  [kerberos_service_ticket] acquiring service ticket for '{service}'...");

        // Acquire the service ticket
        let ticket = client
            .acquire_service_ticket(&transport, service)
            .await
            .expect("Should acquire service ticket from KDC");

        eprintln!("  [kerberos_service_ticket] ticket acquired successfully!");

        // Verify the ticket contents
        assert!(
            !ticket.ticket_der.is_empty(),
            "ticket_der should not be empty"
        );
        assert!(
            ticket.ticket_der.len() > 20,
            "ticket_der length should be > 20 bytes, got {}",
            ticket.ticket_der.len()
        );
        assert!(
            !ticket.session_key.is_empty(),
            "session_key should not be empty"
        );
        assert_eq!(ticket.crealm, "EXAMPLE.COM", "crealm should be EXAMPLE.COM");
        eprintln!(
            "  [kerberos_service_ticket] ticket_der={} bytes, session_key={} bytes, etype={:?}",
            ticket.ticket_der.len(),
            ticket.session_key.len(),
            ticket.session_etype,
        );
    })
    .await;
}

#[tokio::test]
async fn test_kerberos_service_ticket_invalid_creds() {
    run_with_timeout(async {
        common::compose::ensure(&common::compose::clusters::KERBEROS).await;

        let kdc_host = env_or("KERBEROS_KDC_HOST", "localhost");
        let kdc_port: u16 = std::env::var("KERBEROS_KDC_PORT")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(8888);

        // Use a nonexistent keytab path
        let creds = KerberosCredentials::new("nonexistent@EXAMPLE.COM")
            .with_keytab("/dev/null")
            .with_realm("EXAMPLE.COM");

        let _transport = TokioKdcTransport::new(&kdc_host, kdc_port);

        let result = KerberosClient::new(&creds);
        assert!(
            result.is_err(),
            "KerberosClient::new with invalid keytab should fail"
        );
    })
    .await;
}

//! Reproduction probe: connects to a real Java Kafka broker (SunJGSS), performs
//! the full SASL/GSSAPI handshake, captures the AP-REP returned by the broker,
//! decrypts its enc-part, and verifies that the SunJGSS `0x7b 0x24` prefix
//! reproduces the `0x7b` ASN.1 error from the issue under the old logic that
//! only parsed from offset 0.
//!
//! Prerequisites: tests/docker-compose.kerberos.yml is running (KDC + GSSAPI
//! Kafka broker).
//!
//! Run standalone:
//!   KAFKA_BOOTSTRAP_KERBEROS=127.0.0.1:9096 \
//!   KERBEROS_KDC_HOST=localhost KERBEROS_KDC_PORT=8888 \
//!     cargo test --test reproduce_0x7b --features integration_tests -- --nocapture

#![cfg(feature = "integration_tests")]

mod common;

use bytes::{BufMut, Bytes, BytesMut};
use common::run_with_timeout;
use kafka_client::protocol::{Request, Response};
use kafka_client::protocol::{
    SaslAuthenticateRequest, SaslAuthenticateResponse, SaslHandshakeRequest, SaslHandshakeResponse,
};
use krb5_gss::gss::ApReqOptions;
use krb5_gss::gss::GssContext;
use krb5_gss::gss::build_ap_req_token;
use krb5_gss::gss::unwrap_gss_token;
use krb5_gss::kerberos::asn1::PrincipalName;
use krb5_gss::kerberos::asn1::{decode_ap_rep, decode_enc_ap_rep_part};
use krb5_gss::kerberos::crypto;
use krb5_gss::kerberos::messages::KEY_USAGE_AP_REP_ENC_PART;
use krb5_gss::{GssClient, KerberosClient, KerberosCredentials, TokioKdcTransport};

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

/// Read one complete Kafka frame: 4-byte big-endian length prefix + payload.
async fn read_frame(stream: &mut tokio::net::TcpStream) -> std::io::Result<Bytes> {
    use tokio::io::AsyncReadExt;
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await?;
    Ok(Bytes::from(payload))
}

/// Write one complete Kafka frame.
async fn write_frame(stream: &mut tokio::net::TcpStream, payload: Bytes) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let mut buf = BytesMut::new();
    buf.put_u32(payload.len() as u32);
    buf.put_slice(&payload);
    stream.write_all(&buf).await?;
    stream.flush().await?;
    Ok(())
}

#[tokio::test]
async fn reproduce_0x7b_sunjgss_prefix() {
    run_with_timeout(async {
        common::compose::ensure(&common::compose::clusters::KERBEROS).await;
    let bootstrap = env_or("KAFKA_BOOTSTRAP_KERBEROS", "127.0.0.1:9096");
    let keytab_path = env_or(
        "KERBEROS_KEYTAB",
        "tests/fixtures/kerberos/keytabs/client.keytab",
    );
    let kdc_host = env_or("KERBEROS_KDC_HOST", "localhost");
    let kdc_port: u16 = std::env::var("KERBEROS_KDC_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8888);

    assert!(
        std::path::Path::new(&keytab_path).exists(),
        "keytab not found at {keytab_path}; is the KDC container running?"
    );

    let creds = KerberosCredentials::new("client@EXAMPLE.COM")
        .with_keytab(&keytab_path)
        .with_realm("EXAMPLE.COM");

    // ── 1. Acquire a service ticket from the KDC (kafka/localhost@EXAMPLE.COM) ──
    let transport = TokioKdcTransport::new(&kdc_host, kdc_port);
    let client = KerberosClient::new(&creds).expect("create KerberosClient");
    let ticket = client
        .acquire_service_ticket(&transport, "kafka/localhost")
        .await
        .expect("acquire service ticket");
    eprintln!(
        "[repro] ticket acquired: session_etype={:?}, session_key_len={}",
        ticket.session_etype,
        ticket.session_key.len()
    );

    // ── 2. Connect to the broker ──
    let mut stream = tokio::net::TcpStream::connect(&bootstrap)
        .await
        .expect("connect to broker");
    eprintln!("[repro] connected to {bootstrap}");

    let correlation_id = 1001;

    // ── 3. SASL Handshake (GSSAPI), api_key=17, v1 ──
    let hs_req = SaslHandshakeRequest {
        mechanism: "GSSAPI".to_string(),
    };
    let hs_frame = hs_req
        .encode_frame(1, correlation_id, Some("reprobe".to_string()))
        .expect("encode SaslHandshakeRequest");
    write_frame(&mut stream, hs_frame)
        .await
        .expect("send handshake");
    let hs_resp_raw = read_frame(&mut stream).await.expect("read handshake resp");
    let (_hdr, hs_resp) =
        SaslHandshakeResponse::decode_frame(hs_resp_raw, 1).expect("decode SaslHandshakeResponse");
    assert_eq!(hs_resp.error_code, 0, "SaslHandshake should succeed");
    assert!(
        hs_resp.mechanisms.iter().any(|m| m == "GSSAPI"),
        "broker should advertise GSSAPI"
    );
    eprintln!("[repro] SaslHandshake OK (GSSAPI supported)");

    // ── 4. Build the AP-REQ GSS token and send it (SaslAuthenticate, api_key=36, v2) ──
    let ctime = krb5_gss::kerberos::util::utc_now_with_micros();
    let (ctime_str, cusec) = ctime;
    let cname = PrincipalName {
        name_type: 1,
        name_string: vec!["client".to_string()],
    };
    let opts = ApReqOptions {
        cname: &cname,
        crealm: "EXAMPLE.COM",
        ticket_der: &ticket.ticket_der,
        session_etype: ticket.session_etype,
        session_key: &ticket.session_key,
        ctime: &ctime_str,
        cusec,
        seq_number: Some(1),
        subkey: None,
    };
    let ap_req_token = build_ap_req_token(&opts).expect("build AP-REQ");

    let auth_req = SaslAuthenticateRequest {
        auth_bytes: Bytes::from(ap_req_token),
    };
    let auth_frame = auth_req
        .encode_frame(2, correlation_id + 1, Some("reprobe".to_string()))
        .expect("encode SaslAuthenticateRequest");
    write_frame(&mut stream, auth_frame)
        .await
        .expect("send SaslAuthenticate (AP-REQ)");

    let auth_resp_raw = read_frame(&mut stream)
        .await
        .expect("read authenticate resp");
    let (_hdr, auth_resp) = SaslAuthenticateResponse::decode_frame(auth_resp_raw, 2)
        .expect("decode SaslAuthenticateResponse");
    assert_eq!(auth_resp.error_code, 0, "SaslAuthenticate (AP-REQ) failed");
    let ap_rep = auth_resp.auth_bytes.to_vec();
    eprintln!("[repro] broker AP-REP token: {} bytes", ap_rep.len());

    // ── 5. Unwrap the GSS wrapper → AP-REP → enc-part ciphertext ──
    let inner = unwrap_gss_token(&ap_rep).expect("unwrap GSS InitialContextToken");
    let enc_part = decode_ap_rep(&inner).expect("decode AP-REP");
    eprintln!(
        "[repro] AP-REP enc-part etype={}, cipher_len={}",
        enc_part.etype,
        enc_part.cipher.len()
    );

    // Decrypt the enc-part with usage 12 (SunJGSS)
    let plain = crypto::decrypt(
        ticket.session_etype,
        &ticket.session_key,
        KEY_USAGE_AP_REP_ENC_PART,
        &enc_part.cipher,
    )
    .expect("decrypt AP-REP enc-part with usage 12");
    eprintln!(
        "[repro] decrypted enc-part plaintext: {} bytes",
        plain.len()
    );
    eprintln!(
        "[repro] plaintext head hex: {}",
        hex::encode(&plain[..plain.len().min(16)])
    );

    // ── 6. Reproduce: the plaintext indeed starts with the [APPLICATION 27] tag (0x7b) ──
    assert_eq!(
        plain[0], 0x7b,
        "broker plaintext should start with 0x7b ([APPLICATION 27] tag), got 0x{:02x}",
        plain[0]
    );
    assert_ne!(
        plain[0], 0x30,
        "the old parser expected 0x30 but the plaintext starts with 0x7b"
    );
    eprintln!(
        "[repro] >>> plaintext starts with 0x7b ([APPLICATION 27]); the old parser treats it as a bare SEQUENCE and fails"
    );

    // ── 7. Verify the fix: recursively strip the [APPLICATION 27] wrapper and parse the full plaintext in one pass ──
    let part =
        decode_enc_ap_rep_part(&plain).expect("must parse [APPLICATION 27]-wrapped EncAPRepPart");
    eprintln!(
        "[repro] >>> full plaintext parsed successfully: ctime={}, cusec={}",
        part.ctime, part.cusec
    );
    assert_eq!(part.ctime, ctime_str, "AP-REP ctime should echo client's");
    assert_eq!(part.cusec, cusec, "AP-REP cusec should echo client's");

    eprintln!(
        "[repro] SUCCESS: the broker (Java/SunJGSS) AP-REP enc-part plaintext starts with \
         [APPLICATION 27] (0x7b);\n        decode_enc_ap_rep_part strips the outer wrapper and \
         correctly parses the echoed ctime/cusec."
    );
    })
    .await;
}

/// User scenario: drive the full GSSAPI handshake directly with `GssClient` +
/// `step()` (instead of going through `kafka_client`).
///
/// After the fix (removing non-strict mode + actually parsing `[APPLICATION 27]`),
/// verify that **strict mutual authentication succeeds** against a real SunJGSS
/// broker — proving users do not fail authentication because of the "no
/// non-strict mode" rule.
#[tokio::test]
async fn user_scenario_b_direct_gssclient_passes() {
    run_with_timeout(async {
        common::compose::ensure(&common::compose::clusters::KERBEROS).await;
    let bootstrap = env_or("KAFKA_BOOTSTRAP_KERBEROS", "127.0.0.1:9096");
    let keytab_path = env_or(
        "KERBEROS_KEYTAB",
        "tests/fixtures/kerberos/keytabs/client.keytab",
    );
    let kdc_host = env_or("KERBEROS_KDC_HOST", "localhost");
    let kdc_port: u16 = std::env::var("KERBEROS_KDC_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8888);

    assert!(
        std::path::Path::new(&keytab_path).exists(),
        "keytab not found at {keytab_path}"
    );

    let creds = KerberosCredentials::new("client@EXAMPLE.COM")
        .with_keytab(&keytab_path)
        .with_realm("EXAMPLE.COM");

    // ── Drive the handshake directly with GssClient (user scenario B) ──
    let gss = GssClient::new(&creds, &kdc_host, kdc_port).expect("create GssClient");
    let mut ctx = gss
        .context_for("kafka/localhost")
        .await
        .expect("context_for");

    let mut stream = tokio::net::TcpStream::connect(&bootstrap)
        .await
        .expect("connect broker");
    let corr = 2001;

    // SASL Handshake (GSSAPI)
    let hs_req = SaslHandshakeRequest {
        mechanism: "GSSAPI".to_string(),
    };
    let hs_frame = hs_req
        .encode_frame(1, corr, Some("scenario_b".to_string()))
        .expect("encode handshake");
    write_frame(&mut stream, hs_frame)
        .await
        .expect("send handshake");
    let hs_raw = read_frame(&mut stream).await.expect("read handshake resp");
    let (_h, hs_resp) =
        SaslHandshakeResponse::decode_frame(hs_raw, 1).expect("decode handshake resp");
    assert_eq!(hs_resp.error_code, 0, "handshake should succeed");

    // ── Round 1: AP-REQ obtained via step(None), send it and receive AP-REP ──
    let ap_req = ctx
        .step(None)
        .expect("first step")
        .expect("first token (AP-REQ)");
    assert!(!ctx.is_complete(), "not complete after AP-REQ");

    let auth_req = SaslAuthenticateRequest {
        auth_bytes: Bytes::from(ap_req),
    };
    let auth_frame = auth_req
        .encode_frame(2, corr + 1, Some("scenario_b".to_string()))
        .expect("encode authenticate");
    write_frame(&mut stream, auth_frame)
        .await
        .expect("send authenticate (AP-REQ)");
    let auth_raw = read_frame(&mut stream)
        .await
        .expect("read authenticate resp");
    let (_h, auth_resp) =
        SaslAuthenticateResponse::decode_frame(auth_raw, 2).expect("decode authenticate resp");
    assert_eq!(
        auth_resp.error_code, 0,
        "authenticate (AP-REQ) should succeed"
    );
    let ap_rep = auth_resp.auth_bytes.to_vec();

    // ── Round 2: handle AP-REP (internally strictly verifies [APPLICATION 27] + ctime/cusec echo) ──
    let round2_token = ctx
        .step(Some(&ap_rep))
        .expect("handle AP-REP under strict verification");
    eprintln!(
        "[scenario_b] AP-REP handled OK, complete={}, next_len={}",
        ctx.is_complete(),
        round2_token.as_ref().map(|t| t.len()).unwrap_or(0)
    );
    let round2_req = SaslAuthenticateRequest {
        auth_bytes: round2_token.map(Bytes::from).unwrap_or_default(),
    };
    write_frame(
        &mut stream,
        round2_req
            .encode_frame(2, corr + 2, Some("scenario_b".to_string()))
            .expect("encode round2"),
    )
    .await
    .expect("send round2");
    let round2_raw = read_frame(&mut stream).await.expect("read round2 resp");
    let (_h, round2_resp) =
        SaslAuthenticateResponse::decode_frame(round2_raw, 2).expect("decode round2 resp");
    assert_eq!(round2_resp.error_code, 0, "round2 should succeed");

    // ── Round 3: WRAP exchange ──
    let wrap_challenge = round2_resp.auth_bytes.to_vec();
    if !wrap_challenge.is_empty() {
        let final_token = ctx
            .step(Some(&wrap_challenge))
            .expect("handle WRAP challenge under strict verification");
        let final_req = SaslAuthenticateRequest {
            auth_bytes: final_token.map(Bytes::from).unwrap_or_default(),
        };
        write_frame(
            &mut stream,
            final_req
                .encode_frame(2, corr + 3, Some("scenario_b".to_string()))
                .expect("encode final"),
        )
        .await
        .expect("send final");
        let final_raw = read_frame(&mut stream).await.expect("read final resp");
        let (_h, final_resp) =
            SaslAuthenticateResponse::decode_frame(final_raw, 2).expect("decode final resp");
        assert_eq!(final_resp.error_code, 0, "final round should succeed");
    }

    assert!(
        ctx.is_complete(),
        "context must be established after strict AP-REP verification"
    );
    eprintln!(
        "[scenario_b] SUCCESS: direct GssClient path authenticated against the real broker under strict verification"
    );
    })
    .await;
}

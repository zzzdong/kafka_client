use super::*;

#[test]
fn wrap_unwrap_rejects_ec_mismatch_without_panicking() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let token = gss_wrap_token(etype, &key, 1, 1024, 7).unwrap();

    for bogus_ec in [1u16, u16::MAX] {
        let mut tampered = token.clone();
        tampered[4..6].copy_from_slice(&bogus_ec.to_be_bytes());
        assert!(gss_unwrap_wrap_token(etype, &key, &tampered).is_err());
    }
}

/// 验证保密性 WRAP token 的解包 (RFC 4121 §4.2.2)。
///
/// 保密性模式下，payload 被 AES-CTS 加密，embedded header 嵌入密文末尾。
#[test]
fn confidential_wrap_unwrap_roundtrip() {
    let etype = Etype::Aes256CtsHmacSha196;
    let session_key = vec![0x42u8; 32];
    let payload = vec![0u8, 0x10, 0x00, 0x00]; // QOP=0, max_buf=1MB
    let seq_num: u64 = 42;

    // 模拟 acceptor 发送保密性 WRAP token
    let conf_wrap = simulate_server_wrap_confidential(etype, &session_key, &payload, seq_num);

    // 验证 token 格式
    assert_eq!(&conf_wrap[..2], &[0x05, 0x04], "TOK_ID should be 0x0504");
    assert_eq!(
        conf_wrap[2], 0x03,
        "flags should be ACCEPTOR | CONFIDENTIAL"
    );
    assert_eq!(conf_wrap[3], 0xFF, "filler should be 0xFF");

    // 解包保密性 WRAP token
    let (dec_payload, dec_seq) = gss_unwrap_wrap_token(etype, &session_key, &conf_wrap).unwrap();

    // 验证解包结果
    assert_eq!(dec_payload, payload, "payload should match");
    assert_eq!(dec_seq, seq_num, "sequence number should match");
}

/// 验证保密性 WRAP token 的序列号校验 (防重放)。
#[test]
fn confidential_wrap_replay_detection() {
    let etype = Etype::Aes256CtsHmacSha196;
    let session_key = vec![0x42u8; 32];
    let payload = vec![0u8, 0x10, 0x00, 0x00];

    let cname = PrincipalName {
        name_type: 1,
        name_string: vec!["client".into()],
    };
    let ticket = fake_ticket();
    let acquired = AcquiredTicket {
        ticket_der: ticket,
        session_etype: etype,
        session_key: session_key.clone(),
        cname: cname.clone(),
        crealm: "EXAMPLE.COM".into(),
        endtime: "20260717000000Z".into(),
    };

    let mut ctx = NativeGssContext::from_acquired(acquired);

    // 完成握手进入 Established 状态
    let token = ctx.initial_token().unwrap();
    let (_t, enc_auth) = unwrap_ap_req_token(&token).unwrap();
    let plain =
        crypto::decrypt(etype, &session_key, KEY_USAGE_AP_REQ_AUTH, &enc_auth.cipher).unwrap();
    let auth = decode_authenticator(&plain).unwrap();
    let server_token = simulate_server_ap_rep(etype, &session_key, &auth.ctime, auth.cusec, true);
    ctx.handle_challenge(&server_token).unwrap();
    let acceptor_wrap = simulate_server_wrap(etype, &session_key);
    ctx.handle_challenge(&acceptor_wrap).unwrap();
    assert!(ctx.is_complete());

    // 首次 unwrap 保密性 WRAP (seq=10)
    let wrap1 = simulate_server_wrap_confidential(etype, &session_key, &payload, 10);
    let result1 = ctx.unwrap(&wrap1);
    assert!(result1.is_ok(), "first unwrap should succeed");

    // 重放攻击: 再次发送 seq=10 应被拒绝
    let wrap_replay = simulate_server_wrap_confidential(etype, &session_key, &payload, 10);
    let result_replay = ctx.unwrap(&wrap_replay);
    assert!(
        result_replay.is_err(),
        "replay of seq=10 should be rejected"
    );

    // 乱序: seq=5 < 当前基线 11 应被拒绝
    let wrap_old = simulate_server_wrap_confidential(etype, &session_key, &payload, 5);
    let result_old = ctx.unwrap(&wrap_old);
    assert!(result_old.is_err(), "out-of-order seq=5 should be rejected");

    // 正常递增: seq=11 应成功
    let wrap2 = simulate_server_wrap_confidential(etype, &session_key, &payload, 11);
    let result2 = ctx.unwrap(&wrap2);
    assert!(result2.is_ok(), "seq=11 should succeed");
}

/// 验证保密性 WRAP token 的密钥错误检测。
#[test]
fn confidential_wrap_wrong_key_detected() {
    let etype = Etype::Aes256CtsHmacSha196;
    let session_key = vec![0x42u8; 32];
    let wrong_key = vec![0x99u8; 32];
    let payload = vec![0u8, 0x10, 0x00, 0x00];

    // 用正确密钥加密
    let conf_wrap = simulate_server_wrap_confidential(etype, &session_key, &payload, 1);

    // 用错误密钥解密应失败 (embedded header 校验失败)
    let result = gss_unwrap_wrap_token(etype, &wrong_key, &conf_wrap);
    assert!(result.is_err(), "decryption with wrong key should fail");
}

/// 验证 AES-128 保密性 WRAP 也能正常工作。
#[test]
fn confidential_wrap_aes128_roundtrip() {
    let etype = Etype::Aes128CtsHmacSha196;
    let session_key = vec![0x11u8; 16]; // AES-128 密钥 16 字节
    let payload = vec![0u8, 0x08, 0x00, 0x00]; // QOP=0, max_buf=512KB
    let seq_num: u64 = 100;

    let conf_wrap = simulate_server_wrap_confidential(etype, &session_key, &payload, seq_num);
    let (dec_payload, dec_seq) = gss_unwrap_wrap_token(etype, &session_key, &conf_wrap).unwrap();

    assert_eq!(dec_payload, payload);
    assert_eq!(dec_seq, seq_num);
}

// ==================== MIC Token (RFC 4121 §4.2.6.1) ====================

/// MIC token creation and verification roundtrip (initiator, non-acceptor).
#[test]
fn mic_token_initiator_roundtrip() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let data = b"hello world";
    let seq: u64 = 5;

    let tok = gss_mic_token(etype, &key, data, seq, false /* initiator */).unwrap();
    assert_eq!(&tok[..2], &[0x04, 0x04], "MIC TOK_ID should be 0x0404");
    assert_eq!(tok[2], 0x00, "initiator MIC flags should be 0x00");
    assert_eq!(
        &tok[3..8],
        &[0xFF; 5],
        "MIC filler should be 5 bytes of 0xFF"
    );
    // Verify (recompute checksum)
    let seq = verify_gss_mic_token(etype, &key, &tok, data, false).unwrap();
    assert_eq!(seq, 5);
}

/// MIC token with acceptor flag.
#[test]
fn mic_token_acceptor_roundtrip() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let data = b"test data";
    let seq: u64 = 42;

    let tok = gss_mic_token(etype, &key, data, seq, true /* acceptor */).unwrap();
    assert_eq!(tok[2], 0x01, "acceptor MIC flags should be 0x01");
    let seq = verify_gss_mic_token(etype, &key, &tok, data, true).unwrap();
    assert_eq!(seq, 42);
}

/// MIC token with wrong role must fail.
#[test]
fn mic_token_wrong_role_rejected() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let data = b"secret";
    let tok = gss_mic_token(etype, &key, data, 1, false /* initiator */).unwrap();
    // Verify as if sent by acceptor → should fail (flags mismatch)
    assert!(verify_gss_mic_token(etype, &key, &tok, data, true).is_err());
}

/// MIC token with wrong key must fail.
#[test]
fn mic_token_wrong_key_rejected() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let wrong_key = vec![0x99u8; 32];
    let data = b"test";
    let tok = gss_mic_token(etype, &key, data, 1, false).unwrap();
    assert!(verify_gss_mic_token(etype, &wrong_key, &tok, data, false).is_err());
}

/// MIC token with AES128.
#[test]
fn mic_token_aes128_roundtrip() {
    let etype = Etype::Aes128CtsHmacSha196;
    let key = vec![0x11u8; 16];
    let data = b"AES-128 test";
    let tok = gss_mic_token(etype, &key, data, 100, false).unwrap();
    assert_eq!(&tok[..2], &[0x04, 0x04]);
    let seq = verify_gss_mic_token(etype, &key, &tok, data, false).unwrap();
    assert_eq!(seq, 100);
}

// ==================== Confidential GSS_Wrap Generation ====================

/// Confidential wrap roundtrip: generate → unwrap (initiator).
#[test]
fn confidential_wrap_generate_roundtrip() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let payload = b"confidential payload data";
    let seq: u64 = 7;

    let tok =
        gss_wrap_token_confidential(etype, &key, payload, seq, false /* initiator */).unwrap();
    assert_eq!(&tok[..2], &[0x05, 0x04], "WRAP TOK_ID should be 0x0504");
    assert_eq!(tok[2], 0x02, "initiator confidential flags should be 0x02");
    assert_eq!(tok[3], 0xFF, "filler should be 0xFF");

    let (dec_payload, dec_seq) = gss_unwrap_wrap_token(etype, &key, &tok).unwrap();
    assert_eq!(
        dec_payload, payload,
        "decrypted payload should match original"
    );
    assert_eq!(dec_seq, seq, "sequence number should match");
}

/// Confidential wrap roundtrip (acceptor role).
#[test]
fn confidential_wrap_acceptor_roundtrip() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let payload = b"acceptor confidential data";
    let seq: u64 = 42;

    let tok = gss_wrap_token_confidential(etype, &key, payload, seq, true /* acceptor */).unwrap();
    assert_eq!(tok[2], 0x03, "acceptor confidential flags should be 0x03");

    let (dec_payload, dec_seq) = gss_unwrap_wrap_token(etype, &key, &tok).unwrap();
    assert_eq!(dec_payload, payload);
    assert_eq!(dec_seq, seq);
}

/// Confidential wrap: wrong key must fail.
#[test]
fn confidential_wrap_generate_wrong_key() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let wrong_key = vec![0x99u8; 32];
    let payload = b"test payload";
    let tok = gss_wrap_token_confidential(etype, &key, payload, 1, false).unwrap();

    let result = gss_unwrap_wrap_token(etype, &wrong_key, &tok);
    assert!(result.is_err(), "unwrapping with wrong key should fail");
}

/// Confidential wrap with AES128.
#[test]
fn confidential_wrap_generate_aes128() {
    let etype = Etype::Aes128CtsHmacSha196;
    let key = vec![0x11u8; 16];
    let payload = b"AES-128 confidential payload";
    let tok = gss_wrap_token_confidential(etype, &key, payload, 1, false).unwrap();
    let (dec_payload, _) = gss_unwrap_wrap_token(etype, &key, &tok).unwrap();
    assert_eq!(dec_payload, payload);
}

// ==================== GSS_Wrap_size_limit ====================

#[test]
fn wrap_size_limit_nonconfidential() {
    let limit = gss_wrap_size_limit(Etype::Aes256CtsHmacSha196, false, 1000);
    assert_eq!(limit, 1000 - 28);
}

#[test]
fn wrap_size_limit_confidential() {
    let limit = gss_wrap_size_limit(Etype::Aes256CtsHmacSha196, true, 1000);
    assert_eq!(limit, 1000 - 48);
}

#[test]
fn wrap_size_limit_too_small_returns_zero() {
    assert_eq!(
        gss_wrap_size_limit(Etype::Aes256CtsHmacSha196, false, 10),
        0
    );
    assert_eq!(gss_wrap_size_limit(Etype::Aes256CtsHmacSha196, true, 10), 0);
}

#[test]
fn mic_replay_and_out_of_order_rejected() {
    let (mut ctx, etype, key) = test_context();
    let data1 = b"message-1";
    let mic1 = gss_mic_token(etype, &key, data1, 1, true).unwrap();
    assert_eq!(ctx.verify_mic_token(&mic1, data1).unwrap(), 1);

    // 同一个 MIC token 第二次验证：验签本身通过，但 SND_SEQ 已回放 → 必须失败。
    let err = ctx.verify_mic_token(&mic1, data1).unwrap_err();
    assert!(
        matches!(err, KerberosError::Gss(_)),
        "replayed MIC must fail as a GSS error, got {err:?}"
    );

    // 乱序（比当前基线更旧）的序号 → 必须失败。
    let old = gss_mic_token(etype, &key, b"old", 0, true).unwrap();
    assert!(ctx.verify_mic_token(&old, b"old").is_err());

    // 正常递增 → 成功。
    let data2 = b"message-2";
    let mic2 = gss_mic_token(etype, &key, data2, 2, true).unwrap();
    assert_eq!(ctx.verify_mic_token(&mic2, data2).unwrap(), 2);

    // 验签失败（数据被篡改）不得消耗序号：之后同序号的有效 token 仍能通过。
    let data3 = b"message-3";
    let mic3 = gss_mic_token(etype, &key, data3, 3, true).unwrap();
    assert!(ctx.verify_mic_token(&mic3, b"tampered").is_err());
    assert_eq!(ctx.verify_mic_token(&mic3, data3).unwrap(), 3);
}

#[test]
fn mic_accepts_forward_gaps_but_not_backwards() {
    let (mut ctx, etype, key) = test_context();
    // 跳号（acceptor 发 1、3、4……）允许：只要求严格递增。
    let mic5 = gss_mic_token(etype, &key, b"five", 5, true).unwrap();
    assert_eq!(ctx.verify_mic_token(&mic5, b"five").unwrap(), 5);
    let mic4 = gss_mic_token(etype, &key, b"four", 4, true).unwrap();
    assert!(ctx.verify_mic_token(&mic4, b"four").is_err());
    let mic6 = gss_mic_token(etype, &key, b"six", 6, true).unwrap();
    assert_eq!(ctx.verify_mic_token(&mic6, b"six").unwrap(), 6);
}

#[test]
fn non_confidential_wrap_replay_and_reorder_rejected() {
    let (mut ctx, etype, key) = established_context();
    let payload = [0u8, 0x10, 0x00, 0x00];

    let wrap10 = simulate_server_wrap_payload(etype, &key, &payload, 10);
    assert!(ctx.unwrap(&wrap10).is_ok(), "seq=10 should be accepted");

    // 回放：相同 seq 的 token 必须被拒绝。
    let replay = simulate_server_wrap_payload(etype, &key, &payload, 10);
    assert!(ctx.unwrap(&replay).is_err(), "replayed wrap must fail");

    // 乱序：更旧的 seq 必须被拒绝。
    let old = simulate_server_wrap_payload(etype, &key, &payload, 9);
    assert!(ctx.unwrap(&old).is_err(), "out-of-order wrap must fail");

    // 正常递增必须成功。
    let wrap11 = simulate_server_wrap_payload(etype, &key, &payload, 11);
    assert!(ctx.unwrap(&wrap11).is_ok(), "seq=11 should be accepted");
}

#[test]
fn wrap_and_mic_share_receive_sequence() {
    let (mut ctx, etype, key) = test_context();
    let payload = [0u8, 0x10, 0x00, 0x00];

    // MIC seq=3 消耗接收序号（seq_recv 变为 4）。
    let mic = gss_mic_token(etype, &key, b"mic", 3, true).unwrap();
    assert_eq!(ctx.verify_mic_token(&mic, b"mic").unwrap(), 3);

    // 同一 SND_SEQ 空间上的 WRAP token 复用 seq=3 → 回放，必须失败。
    let wrap3 = simulate_server_wrap_payload(etype, &key, &payload, 3);
    assert!(
        ctx.unwrap(&wrap3).is_err(),
        "WRAP reusing a consumed SND_SEQ must be rejected"
    );

    // seq=4 正常推进 → 成功。
    let wrap4 = simulate_server_wrap_payload(etype, &key, &payload, 4);
    assert!(ctx.unwrap(&wrap4).is_ok());
    // 随后 MIC seq=5 → 成功（共享同一接收序号）。
    let mic5 = gss_mic_token(etype, &key, b"mic5", 5, true).unwrap();
    assert!(ctx.verify_mic_token(&mic5, b"mic5").is_ok());
}

#[test]
fn sequence_number_exhaustion_fails_closed() {
    let (mut ctx, etype, key) = test_context();

    // 发送侧：u64::MAX 之后再 +1 必须报错而不是回绕。
    ctx.seq_send = u64::MAX;
    assert!(ctx.mic_token(b"data").is_err());
    assert!(ctx.wrap_next(0, 0x100000).is_err());

    // 接收侧：seq=u64::MAX 本身可验签，但 seq+1 溢出 → 拒绝（fail closed）。
    let tok = gss_mic_token(etype, &key, b"data", u64::MAX, true).unwrap();
    assert!(ctx.verify_mic_token(&tok, b"data").is_err());
}

use super::*;

/// 验证新的 `initial_token` / `handle_challenge` API 的 mock 上下文。
struct MockGssContext {
    initial_called: bool,
    rounds: usize,
    max: usize,
}

impl GssContext for MockGssContext {
    fn initial_token(&mut self) -> Result<Vec<u8>> {
        self.initial_called = true;
        Ok(vec![]) // 空 token，仅用于验证流程
    }

    fn handle_challenge(&mut self, _challenge: &[u8]) -> Result<Option<Vec<u8>>> {
        assert!(self.initial_called, "handle_challenge before initial_token");
        self.rounds += 1;
        if self.rounds > self.max {
            Ok(None)
        } else {
            Ok(Some(vec![0xAA; 8]))
        }
    }

    fn is_complete(&self) -> bool {
        self.rounds > self.max
    }
}

#[test]
fn gss_handshake_loop() {
    let mut ctx = MockGssContext {
        initial_called: false,
        rounds: 0,
        max: 0, // 单轮：initial → handle → 收尾
    };

    // 1. initial_token → send to acceptor
    let first = ctx.initial_token().unwrap();
    assert_eq!(first, vec![]);

    // 2. handle server challenge → None => context complete
    let result = ctx.handle_challenge(&[0x01, 0x02, 0x03, 0x04]).unwrap();
    assert!(result.is_none());
    assert!(ctx.is_complete());
}

/// 端到端验证 NativeGssContext：完整 3 轮握手 initial_token → AP-REP → WRAP。
#[test]
fn native_gss_initial_and_handle() {
    let cname = PrincipalName {
        name_type: 1,
        name_string: vec!["client".into()],
    };
    let ticket = fake_ticket();
    let session_key = vec![0x42u8; 32];
    let etype = Etype::Aes256CtsHmacSha196;

    let acquired = AcquiredTicket {
        ticket_der: ticket,
        session_etype: etype,
        session_key: session_key.clone(),
        cname: cname.clone(),
        crealm: "EXAMPLE.COM".into(),
        endtime: "20260717000000Z".into(),
    };

    let mut ctx = NativeGssContext::from_acquired(acquired);

    // 1. initial_token → AP-REQ
    let token = ctx.initial_token().unwrap();
    // GSS InitialContextToken 格式: 以 [APPLICATION 0] (0x60) 开头
    assert_eq!(
        token[0], 0x60,
        "token should start with GSS [APPLICATION 0]"
    );
    assert!(!ctx.is_complete());

    // 2. 从 token 中提取 Authenticator 时间戳用于模拟 server AP-REP
    let (_ticket, enc_auth) = unwrap_ap_req_token(&token).unwrap();
    let plain =
        crypto::decrypt(etype, &session_key, KEY_USAGE_AP_REQ_AUTH, &enc_auth.cipher).unwrap();
    let auth = decode_authenticator(&plain).unwrap();
    let server_token = simulate_server_ap_rep(etype, &session_key, &auth.ctime, auth.cusec, true);

    // 3. handle_challenge(AP-REP) → Some(empty) → 表示需要发送空 token 进入 WRAP 轮
    let round2_resp = ctx.handle_challenge(&server_token).unwrap();
    assert!(
        round2_resp.is_some(),
        "round 2 should return empty token for WRAP exchange"
    );
    assert_eq!(
        round2_resp.unwrap(),
        Vec::<u8>::new(),
        "round 2 should return empty token"
    );
    assert!(!ctx.is_complete());

    // 4. 模拟 acceptor 的 GSS_WRAP token (non-confidential)
    //    构建 acceptor wrap token: [QOP=0, max_buf=0x100000]
    let acceptor_wrap = simulate_server_wrap(etype, &session_key);
    let round3_resp = ctx.handle_challenge(&acceptor_wrap).unwrap();
    assert!(
        round3_resp.is_some(),
        "round 3 should return client WRAP token"
    );
    assert!(
        !round3_resp.unwrap().is_empty(),
        "client WRAP should not be empty"
    );
    assert!(ctx.is_complete());
    assert_eq!(ctx.authorized_principal(), Some("client@EXAMPLE.COM"));
}

/// 验证标准 GSS 循环 (`step`) 驱动完整 3 轮握手, 与 `initial_token`/`handle_challenge` 等价。
#[test]
fn step_unified_handshake() {
    let cname = PrincipalName {
        name_type: 1,
        name_string: vec!["client".into()],
    };
    let ticket = fake_ticket();
    let session_key = vec![0x42u8; 32];
    let etype = Etype::Aes256CtsHmacSha196;

    let acquired = AcquiredTicket {
        ticket_der: ticket,
        session_etype: etype,
        session_key: session_key.clone(),
        cname: cname.clone(),
        crealm: "EXAMPLE.COM".into(),
        endtime: "20260717000000Z".into(),
    };

    let mut ctx = NativeGssContext::from_acquired(acquired);

    // 1. step(None) → 首个 AP-REQ token
    let token = ctx
        .step(None)
        .unwrap()
        .expect("first step must emit a token");
    assert_eq!(
        token[0], 0x60,
        "token should start with GSS [APPLICATION 0]"
    );

    // 2. 从 token 提取时间戳, 模拟 acceptor AP-REP
    let (_t, enc_auth) = unwrap_ap_req_token(&token).unwrap();
    let plain =
        crypto::decrypt(etype, &session_key, KEY_USAGE_AP_REQ_AUTH, &enc_auth.cipher).unwrap();
    let auth = decode_authenticator(&plain).unwrap();
    let server_token = simulate_server_ap_rep(etype, &session_key, &auth.ctime, auth.cusec, true);

    // 3. step(Some(AP-REP)) → 空 token (进入 WRAP 轮)
    let r2 = ctx
        .step(Some(&server_token))
        .unwrap()
        .expect("wrap round expected");
    assert!(r2.is_empty());

    // 4. step(Some(WRAP)) → 客户端 WRAP token, 上下文建立
    let acceptor_wrap = simulate_server_wrap(etype, &session_key);
    let r3 = ctx.step(Some(&acceptor_wrap)).unwrap();
    assert!(r3.is_some());
    assert!(ctx.is_complete());
    assert_eq!(ctx.authorized_principal(), Some("client@EXAMPLE.COM"));

    // per-message: 客户端 wrap 生成 INITIATOR_SEAL token (形状校验)
    let out = ctx.wrap(0, 0x100000, 1).unwrap();
    assert_eq!(&out[..2], &[0x05, 0x04]); // TOK_ID
    assert_eq!(out[2], 0x00); // flags: initiator, non-confidential

    // per-message: 客户端 unwrap 校验 acceptor 发来的 WRAP token (ACCEPTOR_SEAL)
    let acceptor_wrap = simulate_server_wrap(etype, &session_key);
    let payload = ctx.unwrap(&acceptor_wrap).unwrap();
    assert_eq!(&payload[..1], &[0]); // QOP=0
    assert_eq!(
        u32::from_be_bytes([0, payload[1], payload[2], payload[3]]),
        0x100000
    );
}

/// NativeGssContext: wrap_next auto-increments seq numbers.
#[test]
fn native_gss_wrap_next_auto_seq() {
    let cname = PrincipalName {
        name_type: 1,
        name_string: vec!["client".into()],
    };
    let ticket = fake_ticket();
    let session_key = vec![0x42u8; 32];
    let etype = Etype::Aes256CtsHmacSha196;

    let acquired = AcquiredTicket {
        ticket_der: ticket,
        session_etype: etype,
        session_key: session_key.clone(),
        cname: cname.clone(),
        crealm: "EXAMPLE.COM".into(),
        endtime: "20260717000000Z".into(),
    };
    let mut ctx = NativeGssContext::from_acquired(acquired);

    // First wrap
    let tok1 = ctx.wrap_next(0, 0x100000).unwrap();
    // Second wrap — seq should auto-increment
    let tok2 = ctx.wrap_next(0, 0x100000).unwrap();

    // Seq numbers should be different (tok2's seq > tok1's seq)
    let seq1 = u64::from_be_bytes([
        tok1[8], tok1[9], tok1[10], tok1[11], tok1[12], tok1[13], tok1[14], tok1[15],
    ]);
    let seq2 = u64::from_be_bytes([
        tok2[8], tok2[9], tok2[10], tok2[11], tok2[12], tok2[13], tok2[14], tok2[15],
    ]);
    assert_eq!(seq2, seq1 + 1, "wrap_next should auto-increment seq number");
}

/// NativeGssContext: mic_token auto-increments seq numbers.
#[test]
fn native_gss_mic_token_auto_seq() {
    let cname = PrincipalName {
        name_type: 1,
        name_string: vec!["client".into()],
    };
    let ticket = fake_ticket();
    let session_key = vec![0x42u8; 32];
    let etype = Etype::Aes256CtsHmacSha196;

    let acquired = AcquiredTicket {
        ticket_der: ticket,
        session_etype: etype,
        session_key: session_key.clone(),
        cname: cname.clone(),
        crealm: "EXAMPLE.COM".into(),
        endtime: "20260717000000Z".into(),
    };
    let mut ctx = NativeGssContext::from_acquired(acquired);

    let tok1 = ctx.mic_token(b"data1").unwrap();
    let tok2 = ctx.mic_token(b"data2").unwrap();
    let seq1 = u64::from_be_bytes([
        tok1[8], tok1[9], tok1[10], tok1[11], tok1[12], tok1[13], tok1[14], tok1[15],
    ]);
    let seq2 = u64::from_be_bytes([
        tok2[8], tok2[9], tok2[10], tok2[11], tok2[12], tok2[13], tok2[14], tok2[15],
    ]);
    assert_eq!(seq2, seq1 + 1, "mic_token should auto-increment seq number");
}

// ==================== GSS_Context_time ====================

#[test]
fn context_time_returns_positive() {
    let cname = PrincipalName {
        name_type: 1,
        name_string: vec!["client".into()],
    };
    let ticket = fake_ticket();
    let session_key = vec![0x42u8; 32];
    let acquired = AcquiredTicket {
        ticket_der: ticket,
        session_etype: Etype::Aes256CtsHmacSha196,
        session_key: session_key.clone(),
        cname: cname.clone(),
        crealm: "EXAMPLE.COM".into(),
        endtime: "20270617000000Z".into(), // far future
    };
    let ctx = NativeGssContext::from_acquired(acquired);
    let t = ctx.context_time().unwrap();
    assert!(
        t > 3600 * 24 * 30,
        "context_time should be > 30 days for a far-future ticket"
    );
}

#[test]
fn context_time_expired_returns_zero() {
    let cname = PrincipalName {
        name_type: 1,
        name_string: vec!["client".into()],
    };
    let ticket = fake_ticket();
    let session_key = vec![0x42u8; 32];
    let acquired = AcquiredTicket {
        ticket_der: ticket,
        session_etype: Etype::Aes256CtsHmacSha196,
        session_key: session_key.clone(),
        cname: cname.clone(),
        crealm: "EXAMPLE.COM".into(),
        endtime: "20200101000000Z".into(), // expired long ago
    };
    let ctx = NativeGssContext::from_acquired(acquired);
    assert_eq!(ctx.context_time().unwrap(), 0);
}

// ==================== context_flags / current_etype ====================

#[test]
fn context_flags_returns_expected_values() {
    let cname = PrincipalName {
        name_type: 1,
        name_string: vec!["client".into()],
    };
    let ticket = fake_ticket();
    let session_key = vec![0x42u8; 32];
    let acquired = AcquiredTicket {
        ticket_der: ticket,
        session_etype: Etype::Aes256CtsHmacSha196,
        session_key: session_key.clone(),
        cname: cname.clone(),
        crealm: "EXAMPLE.COM".into(),
        endtime: "20260717000000Z".into(),
    };
    let ctx = NativeGssContext::from_acquired(acquired);
    assert_eq!(ctx.context_flags(), 2 | 4 | 8 | 32);
    assert_eq!(ctx.current_etype(), Etype::Aes256CtsHmacSha196);
}

// ==================== wrap_size_limit on NativeGssContext ====================

#[test]
fn native_wrap_size_limit_delegates() {
    let cname = PrincipalName {
        name_type: 1,
        name_string: vec!["client".into()],
    };
    let ticket = fake_ticket();
    let session_key = vec![0x42u8; 32];
    let acquired = AcquiredTicket {
        ticket_der: ticket,
        session_etype: Etype::Aes256CtsHmacSha196,
        session_key: session_key.clone(),
        cname: cname.clone(),
        crealm: "EXAMPLE.COM".into(),
        endtime: "20260717000000Z".into(),
    };
    let ctx = NativeGssContext::from_acquired(acquired);
    assert_eq!(ctx.wrap_size_limit(false, 500), 500 - 28);
    assert_eq!(ctx.wrap_size_limit(true, 500), 500 - 48);
}

// ==================== Subkey generation (with_subkey) ====================

#[test]
fn subkey_generated_in_initial_token() {
    let cname = PrincipalName {
        name_type: 1,
        name_string: vec!["client".into()],
    };
    let ticket = fake_ticket();
    let session_key = vec![0x42u8; 32];
    let etype = Etype::Aes256CtsHmacSha196;
    let acquired = AcquiredTicket {
        ticket_der: ticket,
        session_etype: etype,
        session_key: session_key.clone(),
        cname: cname.clone(),
        crealm: "EXAMPLE.COM".into(),
        endtime: "20260717000000Z".into(),
    };
    let mut ctx = NativeGssContext::from_acquired(acquired).with_subkey();
    let token = ctx.initial_token().unwrap();
    // Verify AP-REQ contains a subkey in the authenticator
    let (_t, enc_auth) = unwrap_ap_req_token(&token).unwrap();
    let plain =
        crypto::decrypt(etype, &session_key, KEY_USAGE_AP_REQ_AUTH, &enc_auth.cipher).unwrap();
    let auth = crate::kerberos::asn1::decode_authenticator(&plain).unwrap();
    assert!(
        auth.subkey.is_some(),
        "with_subkey should include subkey in authenticator"
    );
}

// ==================== random_key (crypto) ====================

#[test]
fn crypto_random_key_aes256() {
    let key = crypto::random_key(Etype::Aes256CtsHmacSha196).unwrap();
    assert_eq!(key.len(), 32);
}

#[test]
fn crypto_random_key_aes128() {
    let key = crypto::random_key(Etype::Aes128CtsHmacSha196).unwrap();
    assert_eq!(key.len(), 16);
}

#[test]
fn crypto_random_key_is_random() {
    let k1 = crypto::random_key(Etype::Aes256CtsHmacSha196).unwrap();
    let k2 = crypto::random_key(Etype::Aes256CtsHmacSha196).unwrap();
    assert_ne!(k1, k2, "two random keys must differ");
}

#[test]
fn wrap_negotiation_rejects_short_payload_without_panicking() {
    // 走到 AwaitingWrap 状态：AP-REP 已通过，等待 acceptor 的协商 WRAP token。
    let (mut ctx, etype, key) = test_context();
    let token = ctx.initial_token().unwrap();
    let (_ticket, enc_auth) = unwrap_ap_req_token(&token).unwrap();
    let plain = crypto::decrypt(etype, &key, KEY_USAGE_AP_REQ_AUTH, &enc_auth.cipher).unwrap();
    let auth = decode_authenticator(&plain).unwrap();
    let server_token = simulate_server_ap_rep(etype, &key, &auth.ctime, auth.cusec, true);
    ctx.handle_challenge(&server_token).unwrap();

    // payload 为空（< 4 字节）的合法 WRAP token：旧代码会 `payload[0]` panic。
    let short = simulate_server_wrap_payload(etype, &key, &[], 1);
    let err = ctx.handle_challenge(&short).unwrap_err();
    assert!(
        matches!(err, KerberosError::Gss(_)),
        "short WRAP payload must produce a GSS error, got {err:?}"
    );
}

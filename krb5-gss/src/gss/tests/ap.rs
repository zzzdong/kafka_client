use super::*;

#[test]
fn ap_req_build_and_unwrap() {
    let ticket = fake_ticket();
    let (etype, key) = fake_session();
    let cname = PrincipalName {
        name_type: 1,
        name_string: vec!["client".to_string()],
    };
    let ctime = "20260713".to_string() + "101112Z";
    let opts = ApReqOptions {
        cname: &cname,
        crealm: "EXAMPLE.COM",
        ticket_der: &ticket,
        session_etype: etype,
        session_key: &key,
        ctime: &ctime,
        cusec: 654321,
        seq_number: Some(7),
        subkey: None,
    };
    let token = build_ap_req_token(&opts).unwrap();
    // GSS InitialContextToken 格式: [APPLICATION 0] (0x60) 开头
    assert_eq!(
        token[0], 0x60,
        "token should start with GSS [APPLICATION 0]"
    );
    let (dec_ticket, enc_auth) = unwrap_ap_req_token(&token).unwrap();
    assert_eq!(dec_ticket.realm, "EXAMPLE.COM");
    assert_eq!(enc_auth.etype, 18);
    let plain = crypto::decrypt(etype, &key, KEY_USAGE_AP_REQ_AUTH, &enc_auth.cipher).unwrap();
    let auth = decode_authenticator(&plain).unwrap();
    assert_eq!(auth.cname.name_string, vec!["client".to_string()]);
    assert_eq!(auth.ctime, ctime);
    assert_eq!(auth.cusec, 654321);
    assert_eq!(auth.seq_number, Some(7));
    // 验证 checksum 存在 (GSS channel binding)
    assert!(
        auth.cksum.is_some(),
        "authenticator should have GSS checksum"
    );
}

#[test]
fn ap_rep_verify_roundtrip() {
    let (etype, key) = fake_session();
    let ctime = "20260713".to_string() + "101112Z";
    let cusec = 654321;
    // 无前缀 (本 crate 自测布局)
    let server_token = simulate_server_ap_rep(etype, &key, &ctime, cusec, false);
    verify_ap_rep_token(&server_token, etype, &key, &ctime, cusec).unwrap();
    // SunJGSS 前缀布局 (真实 Kafka broker)
    let server_token = simulate_server_ap_rep(etype, &key, &ctime, cusec, true);
    verify_ap_rep_token(&server_token, etype, &key, &ctime, cusec).unwrap();
    assert!(verify_ap_rep_token(&server_token, etype, &key, "20260713", cusec).is_err());
}

/// 严格验证: 正确的密钥 + SunJGSS/无前缀布局 → 通过。
#[test]
fn ap_rep_verify_strict_success() {
    let (etype, key) = fake_session();
    let ctime = "20260713".to_string() + "101112Z";
    let cusec = 654321;
    // SunJGSS 前缀布局 (真实 Kafka broker, usage 12)
    let server_token = simulate_server_ap_rep(etype, &key, &ctime, cusec, true);
    verify_ap_rep_token(&server_token, etype, &key, &ctime, cusec).unwrap();
    // 无前缀 (自测布局)
    let server_token = simulate_server_ap_rep(etype, &key, &ctime, cusec, false);
    verify_ap_rep_token(&server_token, etype, &key, &ctime, cusec).unwrap();
}

/// 严格验证: 错误的密钥 → HMAC 校验失败 → 拒绝。
#[test]
fn ap_rep_verify_strict_wrong_key_rejected() {
    let (etype, key) = fake_session();
    let wrong_key = vec![0x99u8; 32];
    let ctime = "20260713".to_string() + "101112Z";
    let cusec = 654321;
    let server_token = simulate_server_ap_rep(etype, &key, &ctime, cusec, true);
    // 用错误密钥验证: HMAC 校验失败 → 认证失败。
    assert!(verify_ap_rep_token(&server_token, etype, &wrong_key, &ctime, cusec).is_err());
}

/// 严格验证: 时间戳 (ctime) 不匹配 → 拒绝。
#[test]
fn ap_rep_verify_strict_ctime_mismatch_rejected() {
    let (etype, key) = fake_session();
    let ctime = "20260713".to_string() + "101112Z";
    let cusec = 654321;
    let server_token = simulate_server_ap_rep(etype, &key, &ctime, cusec, true);
    assert!(
        verify_ap_rep_token(&server_token, etype, &key, "20260713000000Z", cusec).is_err(),
        "ctime mismatch must fail under strict verification"
    );
}

/// 复现 issue: 真实 SunJGSS (Kafka broker) AP-REP 带 `0x7b 0x24` 前缀。
///
/// issue 现场:
///   WARN ... AP-REP verification failed (non-fatal, continuing handshake):
///   ASN.1 decode error: expected EncAPRepPart SEQUENCE (0x30), got 0x7b
///
/// 根因: RFC 4120 定义 `EncAPRepPart ::= [APPLICATION 27] SEQUENCE {...}`,
/// 其 DER 以 `[APPLICATION 27]` (tag `0x7b`) 开头。旧解析器把整段明文当裸
/// SEQUENCE 解析, 遇到 `0x7b` 首字节即报错。正确做法是真正剥掉 `[APPLICATION
/// 27]` 外层, 而不是盲目跳 2 字节。
#[test]
fn reproduce_sunjgss_0x7b_prefix() {
    let (etype, key) = fake_session();
    let ctime = "20260713".to_string() + "101112Z";
    let cusec = 654321;

    // 1) 构造真实 SunJGSS 风格的 AP-REP (明文为 [APPLICATION 27] 包裹 SEQUENCE)。
    let server_token = simulate_server_ap_rep(etype, &key, &ctime, cusec, true);

    // 2) 解出内层 AP-REP, 再用 usage 12 解密 enc-part, 得到明文。
    let inner = unwrap_gss_token(&server_token).expect("unwrap GSS wrapper");
    let enc_part = decode_ap_rep(&inner).expect("decode AP-REP");
    let plain = crypto::decrypt(etype, &key, KEY_USAGE_AP_REP_ENC_PART, &enc_part.cipher)
        .expect("decrypt enc-part");

    // 3) 断言明文确实以 [APPLICATION 27] tag (0x7b) 开头 —— 这正是 issue 里报错的首字节。
    assert_eq!(
        plain[0], 0x7b,
        "明文首字节应为 0x7b ([APPLICATION 27] tag), 但实际是 0x{:02x}",
        plain[0]
    );

    // 4) 复现「修复前」行为: 若把整段明文当裸 SEQUENCE (要求首 tag 为 0x30)
    //    解析, 会报 expected ... got 0x7b。为模拟旧解析器的强制 0x30 校验,
    //    这里用 `tlv_seq` 无法复现, 改为直接断言: 旧逻辑 (要求 0x30) 对 0x7b 拒绝。
    //    我们用一个辅助断言模拟: 0x7b != 0x30。
    assert_ne!(plain[0], 0x30, "旧解析器期望 0x30, 实际 0x7b");

    // 5) 真正修复: 递归剥掉 [APPLICATION 27] 外层, 对完整明文一次解析成功。
    let part = decode_enc_ap_rep_part(&plain).expect("应真正解析 [APPLICATION 27] 包裹");
    assert_eq!(part.ctime, ctime);
    assert_eq!(part.cusec, cusec);

    // 6) 端到端: `verify_ap_rep_token` (始终严格) 在真实布局下应整体通过。
    verify_ap_rep_token(&server_token, etype, &key, &ctime, cusec)
        .expect("strict verify should pass");
}

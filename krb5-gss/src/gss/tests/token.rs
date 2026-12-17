use super::*;

#[test]
fn gss_token_roundtrip() {
    let inner = vec![0x6Eu8, 0x03, 0xAA, 0xBB, 0xCC];
    let tok = wrap_gss_initial_token(&inner);
    // 验证 GSS [APPLICATION 0] 前缀
    assert_eq!(tok[0], 0x60);
    // 验证 OID TLV + TOKEN_ID 完整存在
    // 格式: ... OID(11 bytes) TOKEN_ID(0x0100) inner
    let oid_tlv: Vec<u8> = {
        let mut v = vec![0x06, 0x09];
        v.extend_from_slice(KRB5_OID);
        v
    };
    let token_id_offset = tok.len() - inner.len() - 2;
    assert_eq!(
        &tok[token_id_offset..token_id_offset + 2],
        &[0x01, 0x00],
        "TOKEN_ID should be 0x0100"
    );
    assert_eq!(
        &tok[token_id_offset - 11..token_id_offset],
        &oid_tlv[..],
        "OID TLV should precede TOKEN_ID"
    );
    let out = unwrap_gss_token(&tok).unwrap();
    assert_eq!(out, inner);
}

#[test]
fn gss_token_unwrap_rejects_wrong_format() {
    // 旧格式 (TOKEN_ID) 应被拒绝
    let old_style = {
        let mut t = vec![0x01, 0x00]; // TOKEN_ID_INITIATOR
        t.extend_from_slice(&[0x6E, 0x00]);
        t
    };
    assert!(unwrap_gss_token(&old_style).is_err());
}

// ==================== R-01: GSS InitialContextToken 长度加固 ====================

/// 畸形长度（indefinite / 超宽 / 非最短 / 截断 / 溢出）必须返回 Err 而不是 panic。
/// 这些输入都会走到 `read_len` + `checked_add` 路径；测试在 debug 构建（overflow
/// checks 开启）下运行，任何算术 panic 都会让测试失败。
#[test]
fn unwrap_gss_token_rejects_malformed_lengths_without_panicking() {
    let mut overflowing_len = vec![0x60u8, 0x88];
    overflowing_len.extend([0xFFu8; 8]); // length = usize::MAX
    let mut huge_len_4 = vec![0x60u8, 0x84, 0xFF, 0xFF, 0xFF, 0xFF]; // 4 GiB
    huge_len_4.extend([0x00u8; 4]);
    let cases: Vec<Vec<u8>> = vec![
        // indefinite length (BER only)
        vec![0x60, 0x80],
        vec![0x60, 0x80, 0x00, 0x00],
        // non-minimal encodings
        vec![0x60, 0x81, 0x7F],
        vec![0x60, 0x82, 0x00, 0x81],
        // truncated length field
        vec![0x60, 0x82, 0x01],
        // valid 8-byte length form carrying an enormous value
        vec![0x60, 0x88, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08],
        overflowing_len,
        huge_len_4,
        // missing length / too short for the wrapper
        vec![0x60],
        vec![],
    ];
    for case in cases {
        let result = unwrap_gss_token(&case);
        assert!(
            result.is_err(),
            "malformed GSS token must be rejected: {case:02x?}"
        );
    }
    // Well-formed tokens are still accepted (regression guard for the hardening).
    let inner = vec![0x6Eu8, 0x03, 0xAA, 0xBB, 0xCC];
    assert_eq!(
        unwrap_gss_token(&wrap_gss_initial_token(&inner)).unwrap(),
        inner
    );
}

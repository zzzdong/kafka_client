use ::aes::Aes128;

use super::aes::{cts_decrypt, cts_encrypt};
use super::kdf::{dk_aes_aes, dk_aes_aes128, hmac_sha1, pbkdf2_hmac_sha1};
use super::*;

// ==================== n-fold ====================

#[test]
fn nfold_length() {
    assert_eq!(nfold(b"kerberos", 64).len(), 8);
    assert_eq!(nfold(b"kerberos", 128).len(), 16);
    assert_eq!(nfold(b"kerberos", 256).len(), 32);
    assert_eq!(nfold(b"", 64).len(), 8);
}

#[test]
fn nfold_kerberos_128() {
    let result = nfold(b"kerberos", 128);
    let expected: [u8; 16] = [
        0x6b, 0x65, 0x72, 0x62, 0x65, 0x72, 0x6f, 0x73, 0x7b, 0x9b, 0x5b, 0x2b, 0x93, 0x13, 0x2b,
        0x93,
    ];
    assert_eq!(result, expected, "nfold(kerberos, 128) mismatch");
}

/// RFC 3961 §A.1 n-fold 测试向量
#[test]
fn nfold_rfc3961_vectors() {
    assert_eq!(
        nfold(b"012345", 64),
        &[0xbe, 0x07, 0x26, 0x31, 0x27, 0x6b, 0x19, 0x55][..]
    );
    assert_eq!(
        nfold(b"password", 56),
        &[0x78, 0xa0, 0x7b, 0x6c, 0xaf, 0x85, 0xfa][..]
    );
    assert_eq!(
        nfold(b"Rough Consensus, and Running Code", 64),
        &[0xbb, 0x6e, 0xd3, 0x08, 0x70, 0xb7, 0xf0, 0xe0][..]
    );
    assert_eq!(
        nfold(b"password", 168),
        &[
            0x59, 0xe4, 0xa8, 0xca, 0x7c, 0x03, 0x85, 0xc3, 0xc3, 0x7b, 0x3f, 0x6d, 0x20, 0x00,
            0x24, 0x7c, 0xb6, 0xe6, 0xbd, 0x5b, 0x3e
        ][..]
    );
    assert_eq!(
        nfold(b"MASSACHVSETTS INSTITVTE OF TECHNOLOGY", 192),
        &[
            0xdb, 0x3b, 0x0d, 0x8f, 0x0b, 0x06, 0x1e, 0x60, 0x32, 0x82, 0xb3, 0x08, 0xa5, 0x08,
            0x41, 0x22, 0x9a, 0xd7, 0x98, 0xfa, 0xb9, 0x54, 0x0c, 0x1b
        ][..]
    );
    assert_eq!(
        nfold(b"Q", 168),
        &[
            0x51, 0x8a, 0x54, 0xa2, 0x15, 0xa8, 0x45, 0x2a, 0x51, 0x8a, 0x54, 0xa2, 0x15, 0xa8,
            0x45, 0x2a, 0x51, 0x8a, 0x54, 0xa2, 0x15
        ][..]
    );
    assert_eq!(
        nfold(b"ba", 168),
        &[
            0xfb, 0x25, 0xd5, 0x31, 0xae, 0x89, 0x74, 0x49, 0x9f, 0x52, 0xfd, 0x92, 0xea, 0x98,
            0x57, 0xc4, 0xba, 0x24, 0xcf, 0x29, 0x7e
        ][..]
    );
    assert_eq!(
        nfold(b"kerberos", 256),
        &[
            0x6b, 0x65, 0x72, 0x62, 0x65, 0x72, 0x6f, 0x73, 0x7b, 0x9b, 0x5b, 0x2b, 0x93, 0x13,
            0x2b, 0x93, 0x5c, 0x9b, 0xdc, 0xda, 0xd9, 0x5c, 0x98, 0x99, 0xc4, 0xca, 0xe4, 0xde,
            0xe6, 0xd6, 0xca, 0xe4
        ][..]
    );
}

// ==================== AES 驱动 DK 验证 ====================

#[test]
fn dk_aes_deterministic() {
    let key = [0x42u8; 32];
    let c = usage_constant(2, 0xAA);
    let ke = dk_aes_aes(&key, &c, 32);
    assert_eq!(ke.len(), 32);
    assert_eq!(dk_aes_aes(&key, &c, 32), ke);
}

#[test]
fn dk_aes_aes128_len() {
    let ke = dk_aes_aes128(&[0x11u8; 16], &usage_constant(1, 0xAA), 16);
    assert_eq!(ke.len(), 16);
}

#[test]
fn dk_aes_aes256_len() {
    let ke = dk_aes_aes(&[0x22u8; 32], &usage_constant(3, 0xAA), 32);
    assert_eq!(ke.len(), 32);
}

#[test]
fn dk_aes_ke_vs_ki() {
    let key = [0x42u8; 32];
    assert_ne!(
        dk_aes_aes(&key, &usage_constant(3, 0xAA), 32),
        dk_aes_aes(&key, &usage_constant(3, 0x55), 32)
    );
}

#[test]
fn dk_aes_different_usage() {
    let key = [0x42u8; 32];
    assert_ne!(
        dk_aes_aes(&key, &usage_constant(1, 0xAA), 32),
        dk_aes_aes(&key, &usage_constant(2, 0xAA), 32)
    );
}

// ==================== 加密/解密 roundtrip ====================

#[test]
fn aes256_cts_roundtrip() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let pt = b"hello kerberos gssapi world, this is a longer test plaintext!";
    let ct = encrypt(etype, &key, 2, pt).unwrap();
    assert_eq!(decrypt(etype, &key, 2, &ct).unwrap(), pt);
}

#[test]
fn aes256_cts_roundtrip_partial() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    for pt in [
        &b"short"[..],
        &b"exactly sixteen b"[..],
        &b"twenty bytes exactly!!"[..],
    ] {
        let ct = encrypt(etype, &key, 7, pt).unwrap();
        assert_eq!(
            decrypt(etype, &key, 7, &ct).unwrap(),
            pt,
            "pt len = {}",
            pt.len()
        );
    }
}

#[test]
fn aes128_cts_roundtrip() {
    let etype = Etype::Aes128CtsHmacSha196;
    let key = vec![0x11u8; 16];
    let pt = b"short";
    let ct = encrypt(etype, &key, 2, pt).unwrap();
    assert_eq!(decrypt(etype, &key, 2, &ct).unwrap(), pt);
}

/// 验证不同 usage 和不同 etype 的 roundtrip。
#[test]
fn encrypt_decrypt_various_usage_etype() {
    let cases: Vec<(Etype, Vec<u8>, u32, &[u8])> = vec![
        (
            Etype::Aes128CtsHmacSha196,
            vec![0x11u8; 16],
            1u32,
            b"test data",
        ),
        (
            Etype::Aes128CtsHmacSha196,
            vec![0x11u8; 16],
            3u32,
            b"longer test payload for aes128",
        ),
        (
            Etype::Aes256CtsHmacSha196,
            vec![0x42u8; 32],
            1u32,
            b"test data",
        ),
        (
            Etype::Aes256CtsHmacSha196,
            vec![0x42u8; 32],
            3u32,
            b"longer test payload for aes256",
        ),
    ];
    for (etype, key, usage, pt) in &cases {
        let ct = encrypt(*etype, key, *usage, pt).unwrap();
        let dec = decrypt(*etype, key, *usage, &ct).unwrap();
        assert_eq!(
            &dec,
            pt,
            "etype={:?} usage={} pt.len={}",
            etype,
            usage,
            pt.len()
        );
    }
}

// ==================== 错误检测 ====================

/// 篡改密文 -> HMAC 校验失败。
#[test]
fn hmac_mismatch_detected() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let mut ct = encrypt(etype, &key, 2, b"payload").unwrap();
    ct[0] ^= 0xff; // 破坏密文
    assert!(decrypt(etype, &key, 2, &ct).is_err());
}

/// 篡改 MAC -> HMAC 校验失败。
#[test]
fn mac_tampered_detected() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let mut ct = encrypt(etype, &key, 2, b"payload").unwrap();
    let last = ct.len() - 1;
    ct[last] ^= 0xff; // 破坏 MAC
    assert!(decrypt(etype, &key, 2, &ct).is_err());
}

/// 错误的密钥 -> HMAC 校验失败。
#[test]
fn wrong_key_detected() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let wrong_key = vec![0x99u8; 32];
    let ct = encrypt(etype, &key, 2, b"secret").unwrap();
    assert!(decrypt(etype, &wrong_key, 2, &ct).is_err());
}

/// 不同 usage 导致不同 MAC -> decrypt 失败。
#[test]
fn wrong_usage_detected_now() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let ct = encrypt(etype, &key, 1, b"secret").unwrap();
    assert!(decrypt(etype, &key, 2, &ct).is_err());
}

/// 截断的密文 -> 错误。
#[test]
fn truncated_ciphertext_detected() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let ct = encrypt(etype, &key, 2, b"data").unwrap();
    // 太短（不足 mac_len + 16）
    assert!(decrypt(etype, &key, 2, &ct[..10]).is_err());
}

// ==================== string-to-key ====================

#[test]
fn string_to_key_deterministic() {
    let k = string_to_key(
        Etype::Aes256CtsHmacSha196,
        b"password",
        b"ATHENA.MIT.EDUraeburn",
        4096,
    )
    .unwrap();
    assert_eq!(k.len(), 32);
    // 相同输入产生相同输出
    let k2 = string_to_key(
        Etype::Aes256CtsHmacSha196,
        b"password",
        b"ATHENA.MIT.EDUraeburn",
        4096,
    )
    .unwrap();
    assert_eq!(k, k2);
}

#[test]
fn string_to_key_aes128_length() {
    let k = string_to_key(
        Etype::Aes128CtsHmacSha196,
        b"password",
        b"ATHENA.MIT.EDUraeburn",
        4096,
    )
    .unwrap();
    assert_eq!(k.len(), 16);
}

#[test]
fn string_to_key_different_salt() {
    let k1 = string_to_key(Etype::Aes256CtsHmacSha196, b"password", b"salt1", 4096).unwrap();
    let k2 = string_to_key(Etype::Aes256CtsHmacSha196, b"password", b"salt2", 4096).unwrap();
    assert_ne!(k1, k2);
}

// ==================== 跨协议验证: 密钥派生与加密兼容性 ====================

/// 验证加密输出按正确格式: [密文][HMAC截断]
/// 密文长度 = 16(confounder) + 明文长度(CTS 保留长度)
/// 总长度 = 密文长度 + mac_len
#[test]
fn ciphertext_format_check() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let plaintext = b"hello world";
    let pt_len = plaintext.len();
    let expected_ct_len = pt_len + 16; // confounder 16 bytes, CTS preserves length
    let expected_total = expected_ct_len + etype.mac_len(); // +12 for HMAC

    let ct = encrypt(etype, &key, 2, plaintext).unwrap();
    assert_eq!(
        ct.len(),
        expected_total,
        "ciphertext total length: expected {expected_total}, got {}",
        ct.len()
    );

    let dec = decrypt(etype, &key, 2, &ct).unwrap();
    assert_eq!(dec, plaintext);
}

// ==================== HMAC / PBKDF2 known-answer tests (RFC 2202 / RFC 6070) ====================

/// HMAC-SHA1 known-answer test (RFC 2202, test case 1).
/// Key: 20 bytes of 0x0b. Data: "Hi There". Expected HMAC-SHA1 = b6173186...
#[test]
fn hmac_sha1_rfc2202() {
    let mac = hmac_sha1(
        b"\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b\x0b",
        b"Hi There",
    );
    assert_eq!(
        mac,
        vec![
            0xb6, 0x17, 0x31, 0x86, 0x55, 0x05, 0x72, 0x64, 0xe2, 0x8b, 0xc0, 0xb6, 0xfb, 0x37,
            0x8c, 0x8e, 0xf1, 0x46, 0xbe, 0x00
        ]
    );
}

/// PBKDF2-HMAC-SHA1 known-answer test (RFC 6070, c=4096).
#[test]
fn pbkdf2_hmac_sha1_rfc6070() {
    let k = pbkdf2_hmac_sha1(b"password", b"salt", 4096, 20).unwrap();
    assert_eq!(
        k,
        vec![
            0x4b, 0x00, 0x79, 0x01, 0xb7, 0x65, 0x48, 0x9a, 0xbe, 0xad, 0x49, 0xd9, 0x26, 0xf7,
            0x21, 0xd0, 0x65, 0xa4, 0x29, 0xc1
        ]
    );
}

// ==================== Known-answer vectors: string_to_key (RFC 3962 Appendix A) ====================

/// Known-answer test for `string_to_key` (etype 18) using the RFC 3962 Appendix B
/// vector for c=1200. Verifies PBKDF2-HMAC-SHA1 + DK("kerberos").
#[test]
fn string_to_key_aes256_known_vector() {
    let k = string_to_key(
        Etype::Aes256CtsHmacSha196,
        b"password",
        b"ATHENA.MIT.EDUraeburn",
        1200,
    )
    .unwrap();
    assert_eq!(
        k,
        vec![
            0x55, 0xa6, 0xac, 0x74, 0x0a, 0xd1, 0x7b, 0x48, 0x46, 0x94, 0x10, 0x51, 0xe1, 0xe8,
            0xb0, 0xa7, 0x54, 0x8d, 0x93, 0xb0, 0xab, 0x30, 0xa8, 0xbc, 0x3f, 0xf1, 0x62, 0x80,
            0x38, 0x2b, 0x8c, 0x2a
        ]
    );
}

/// Known-answer test for `string_to_key` (etype 17) using the RFC 3962 Appendix B
/// vector for c=1200. Verifies PBKDF2-HMAC-SHA1 + DK("kerberos").
#[test]
fn string_to_key_aes128_known_vector() {
    let k = string_to_key(
        Etype::Aes128CtsHmacSha196,
        b"password",
        b"ATHENA.MIT.EDUraeburn",
        1200,
    )
    .unwrap();
    assert_eq!(
        k,
        vec![
            0x4c, 0x01, 0xcd, 0x46, 0xd6, 0x32, 0xd0, 0x1e, 0x6d, 0xbe, 0x23, 0x0a, 0x01, 0xed,
            0x64, 0x2a
        ]
    );
}

// ==================== encrypt_rfc3962 / decrypt_rfc3962 roundtrip ====================

/// RFC 3962 §5 profile (HMAC over ciphertext) roundtrip for RFC 3962 etypes.
#[test]
fn rfc3962_roundtrip_all_etypes() {
    for etype in [Etype::Aes128CtsHmacSha196, Etype::Aes256CtsHmacSha196] {
        let key = match etype {
            Etype::Aes128CtsHmacSha196 => vec![0x11u8; 16],
            Etype::Aes256CtsHmacSha196 => vec![0x42u8; 32],
            _ => unreachable!(),
        };
        for pt in [
            &b"short"[..],
            &b"exactly sixteen b"[..],
            &b"a longer plaintext payload for rfc3962 wrap"[..],
        ] {
            let ct = encrypt_rfc3962(etype, &key, 9, pt).unwrap();
            let dec = decrypt_rfc3962(etype, &key, 9, &ct).unwrap();
            assert_eq!(&dec, pt, "etype={:?} pt.len={}", etype, pt.len());
        }
    }
}

// ==================== RFC 8009 Appendix A: KAT Tests ====================

/// Hex helper for test vectors.
fn hx(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn hxe(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}").to_string()).collect()
}

/// KDF-HMAC-SHA2: etype 19, Kc derivation (usage=2, suffix=0x99, 128 bits).
#[test]
fn rfc8009_kdf_etype19_kc() {
    let key = hx("3705d96080c17728a0e800eab6e0d23c");
    let label = usage_constant(2, 0x99);
    let kc = kdf_hmac_sha2(Etype::Aes128CtsHmacSha256128, &key, &label, 128);
    assert_eq!(hxe(&kc), "b31a018a48f54776f403e9a396325dc3");
}

#[test]
fn rfc8009_kdf_etype19_ke() {
    let key = hx("3705d96080c17728a0e800eab6e0d23c");
    let label = usage_constant(2, 0xAA);
    let ke = kdf_hmac_sha2(Etype::Aes128CtsHmacSha256128, &key, &label, 128);
    assert_eq!(hxe(&ke), "9b197dd1e8c5609d6e67c3e37c62c72e");
}

#[test]
fn rfc8009_kdf_etype19_ki() {
    let key = hx("3705d96080c17728a0e800eab6e0d23c");
    let label = usage_constant(2, 0x55);
    let ki = kdf_hmac_sha2(Etype::Aes128CtsHmacSha256128, &key, &label, 128);
    assert_eq!(hxe(&ki), "9fda0e56ab2d85e1569a688696c26a6c");
}

#[test]
fn rfc8009_kdf_etype20_kc() {
    let key = hx("6d404d37faf79f9df0d33568d320669800eb4836472ea8a026d16b7182460c52");
    let label = usage_constant(2, 0x99);
    let kc = kdf_hmac_sha2(Etype::Aes256CtsHmacSha384192, &key, &label, 192);
    assert_eq!(hxe(&kc), "ef5718be86cc84963d8bbb5031e9f5c4ba41f28faf69e73d");
}

#[test]
fn rfc8009_kdf_etype20_ke() {
    let key = hx("6d404d37faf79f9df0d33568d320669800eb4836472ea8a026d16b7182460c52");
    let label = usage_constant(2, 0xAA);
    let ke = kdf_hmac_sha2(Etype::Aes256CtsHmacSha384192, &key, &label, 256);
    assert_eq!(
        hxe(&ke),
        "56ab22bee63d82d7bc5227f6773f8ea7a5eb1c825160c38312980c442e5c7e49"
    );
}

#[test]
fn rfc8009_kdf_etype20_ki() {
    let key = hx("6d404d37faf79f9df0d33568d320669800eb4836472ea8a026d16b7182460c52");
    let label = usage_constant(2, 0x55);
    let ki = kdf_hmac_sha2(Etype::Aes256CtsHmacSha384192, &key, &label, 192);
    assert_eq!(hxe(&ki), "69b16514e3cd8e56b82010d5c73012b622c4d00ffc23ed1f");
}

/// RFC 8009 encrypt/decrypt roundtrip for etypes 19/20.
#[test]
fn rfc8009_roundtrip() {
    for etype in [Etype::Aes128CtsHmacSha256128, Etype::Aes256CtsHmacSha384192] {
        let key = match etype {
            Etype::Aes128CtsHmacSha256128 => vec![0x11u8; 16],
            Etype::Aes256CtsHmacSha384192 => vec![0x42u8; 32],
            _ => unreachable!(),
        };
        for pt in [
            &b"short"[..],
            &b"exactly sixteen b"[..],
            &b"a longer plaintext payload"[..],
        ] {
            let ct = encrypt(etype, &key, 3, pt).unwrap();
            let dec = decrypt(etype, &key, 3, &ct).unwrap();
            assert_eq!(
                &dec,
                pt,
                "RFC 8009 roundtrip etype={etype:?} pt.len={}",
                pt.len()
            );
        }
    }
}

/// RFC 8009 tampered ciphertext must fail.
#[test]
fn rfc8009_tamper_detected() {
    for etype in [Etype::Aes128CtsHmacSha256128, Etype::Aes256CtsHmacSha384192] {
        let key = match etype {
            Etype::Aes128CtsHmacSha256128 => vec![0x11u8; 16],
            Etype::Aes256CtsHmacSha384192 => vec![0x42u8; 32],
            _ => unreachable!(),
        };
        let mut ct = encrypt(etype, &key, 3, b"secret payload").unwrap();
        ct[0] ^= 0xff;
        assert!(
            decrypt(etype, &key, 3, &ct).is_err(),
            "RFC 8009 tamper should fail {etype:?}"
        );
    }
}

/// A tampered ciphertext must fail verification under the RFC 3962 profile.
#[test]
fn rfc3962_tamper_detected() {
    let etype = Etype::Aes256CtsHmacSha196;
    let key = vec![0x42u8; 32];
    let mut ct = encrypt_rfc3962(etype, &key, 9, b"secret payload").unwrap();
    ct[0] ^= 0xff;
    assert!(decrypt_rfc3962(etype, &key, 9, &ct).is_err());
}

// ==================== RFC 3962 Appendix B: AES-CTS Test Vectors ====================

/// RFC 3962 Appendix B — AES-128-CTS, key="chicken teriyaki", IV=0
/// Input: "I would like the " (17 bytes)
/// Expected output matches RFC 3962 §B test vector 1
#[test]
fn rfc3962_aes128_cts_17_bytes() {
    let key = b"chicken teriyaki"; // 16 bytes, AES-128 key
    let iv = vec![0u8; 16];
    // "I would like the " = 17 bytes
    let input = b"I would like the ";
    let output = cts_encrypt::<Aes128>(key, &iv, input).unwrap();
    let expected: Vec<u8> = vec![
        0xc6, 0x35, 0x35, 0x68, 0xf2, 0xbf, 0x8c, 0xb4, 0xd8, 0xa5, 0x80, 0x36, 0x2d, 0xa7, 0xff,
        0x7f, 0x97,
    ];
    assert_eq!(output, expected, "AES-128-CTS 17-byte mismatch");
    // Roundtrip: decrypt should recover input
    let dec = cts_decrypt::<Aes128>(key, &iv, &output).unwrap();
    assert_eq!(dec, input, "AES-128-CTS 17-byte decrypt roundtrip");
}

/// RFC 3962 Appendix B — AES-128-CTS, key="chicken teriyaki", IV=0
/// Input: "I would like the General Gau's " (31 bytes)
#[test]
fn rfc3962_aes128_cts_31_bytes() {
    let key = b"chicken teriyaki";
    let iv = vec![0u8; 16];
    // "I would like the General Gau's " = 31 bytes
    let input = b"I would like the General Gau's ";
    let output = cts_encrypt::<Aes128>(key, &iv, input).unwrap();
    let expected: Vec<u8> = vec![
        0xfc, 0x00, 0x78, 0x3e, 0x0e, 0xfd, 0xb2, 0xc1, 0xd4, 0x45, 0xd4, 0xc8, 0xef, 0xf7, 0xed,
        0x22, 0x97, 0x68, 0x72, 0x68, 0xd6, 0xec, 0xcc, 0xc0, 0xc0, 0x7b, 0x25, 0xe2, 0x5e, 0xcf,
        0xe5,
    ];
    assert_eq!(output, expected, "AES-128-CTS 31-byte mismatch");
    let dec = cts_decrypt::<Aes128>(key, &iv, &output).unwrap();
    assert_eq!(dec, input, "AES-128-CTS 31-byte decrypt roundtrip");
}

/// RFC 3962 Appendix B — AES-128-CTS, key="chicken teriyaki", IV=0
/// Input: "I would like the General Gau's C" (32 bytes, exact 2 blocks)
#[test]
fn rfc3962_aes128_cts_32_bytes() {
    let key = b"chicken teriyaki";
    let iv = vec![0u8; 16];
    let input = b"I would like the General Gau's C";
    let output = cts_encrypt::<Aes128>(key, &iv, input).unwrap();
    let expected: Vec<u8> = vec![
        0x39, 0x31, 0x25, 0x23, 0xa7, 0x86, 0x62, 0xd5, 0xbe, 0x7f, 0xcb, 0xcc, 0x98, 0xeb, 0xf5,
        0xa8, 0x97, 0x68, 0x72, 0x68, 0xd6, 0xec, 0xcc, 0xc0, 0xc0, 0x7b, 0x25, 0xe2, 0x5e, 0xcf,
        0xe5, 0x84,
    ];
    assert_eq!(
        output, expected,
        "AES-128-CTS 32-byte (exact 2 blocks) mismatch"
    );
    let dec = cts_decrypt::<Aes128>(key, &iv, &output).unwrap();
    assert_eq!(dec, input, "AES-128-CTS 32-byte decrypt roundtrip");
}

/// RFC 3962 Appendix B — AES-128-CTS, key="chicken teriyaki", IV=0
/// 64 bytes input (exact 4 blocks)
#[test]
fn rfc3962_aes128_cts_64_bytes() {
    let key = b"chicken teriyaki";
    let iv = vec![0u8; 16];
    let input = b"I would like the General Gau's Chicken, please, and wonton soup.";
    let output = cts_encrypt::<Aes128>(key, &iv, input).unwrap();
    let expected: Vec<u8> = vec![
        0x97, 0x68, 0x72, 0x68, 0xd6, 0xec, 0xcc, 0xc0, 0xc0, 0x7b, 0x25, 0xe2, 0x5e, 0xcf, 0xe5,
        0x84, 0x39, 0x31, 0x25, 0x23, 0xa7, 0x86, 0x62, 0xd5, 0xbe, 0x7f, 0xcb, 0xcc, 0x98, 0xeb,
        0xf5, 0xa8, 0x48, 0x07, 0xef, 0xe8, 0x36, 0xee, 0x89, 0xa5, 0x26, 0x73, 0x0d, 0xbc, 0x2f,
        0x7b, 0xc8, 0x40, 0x9d, 0xad, 0x8b, 0xbb, 0x96, 0xc4, 0xcd, 0xc0, 0x3b, 0xc1, 0x03, 0xe1,
        0xa1, 0x94, 0xbb, 0xd8,
    ];
    assert_eq!(
        output, expected,
        "AES-128-CTS 64-byte (exact 4 blocks) mismatch"
    );
    let dec = cts_decrypt::<Aes128>(key, &iv, &output).unwrap();
    assert_eq!(dec, input, "AES-128-CTS 64-byte decrypt roundtrip");
}

#[test]
fn wrong_key_length_is_an_error_not_a_panic() {
    let short_key = vec![0x11u8; 16];
    assert!(validate_key(Etype::Aes256CtsHmacSha196, &short_key).is_err());
    assert!(encrypt(Etype::Aes256CtsHmacSha196, &short_key, 1, b"data").is_err());

    // Long enough ciphertext to pass the length check and reach DK.
    let data = vec![0u8; Etype::Aes256CtsHmacSha196.mac_len() + 16];
    assert!(decrypt(Etype::Aes256CtsHmacSha196, &short_key, 1, &data).is_err());
}

//! GSS-API layer (krb5 mechanism): SASL/GSSAPI client authentication based on Kerberos service tickets.
//!
//! This module provides a pure-Rust krb5 GSS mechanism initiator that can interop with any
//! server-first multi-round SASL/GSSAPI service (e.g. Kafka, LDAP over GSSAPI),
//! and is not tied to any specific service.
//!
//! # 架构
//!
//! - [`GssContext`] trait: interaction interface aligned with SASL/GSSAPI server-first multi-round exchange
//! - [`NativeGssContext`]: implementation based on `krb5-gss` KDC tickets
//! - [`acquire_gss_context`]: async factory: KDC ticket acquisition → context creation
//!
//! # Handshake flow (Kafka example)
//!
//! ```text
//! Client                                      Acceptor (e.g. Kafka Broker)
//!   │                                              │
//!   │── SaslHandshakeRequest("GSSAPI") ───────────→│
//!   │←── SaslHandshakeResponse(OK) ───────────────│
//!   │── SaslAuthenticateRequest(AP-REQ) ──────────→│   ← initial_token()
//!   │←── SaslAuthenticateResponse(AP-REP) ────────│   ← handle_challenge()
//!   │── SaslAuthenticateRequest(empty) ───────────→│   ← 收尾确认
//!   │←── SaslAuthenticateResponse(OK) ────────────│
//! ```
//!
//! GSS 令牌格式 (RFC 1964 / RFC 4121)：
//! ```text
//! GSS-API InitialContextToken ::=
//!   [APPLICATION 0] IMPLICIT SEQUENCE {
//!     thisMech  OID (krb5 = 1.2.840.113554.1.2.2),
//!     innerToken AP-REQ / AP-REP DER
//!   }
//! ```

use crate::KerberosCredentials;
use crate::client::Krb5Client;
use crate::error::{KerberosError, Result};
use crate::kerberos::asn1::{
    Authenticator, EncApRepPart, EncryptedData, EncryptionKey, PrincipalName, Ticket, ctx_int,
    decode_ap_rep, decode_ap_req, decode_enc_ap_rep_part, der_len, encode_ap_req,
    encode_authenticator, read_len, tlv, tlv_ctx, tlv_seq,
};
use crate::kerberos::client::{AcquiredTicket, KerberosClient};
use crate::kerberos::crypto::{self, Etype};
use crate::kerberos::messages::{
    KEY_USAGE_AP_REP_ENC_PART, KEY_USAGE_AP_REP_ENC_PART_RFC4120, KEY_USAGE_AP_REQ_AUTH,
};
use crate::kerberos::transport::KdcTransport;
use crate::kerberos::util::utc_now_with_micros;
use std::time::{SystemTime, UNIX_EPOCH};
use zeroize::Zeroizing;

// ===========================================================================
// GSS 令牌封装 (RFC 1964 / RFC 4121 / RFC 2743)
// ===========================================================================

// RFC 4121 GSS 安全层密钥用法 (per-message tokens):
//   GSS_USAGE_ACCEPTOR_SEAL = 22 (服务端密封/加密)
//   GSS_USAGE_ACCEPTOR_SIGN = 23 (服务端签名, MIC 令牌)
//   GSS_USAGE_INITIATOR_SEAL = 24 (客户端密封/加密)
//   GSS_USAGE_INITIATOR_SIGN = 25 (客户端签名, MIC 令牌)
const GSS_USAGE_ACCEPTOR_SIGN: u32 = 23;
const GSS_USAGE_ACCEPTOR_SEAL: u32 = 22;
const GSS_USAGE_INITIATOR_SIGN: u32 = 25;
const GSS_USAGE_INITIATOR_SEAL: u32 = 24;

// RFC 4121 GSS_WRAP token 结构 (CFX v3, non-confidential wrap):
//
// 非保密性 WRAP token (conf_req_flag=false):
//
//   Header (16 bytes):
//     [0-1]  TOKEN_ID  = 0x0504 (big-endian u16)
//     [2]    flags:
//            bit0: FLAG_SENDER_IS_ACCEPTOR (0x01)
//            bit1: FLAG_WRAP_CONFIDENTIAL  (0x02)
//            bit2: FLAG_ACCEPTOR_SUBKEY    (0x04)
//     [3]    filler = 0xFF
//     [4-5]  EC = checksum size (big-endian u16)
//     [6-7]  RRC (big-endian u16, rotation count, 0 for non-encrypted)
//     [8-15] sequence number (big-endian u64)
//
//   Body:
//     [16..16+N]   payload (N bytes)
//     [16+N..]     checksum (EC bytes)
//
// Checksum = HMAC-SHA1-96(Kc, payload || header_with_EC=0)[0..EC]
//   where Kc = DK(session_key, usage | 0x99) per RFC 3961 §5.3
//
// MIT krb5 的 key_usage: ACCEPTOR_SEAL=22, INITIATOR_SEAL=24.
// DK 使用 AES-驱动的 DR (dk_aes_aes, nfold pattern)，与 MIT krb5 兼容.

/// Unwrap an RFC 4121 GSS_WRAP token sent by the acceptor (non-confidential mode).
///
/// Input: acceptor's SASL/GSSAPI response auth_bytes (32 bytes for 4-byte payload).
/// Output: payload bytes (typically 4 bytes: QOP + max_buffer).
pub fn gss_unwrap_wrap_token(
    etype: crypto::Etype,
    session_key: &[u8],
    token: &[u8],
) -> Result<(Vec<u8>, u64)> {
    // 最少: 16 header + 0 payload + checksum
    let min_len = 16 + etype.mac_len();
    if token.len() < min_len || token[0] != 0x05 || token[1] != 0x04 {
        return Err(KerberosError::Gss(format!(
            "bad WRAP token: len={}, tok_id=0x{:02x}{:02x}",
            token.len(),
            token[0],
            token[1]
        )));
    }

    // 解析 16-byte header
    let flags = token[2];
    let filler = token[3];
    let ec = u16::from_be_bytes([token[4], token[5]]) as usize; // checksum size
    let rrc = u16::from_be_bytes([token[6], token[7]]) as usize;
    let seqnum = u64::from_be_bytes([
        token[8], token[9], token[10], token[11], token[12], token[13], token[14], token[15],
    ]);

    if filler != 0xFF {
        return Err(KerberosError::Gss(format!(
            "bad WRAP filler: 0x{filler:02x}"
        )));
    }

    // 非保密性 WRAP: body = payload || checksum
    // 保密性 WRAP: body = encrypted(confounder || payload || header)
    let is_conf = (flags & 0x02) != 0;

    if is_conf {
        // —— 保密性 WRAP: 需要解密 ——
        // 解密后明文结构: confounder(16) || payload || [checksum(EC)] || embedded_header(16)
        // 保密性模式下 EC=0，所以没有 checksum 部分
        let ctext = &token[16..];

        // 先 undo RRC rotation (左旋转 payload 部分)
        let mut rotated = ctext.to_vec();
        if rrc != 0 {
            // rotate left the payload portion
            let plen = rotated.len();
            if plen > 0 {
                rotated = rotate_buf_left(&rotated, rrc % (plen * 8));
            }
        }

        // 解密: plaintext = AES-CTS decrypt(Kc_enc, iv=0, ciphertext)
        // Kc_enc = DK(session_key, usage | 0xAA)
        // 根据 token 的 SentByAcceptor flag 选择封口/签名密钥用法
        let seal_usage = if (flags & 0x01) != 0 {
            GSS_USAGE_ACCEPTOR_SEAL
        } else {
            GSS_USAGE_INITIATOR_SEAL
        };
        let kc_enc = crypto::dk_for(
            etype,
            session_key,
            &crypto::usage_constant(seal_usage, 0xAA),
        )?;
        let iv = vec![0u8; 16];
        let plain = crypto::cts_decrypt_for(etype, &kc_enc, &iv, &rotated)?;

        // 验证 embedded header (last 16 bytes of plaintext)
        if plain.len() < 32 {
            // 至少需要 confounder(16) + embedded_header(16)
            return Err(KerberosError::Gss("decrypted WRAP too short".into()));
        }
        let hdr_start = plain.len() - 16;
        let emb_hdr = &plain[hdr_start..];

        // embedded header: TOK_ID(2) | flags(1) | filler(1) | EC(2) | RRC(2) | seqnum(8)
        if emb_hdr.len() < 16
            || u16::from_be_bytes([emb_hdr[0], emb_hdr[1]]) != 0x0504
            || emb_hdr[2] != flags
            || emb_hdr[3] != 0xFF
        {
            return Err(KerberosError::Gss("WRAP embedded header mismatch".into()));
        }
        let emb_ec = u16::from_be_bytes([emb_hdr[4], emb_hdr[5]]) as usize;
        // payload 从 confounder(16) 之后开始，到 embedded_header 之前结束
        // 结构: confounder(16) || payload || [checksum(emb_ec)] || embedded_header(16)
        let payload_start = 16; // 跳过 confounder
        if emb_ec > hdr_start {
            return Err(KerberosError::Gss(
                "WRAP checksum size exceeds available space".into(),
            ));
        }
        let payload_end = hdr_start - emb_ec; // 跳过 checksum (如果有)
        if payload_end < payload_start {
            return Err(KerberosError::Gss("WRAP payload length underflow".into()));
        }
        let payload = plain[payload_start..payload_end].to_vec();
        let emb_seqnum = u64::from_be_bytes([
            emb_hdr[8],
            emb_hdr[9],
            emb_hdr[10],
            emb_hdr[11],
            emb_hdr[12],
            emb_hdr[13],
            emb_hdr[14],
            emb_hdr[15],
        ]);

        Ok((payload, emb_seqnum))
    } else {
        // —— 非保密性 WRAP: payload || checksum ——
        if ec > token.len() - 16 {
            return Err(KerberosError::Gss(format!(
                "WRAP checksum size {ec} > body len {}",
                token.len() - 16
            )));
        }

        let payload_len = token.len() - 16 - ec;
        let payload = token[16..16 + payload_len].to_vec();
        let received_cksum = &token[16 + payload_len..];

        // 验证 checksum
        // Kc = DK(session_key, usage | 0x99) for HMAC checksum key per RFC 3961
        // 根据 token 的 SentByAcceptor flag 选择封口/签名密钥用法
        let seal_usage = if (flags & 0x01) != 0 {
            GSS_USAGE_ACCEPTOR_SEAL
        } else {
            GSS_USAGE_INITIATOR_SEAL
        };
        let kc = crypto::dk_for(
            etype,
            session_key,
            &crypto::usage_constant(seal_usage, 0x99),
        )?;

        // checksum input = payload || header_with_EC=0_RRC=0
        let mut cksum_input = Vec::with_capacity(payload_len + 16);
        cksum_input.extend_from_slice(&payload);
        cksum_input.extend_from_slice(&token[0..4]); // TOK_ID(2) | flags(1) | filler(1)
        cksum_input.extend_from_slice(&[0, 0, 0, 0]); // EC=0, RRC=0
        cksum_input.extend_from_slice(&token[8..16]); // seqnum

        let computed_hmac = crypto::hmac_for(etype, &kc, &cksum_input);
        // The peer controls EC; it must equal the MAC length for this etype.
        // Slicing by an unchecked EC could panic, and comparing only EC bytes
        // would let the peer weaken the checksum.
        if ec != etype.mac_len() || computed_hmac.len() < ec {
            return Err(KerberosError::Gss(format!(
                "WRAP checksum size {ec} does not match MAC length {}",
                etype.mac_len()
            )));
        }
        let computed_cksum = &computed_hmac[..ec];
        if !crypto::ct_eq(computed_cksum, received_cksum) {
            return Err(KerberosError::Gss(format!(
                "WRAP checksum mismatch: expected {:02x?}, got {:02x?}",
                &computed_cksum[..8],
                &received_cksum[..std::cmp::min(8, received_cksum.len())]
            )));
        }

        Ok((payload, seqnum))
    }
}

/// 构造客户端 RFC 4121 GSS_WRAP token（非保密性模式）。
///
/// 客户端是 initiator，使用 INITIATOR_SEAL | 0x99 派生 checksum key。
/// flags=0x00 (非 acceptor，非保密性)。
pub fn gss_wrap_token(
    etype: crypto::Etype,
    session_key: &[u8],
    qop: u8,
    max_buffer: u32,
    seq_num: u64,
) -> Result<Vec<u8>> {
    // Payload: [QOP(1), max_buf(3 bytes big-endian)]
    let payload = vec![
        qop,
        (max_buffer >> 16) as u8,
        (max_buffer >> 8) as u8,
        max_buffer as u8,
    ];

    // Kc = DK(session_key, INITIATOR_SEAL | 0x99) for checksum key
    let kc = crypto::dk_for(
        etype,
        session_key,
        &crypto::usage_constant(GSS_USAGE_INITIATOR_SEAL, 0x99),
    )?;

    let ec = etype.mac_len(); // 12 bytes (96-bit HMAC) for all supported etypes

    // 构建 checksum header (EC=0, RRC=0)
    let mut cksum_hdr = Vec::with_capacity(16);
    cksum_hdr.extend_from_slice(&[0x05, 0x04]);
    cksum_hdr.push(0x00); // flags: initiator, non-confidential
    cksum_hdr.push(0xFF); // filler
    cksum_hdr.extend_from_slice(&[0, 0, 0, 0]); // EC=0, RRC=0
    cksum_hdr.extend_from_slice(&seq_num.to_be_bytes());

    // checksum = HMAC(Kc, payload || header_with_EC=0)[0..ec]
    let mut cksum_input = Vec::new();
    cksum_input.extend_from_slice(&payload);
    cksum_input.extend_from_slice(&cksum_hdr);
    let hmac_full = crypto::hmac_for(etype, &kc, &cksum_input);
    let cksum = &hmac_full[..ec];

    // 构建完整 token: header || payload || checksum
    let mut token = Vec::with_capacity(16 + payload.len() + ec);
    // header
    token.extend_from_slice(&[0x05, 0x04]); // TOK_ID
    token.push(0x00); // flags: initiator
    token.push(0xFF); // filler
    token.extend_from_slice(&(ec as u16).to_be_bytes()); // EC = cksumsize
    token.extend_from_slice(&[0, 0]); // RRC = 0
    token.extend_from_slice(&seq_num.to_be_bytes()); // sequence number
    // body: payload || checksum
    token.extend_from_slice(&payload);
    token.extend_from_slice(cksum);

    Ok(token)
}

// ===========================================================================
// RFC 4121 §4.2.6.1 — GSS MIC token (GSS_GetMIC / GSS_VerifyMIC)
// ===========================================================================

/// RFC 4121 MIC token (0x0404) — sign-only integrity token.
///
/// Format (RFC 4121 §4.2.6.1):
/// ```text
/// [0-1]    TOK_ID = 0x0404
/// [2]      Flags (bit0=SenderIsAcceptor)
/// [3-7]    Filler (5 bytes 0xFF)
/// [8-15]   SND_SEQ (big-endian u64)
/// [16..]   SGN_CKSUM = HMAC(Ks, data || header[0..16])[0..h]
/// ```
///
/// Ks = DK(session_key, usage | 0x99) where usage = INITIATOR_SIGN (25)
/// when the caller is the context initiator, or ACCEPTOR_SIGN (23) when
/// the caller is the context acceptor.
pub fn gss_mic_token(
    etype: crypto::Etype,
    session_key: &[u8],
    data: &[u8],
    seq_num: u64,
    is_acceptor: bool,
) -> Result<Vec<u8>> {
    let usage = if is_acceptor {
        GSS_USAGE_ACCEPTOR_SIGN
    } else {
        GSS_USAGE_INITIATOR_SIGN
    };
    let kc = crypto::dk_for(etype, session_key, &crypto::usage_constant(usage, 0x99))?;
    let ec = etype.mac_len();
    let flags: u8 = if is_acceptor { 0x01 } else { 0x00 };

    // Header: 16 bytes
    let mut hdr = Vec::with_capacity(16);
    hdr.extend_from_slice(&[0x04, 0x04]); // TOK_ID
    hdr.push(flags);
    hdr.extend_from_slice(&[0xFF; 5]); // filler (5 bytes)
    hdr.extend_from_slice(&seq_num.to_be_bytes());

    // HMAC input: data || header[0..16]
    let mut cksum_input = Vec::new();
    cksum_input.extend_from_slice(data);
    cksum_input.extend_from_slice(&hdr);
    let hmac_full = crypto::hmac_for(etype, &kc, &cksum_input);
    let cksum = &hmac_full[..ec];

    let mut token = hdr;
    token.extend_from_slice(cksum);
    Ok(token)
}

/// Verify an RFC 4121 MIC token and return the sequence number.
///
/// The caller provides the original `data` that was signed; the function
/// recomputes the checksum over `data || header[0..16]` and compares it
/// against the token.
/// `is_acceptor` should be the **sender's** role (true if the token
/// was emitted by the acceptor).
pub fn verify_gss_mic_token(
    etype: crypto::Etype,
    session_key: &[u8],
    token: &[u8],
    data: &[u8],
    is_acceptor: bool,
) -> Result<u64> {
    let min_len = 16 + etype.mac_len();
    if token.len() < min_len || token[0] != 0x04 || token[1] != 0x04 {
        return Err(KerberosError::Gss(format!(
            "bad MIC token: len={}, tok_id=0x{:02x}{:02x}",
            token.len(),
            token[0],
            token[1]
        )));
    }
    let flags = token[2];
    let expected_flags: u8 = if is_acceptor { 0x01 } else { 0x00 };
    if flags != expected_flags {
        return Err(KerberosError::Gss(format!(
            "MIC token flags mismatch: expected 0x{expected_flags:02x}, got 0x{flags:02x}"
        )));
    }
    let seqnum = u64::from_be_bytes([
        token[8], token[9], token[10], token[11], token[12], token[13], token[14], token[15],
    ]);
    let received_cksum = &token[16..16 + etype.mac_len()];

    let usage = if is_acceptor {
        GSS_USAGE_ACCEPTOR_SIGN
    } else {
        GSS_USAGE_INITIATOR_SIGN
    };
    let kc = crypto::dk_for(etype, session_key, &crypto::usage_constant(usage, 0x99))?;

    // Checksum = HMAC(Ks, data || header[0..16])[0..h] per RFC 4121 §4.2.4
    let mut cksum_input = Vec::new();
    cksum_input.extend_from_slice(data);
    cksum_input.extend_from_slice(&token[..16]);
    let computed_hmac = crypto::hmac_for(etype, &kc, &cksum_input);
    let computed_cksum = &computed_hmac[..etype.mac_len()];

    if !crypto::ct_eq(computed_cksum, received_cksum) {
        return Err(KerberosError::Gss("MIC token checksum mismatch".into()));
    }
    Ok(seqnum)
}

// ===========================================================================
// RFC 4121 §4.2.6.2 — GSS_Wrap token (confidential)
// ===========================================================================

/// Generate an RFC 4121 confidential GSS_Wrap token (0x0504, Sealed flag set).
///
/// The payload is encrypted with AES-CTS using a key derived from the session
/// key (usage | 0xAA). The plaintext structure is:
///   confounder(16) || payload || embedded_header(16)
///
/// The EC field is 0 (checksum embedded in ciphertext), and the RRC field
/// may be non-zero (see [RFC 4121 §4.2.5]).
pub fn gss_wrap_token_confidential(
    etype: crypto::Etype,
    session_key: &[u8],
    payload: &[u8],
    seq_num: u64,
    is_acceptor: bool,
) -> Result<Vec<u8>> {
    let usage = if is_acceptor {
        GSS_USAGE_ACCEPTOR_SEAL
    } else {
        GSS_USAGE_INITIATOR_SEAL
    };
    let flags: u8 = if is_acceptor { 0x03 } else { 0x02 }; // bit0=acceptor, bit1=sealed
    let ec: u16 = 0; // checksum embedded in ciphertext
    // RRC: right rotation count (RFC 4121 §4.2.5).
    // The ciphertext is right-rotated by RRC bits before transmission.
    // A non-zero value helps obscure the plaintext length boundary.
    // Use 0 for now (caller can override for non-test scenarios).
    let rrc: u16 = 0;

    // Build embedded header
    let mut emb_hdr = Vec::with_capacity(16);
    emb_hdr.extend_from_slice(&[0x05, 0x04]); // TOK_ID
    emb_hdr.push(flags);
    emb_hdr.push(0xFF); // filler
    emb_hdr.extend_from_slice(&ec.to_be_bytes());
    emb_hdr.extend_from_slice(&rrc.to_be_bytes());
    emb_hdr.extend_from_slice(&seq_num.to_be_bytes());

    // Confounder (16 random bytes)
    let mut confounder = vec![0u8; 16];
    if getrandom::fill(&mut confounder).is_err() {
        // A predictable confounder breaks WRAP confidentiality; fail closed.
        return Err(KerberosError::Gss(
            "failed to generate random WRAP confounder".into(),
        ));
    }

    // Plaintext = confounder || payload || embedded_header
    let mut plaintext = Vec::new();
    plaintext.extend_from_slice(&confounder);
    plaintext.extend_from_slice(payload);
    plaintext.extend_from_slice(&emb_hdr);

    // Ke = DK(session_key, usage | 0xAA)
    let ke = crypto::dk_for(etype, session_key, &crypto::usage_constant(usage, 0xAA))?;

    // AES-CTS encrypt (IV=0)
    let iv = vec![0u8; 16];
    let ciphertext = crypto::cts_encrypt_for(etype, &ke, &iv, &plaintext)?;

    // Build token header
    let mut token = Vec::with_capacity(16 + ciphertext.len());
    token.extend_from_slice(&[0x05, 0x04]); // TOK_ID
    token.push(flags);
    token.push(0xFF); // filler
    token.extend_from_slice(&ec.to_be_bytes()); // EC=0
    token.extend_from_slice(&rrc.to_be_bytes()); // RRC=0
    token.extend_from_slice(&seq_num.to_be_bytes()); // seqnum
    token.extend_from_slice(&ciphertext);

    Ok(token)
}

/// 缓冲区左旋转 nbits 位 (RFC 4121 RRC).
fn rotate_buf_left(data: &[u8], nbits: usize) -> Vec<u8> {
    let len = data.len();
    if len == 0 || nbits.is_multiple_of(len * 8) {
        return data.to_vec();
    }
    let nbits = nbits % (len * 8);
    let nbytes = nbits / 8;
    let remain = nbits % 8;
    let mut result = vec![0u8; len];
    for (i, slot) in result.iter_mut().enumerate() {
        let src_idx = (i + nbytes) % len;
        let next_idx = (src_idx + 1) % len;
        let hi = data[src_idx] << remain;
        let lo = if remain == 0 {
            0
        } else {
            data[next_idx] >> (8 - remain)
        };
        *slot = hi | lo;
    }
    result
}

/// krb5 机制 OID：1.2.840.113554.1.2.2。
pub const KRB5_OID: &[u8] = &[0x2A, 0x86, 0x48, 0x86, 0xF7, 0x12, 0x01, 0x02, 0x02];

/// 将 Kerberos 令牌 (AP-REQ) 封装为 GSS InitialContextToken 格式：
///
/// ```text
/// GSS InitialContextToken ::= [APPLICATION 0] IMPLICIT SEQUENCE {
///     thisMech           MechType,           -- krb5 OID (11 bytes TLV)
///     innerContextToken  [INNER TOKEN FORMAT]
/// }
/// ```
///
/// MIT krb5 的 inner token 格式包含 RFC 1964 的 TOKEN_ID：
///
/// ```text
/// [APPLICATION 0] { OID, 0x01 0x00, AP-REQ DER }   -- 发起方
/// [APPLICATION 0] { OID, 0x02 0x00, AP-REP DER }   -- 接受方
/// ```
///
/// 兼容 MIT krb5 / Java GSS-API 的 acceptSecContext() 处理流程，
/// 要求 token 必须包含 OID + TOKEN_ID + AP-REQ 的完整封装。
pub fn wrap_gss_initial_token(inner_der: &[u8]) -> Vec<u8> {
    let oid_der = tlv(0x06, KRB5_OID); // OID tag + value = 11 bytes
    // MIT krb5 inner token: TOKEN_ID(0x01 0x00) + kerberos token
    let tok_id: &[u8] = &[0x01, 0x00]; // TOKEN_ID_INITIATOR (AP-REQ)
    let content_len = oid_der.len() + 2 + inner_der.len();
    let mut out = vec![0x60]; // [APPLICATION 0]
    out.extend(der_len(content_len));
    out.extend_from_slice(&oid_der);
    out.extend_from_slice(tok_id);
    out.extend_from_slice(inner_der);
    out
}

/// 从 GSS InitialContextToken 中剥离 OID + TOKEN_ID 包装，返回内层 Kerberos 令牌。
///
/// 输入格式: `[APPLICATION 0] { OID(11 bytes), TOKEN_ID(2 bytes), inner_token }`
/// - 发起方: TOKEN_ID = 0x0100 → 返回 AP-REQ DER
/// - 接受方: TOKEN_ID = 0x0200 → 返回 AP-REP DER
pub fn unwrap_gss_token(token: &[u8]) -> Result<Vec<u8>> {
    if token.len() < 2 {
        return Err(KerberosError::Gss("token too short for GSS wrapper".into()));
    }
    if token[0] != 0x60 {
        return Err(KerberosError::Gss(format!(
            "expected GSS InitialContextToken [APPLICATION 0] (0x60), got 0x{:02x}",
            token[0]
        )));
    }
    let (content_len, len_bytes) = read_len(&token[1..])?;
    // `content_len` is peer-controlled; use checked arithmetic so a malformed token
    // (e.g. 8-byte length 0xFF..FF) returns `Asn1` instead of overflowing/panicking.
    let content_start = 1usize
        .checked_add(len_bytes)
        .ok_or_else(|| KerberosError::Asn1("GSS token header length overflow".into()))?;
    let content_end = content_start
        .checked_add(content_len)
        .ok_or_else(|| KerberosError::Asn1("GSS token length overflow".into()))?;
    if content_end > token.len() {
        return Err(KerberosError::Asn1(
            "truncated GSS InitialContextToken".into(),
        ));
    }
    let content = &token[content_start..content_end];
    // 跳过 OID: tag=0x06, len=0x09, value=9 字节 = 共 11 bytes
    let oid_tlv_len = 11; // 0x06 + 0x09 + 9 bytes
    if content.len() < oid_tlv_len + 2 || content[0] != 0x06 || content[1] != 0x09 {
        return Err(KerberosError::Gss("expected krb5 OID in GSS token".into()));
    }
    if &content[2..11] != KRB5_OID {
        return Err(KerberosError::Gss("unexpected OID in GSS token".into()));
    }
    // 跳过 TOKEN_ID: 2 bytes (0x01 0x00 or 0x02 0x00)
    Ok(content[oid_tlv_len + 2..].to_vec())
}

// ===========================================================================
// AP-REQ / AP-REP (RFC 4120 §5.5)
// ===========================================================================

/// AP-REQ 构建参数（来自 TGS-REP 的票据 + 会话密钥）。
pub struct ApReqOptions<'a> {
    pub cname: &'a PrincipalName,
    pub crealm: &'a str,
    /// 已编码的 Ticket DER。
    pub ticket_der: &'a [u8],
    pub session_etype: Etype,
    pub session_key: &'a [u8],
    pub ctime: &'a str,
    pub cusec: i32,
    pub seq_number: Option<u32>,
    pub subkey: Option<EncryptionKey>,
}

/// 构建 AP-REQ 并封装为 GSS InitialContextToken。
///
/// 包含 RFC 4121 §4.1 要求的 GSS channel binding checksum（空 binding）。
pub fn build_ap_req_token(opts: &ApReqOptions) -> Result<Vec<u8>> {
    // GSS channel binding checksum (type 0x8003 = CKSUMTYPE_KG_CB):
    //
    // MIT krb5 的 make_gss_checksum() 构造的 checksum 值格式（init_sec_context.c:330）:
    //
    //   [4 bytes LE]:  channel binding digest length (= 16 for MD5)
    //   [16 bytes]:     channel binding digest (16 zero bytes = GSS_C_NO_CHANNEL_BINDINGS)
    //   [4 bytes LE]:   GSS flags
    //
    // 接受端 process_checksum() 会验证:
    //   - checksum length >= 24 (MIN_8003_LEN)
    //   - cb_len == 16 (CB_MD5_LEN)
    //   - channel binding data 匹配
    //
    // Java acceptor (MIT krb5 JNI) 通过此处理函数校验。
    let cksumtype_val: i32 = 0x8003;
    // GSS flags: MUTUAL | REPLAY | SEQUENCE | INTEG
    // MIT krb5 GSS-API flag values (gssapi.h)：
    //   GSS_C_DELEG_FLAG   = 1   (bit 0)  - 我们不设置, 不委托
    //   GSS_C_MUTUAL_FLAG  = 2   (bit 1)  - ✓ 需要双向认证
    //   GSS_C_REPLAY_FLAG  = 4   (bit 2)  - ✓ 防重放
    //   GSS_C_SEQUENCE_FLAG= 8   (bit 3)  - ✓ 序列号保护
    //   GSS_C_CONF_FLAG    = 16  (bit 4)  - 不需要(明文)
    //   GSS_C_INTEG_FLAG   = 32  (bit 5)  - ✓ 完整性
    let gss_flags: u32 = 2 | 4 | 8 | 32; // = 0x002E
    // Java JDK 的 OverloadedChecksum 使用相同 flag 定义,
    // DELEG_FLAG=1, 若 bit0=1 则会尝试解析 KRB_CRED 委派扩展.
    let cksum_value = {
        let mut v = Vec::with_capacity(24);
        // cb_len = 16 (CB_MD5_LEN), little-endian
        v.extend_from_slice(&16u32.to_le_bytes());
        // null channel binding: 16 zero bytes (MD5 hash of no input)
        v.extend_from_slice(&[0u8; 16]);
        // GSS flags, little-endian
        v.extend_from_slice(&gss_flags.to_le_bytes());
        v
    };
    let cksum = {
        let mut inner = Vec::new();
        inner.extend(ctx_int(0, cksumtype_val));
        inner.extend(tlv_ctx(1, &tlv(0x04, &cksum_value)));
        tlv_seq(&inner)
    };

    let auth = Authenticator {
        authenticator_vno: 5,
        crealm: opts.crealm.to_string(),
        cname: opts.cname.clone(),
        cksum: Some(cksum),
        cusec: opts.cusec,
        ctime: opts.ctime.to_string(),
        subkey: opts.subkey.clone(),
        seq_number: opts.seq_number,
    };
    let auth_der = encode_authenticator(&auth);
    // 使用 MIT krb5 兼容加密模式 (HMAC over plaintext, 而非 over ciphertext).
    //
    // Java acceptor 通过 MIT krb5 JNI 调用 krb5int_dk_decrypt() 解密 Authenticator,
    // 其流程为:
    //   1. Decrypt → plaintext (= confounder || auth_der)
    //   2. HMAC(Ki, plaintext) → compare with received MAC
    //
    // 所以发送时必须使用 HMAC over plaintext 的 encrypt(), 而非
    // encrypt_rfc3962() (HMAC over ciphertext, 用于非 JNI 场景).
    let enc_auth_cipher = crypto::encrypt(
        opts.session_etype,
        opts.session_key,
        KEY_USAGE_AP_REQ_AUTH,
        &auth_der,
    )?;
    let enc_auth = EncryptedData {
        etype: opts.session_etype as i32,
        kvno: None,
        cipher: enc_auth_cipher,
    };
    let ap_req_der = encode_ap_req(opts.ticket_der, &enc_auth);
    Ok(wrap_gss_initial_token(&ap_req_der))
}

/// 验证 acceptor 回送的 AP-REP GSS InitialContextToken（始终严格双向认证）。
///
/// GSSAPI 的 mutual authentication 是协议默认行为：客户端发送 `GSS_C_MUTUAL_FLAG`
/// 后, 服务端必须回 AP-REP 证明自己持有正确的服务票据会话密钥。因此这里**始终**执行
/// 严格验证:
///   - 只有用预期的 key usage 解密成功（即 `crypto::decrypt` 的 HMAC 校验通过, 证明
///     对端持有正确的会话密钥）才接受该 AP-REP;
///   - 一旦某个 usage 的 HMAC 校验通过但 `EncAPRepPart` 结构解析失败, 立即判定认证
///     失败并报错, 不再回退到其它 usage —— 杜绝「用错误 usage 碰巧解析出结构」的
///     伪认证路径;
///   - ctime / cusec 必须与客户端发送的 Authenticator 一致。
///
/// 不再提供「验证失败仅告警、继续握手」的非严格模式: 那会掩盖未验证服务端身份的
/// 中间人攻击, 且与「配置正确时日常就是双向严格验证」的事实相悖。
pub fn verify_ap_rep_token(
    token: &[u8],
    expected_etype: Etype,
    decrypt_key: &[u8],
    expected_ctime: &str,
    expected_cusec: i32,
) -> Result<EncApRepPart> {
    // acceptor 的 AP-REP 也被封装在 GSS InitialContextToken 中:
    // [APPLICATION 0] { OID, AP-REP }
    let inner = unwrap_gss_token(token)?;
    let enc_part = decode_ap_rep(&inner)?;
    //
    // 加密与 usage:
    //   - SunJGSS (real Kafka brokers) 用 key usage 12 + HMAC-over-plaintext
    //     (与本 crate 的 `decrypt` 约定一致);
    //   - RFC 4120 约定 key usage 15。
    // 依次尝试 usage 12 与 15。`crypto::decrypt` 仅在 HMAC 校验通过时才返回
    // 明文, 因此某个 usage 的「解密成功」即证明对端用了该 usage 且密钥正确
    // —— 这是严格认证的关键。
    //
    // EncAPRepPart 明文布局: RFC 4120 定义 `EncAPRepPart ::= [APPLICATION 27]
    // SEQUENCE {...}`, 其 DER 以 `0x7b` (即 [APPLICATION 27]) 开头; 本 crate
    // 自测/旧布局则直接是裸 `SEQUENCE` (0x30)。`decode_enc_ap_rep_part` 已能
    // 真正解析并剥掉 `[APPLICATION 27]` 外层包装, 因此这里对完整明文只调用一次,
    // 无需任何偏移 trick。
    let usages: &[u32] = &[KEY_USAGE_AP_REP_ENC_PART, KEY_USAGE_AP_REP_ENC_PART_RFC4120];
    let mut last_err = None;
    for usage in usages {
        let plain = match crypto::decrypt(expected_etype, decrypt_key, *usage, &enc_part.cipher) {
            Ok(p) => p,
            Err(e) => {
                last_err = Some(e);
                // 该 usage 的 HMAC 校验失败 → 解密被拒。继续尝试下一个 usage
                // (SunJGSS 失败则试 RFC 4120)。
                continue;
            }
        };
        match decode_enc_ap_rep_part(&plain) {
            Ok(part) => {
                if part.ctime != expected_ctime {
                    return Err(KerberosError::Gss(format!(
                        "AP-REP ctime mismatch: expected {expected_ctime}, got {}",
                        part.ctime
                    )));
                }
                if part.cusec != expected_cusec {
                    return Err(KerberosError::Gss(format!(
                        "AP-REP cusec mismatch: expected {expected_cusec}, got {}",
                        part.cusec
                    )));
                }
                return Ok(part);
            }
            Err(e) => {
                let desc = e.to_string();
                // 该 usage 的 HMAC 已通过（证明对端持有正确的服务票据会话密钥），
                // 但 EncAPRepPart 结构解析失败 → 说明格式异常，判定认证失败，
                // 不再回退到其它 usage（避免掩盖伪造或协议不兼容）。
                return Err(KerberosError::Gss(format!(
                    "AP-REP enc-part failed to decode under the verified key usage {}: {}",
                    usage, desc
                )));
            }
        }
    }
    Err(last_err.unwrap_or_else(|| KerberosError::Asn1("AP-REP encrypted part is empty".into())))
}

/// Extract AP-REQ from a GSS InitialContextToken, returning (Ticket, encrypted Authenticator).
pub fn unwrap_ap_req_token(token: &[u8]) -> Result<(Ticket, EncryptedData)> {
    let inner = unwrap_gss_token(token)?;
    decode_ap_req(&inner)
}

// ===========================================================================
// GSS-API 上下文 — SASL/GSSAPI server-first 多轮握手驱动 trait
// ===========================================================================

/// Kerberos GSS-API (krb5 mechanism) authentication context.
///
/// Designed for server-first multi-round SASL/GSSAPI services (e.g. Kafka, LDAP):
///
/// 1. [`Self::initial_token`] — returns the first client token (wrapped AP-REQ GSS token)
/// 2. [`Self::handle_challenge`] — processes the peer's challenge (AP-REP),
///    returns `None` when authentication is complete; caller sends an empty token to finish
/// 3. [`Self::is_complete`] — checks whether the context is established
pub trait GssContext: Send {
    /// Returns the first GSS token to send to the acceptor (AP-REQ).
    fn initial_token(&mut self) -> Result<Vec<u8>>;

    /// Process the challenge token (AP-REP) returned by the acceptor.
    ///
    /// Returns `None` when the context is established; caller should send an empty token to finish.
    fn handle_challenge(&mut self, challenge: &[u8]) -> Result<Option<Vec<u8>>>;

    /// Whether the context has been fully established.
    fn is_complete(&self) -> bool;

    /// After successful authentication, returns the authorized principal (client principal).
    fn authorized_principal(&self) -> Option<&str> {
        None
    }

    /// Standard GSS-API `init_sec_context` style step interface (recommended for external use).
    ///
    /// Unifies [`Self::initial_token`] / [`Self::handle_challenge`] into a single loop:
    ///
    /// - First call with `None` returns `Ok(Some(token))` — the first token to send to the acceptor (AP-REQ);
    /// - Subsequent calls with `Some(challenge)` (acceptor's reply token) return the next token to send;
    /// - When the handshake completes, returns `Ok(None)` and [`Self::is_complete`] becomes `true`.
    ///
    /// ```ignore
    /// let mut ctx = gss.context_for("kafka/broker.example.com").await?;
    /// let mut out = ctx.step(None)?.unwrap(); // AP-REQ
    /// while let Some(token) = ctx.step(Some(&send_recv(out))).await? { out = token; }
    /// ```
    fn step(&mut self, input: Option<&[u8]>) -> Result<Option<Vec<u8>>> {
        // 上下文已建立时，GSS 循环优雅地返回 None 而非对多余挑战令牌报错，
        // 使标准 `while let Some(tok) = ctx.step(...)` 循环自然收尾。
        if self.is_complete() {
            return Ok(None);
        }
        match input {
            None => Ok(Some(self.initial_token()?)),
            Some(challenge) => self.handle_challenge(challenge),
        }
    }
}

// ===========================================================================
// NativeGssContext
// ===========================================================================

enum GssState {
    Init,
    AwaitingReply { ctime: String, cusec: i32 },
    AwaitingWrap, // AP-REP confirmed, awaiting GSS_WRAP token
    Established,
}

/// Native GSS context implementation based on krb5-gss KDC tickets.
pub struct NativeGssContext {
    state: GssState,
    service_ticket: Vec<u8>,
    session_etype: Etype,
    /// Active session key. `Zeroizing` wipes the bytes on drop / when replaced by an
    /// AP-REP subkey (R-07).
    session_key: Zeroizing<Vec<u8>>,
    /// Subkey generated by the initiator (if any), used for per-message protection instead of session_key.
    subkey: Option<(Etype, Zeroizing<Vec<u8>>)>,
    cname: PrincipalName,
    crealm: String,
    auth_principal: Option<String>,
    seq_send: u64,
    seq_recv: u64,
    /// Ticket end time (GeneralizedTime), used for GSS_Context_time.
    ticket_endtime: String,
    #[expect(dead_code)]
    /// Wall-clock snapshot when the context was created, used for lifetime calculation.
    context_start: SystemTime,
}

impl NativeGssContext {
    /// Build a GSS context from an already-acquired KDC ticket + session key.
    pub fn from_acquired(mut ticket: AcquiredTicket) -> Self {
        // `AcquiredTicket` has a zeroizing `Drop` impl, so its fields cannot be moved
        // out directly; take them and let the ticket's Drop run over empty buffers.
        Self {
            state: GssState::Init,
            service_ticket: std::mem::take(&mut ticket.ticket_der),
            session_etype: ticket.session_etype,
            session_key: Zeroizing::new(std::mem::take(&mut ticket.session_key)),
            subkey: None,
            cname: std::mem::replace(
                &mut ticket.cname,
                PrincipalName {
                    name_type: 0,
                    name_string: Vec::new(),
                },
            ),
            crealm: std::mem::take(&mut ticket.crealm),
            auth_principal: None,
            seq_send: 1,
            seq_recv: 0,
            ticket_endtime: std::mem::take(&mut ticket.endtime),
            context_start: SystemTime::now(),
        }
    }

    /// Build a non-confidential GSS_Wrap token for the given QOP / max_buffer.
    ///
    /// Corresponds to GSS-API `gss_wrap`. Uses the active key (subkey if set, else session_key).
    /// Caller manages sequence number; see [`Self::wrap_next`] for auto-managed version.
    pub fn wrap(&self, qop: u8, max_buffer: u32, seq_num: u64) -> Result<Vec<u8>> {
        let (etype, key) = self.active_key();
        gss_wrap_token(etype, key, qop, max_buffer, seq_num)
    }

    /// Unwrap an RFC 4121 GSS_WRAP token from the acceptor (non-confidential or confidential).
    ///
    /// Corresponds to GSS-API `gss_unwrap`: verifies the checksum / decrypts the payload
    /// and performs strict sequence number validation (replay detection). The sequence
    /// number is taken from the token header (non-confidential) or the authenticated
    /// embedded header (confidential, RFC 4121 §4.2.5) — in both cases only after the
    /// integrity check has passed.
    pub fn unwrap(&mut self, token: &[u8]) -> Result<Vec<u8>> {
        let (payload, seq) = {
            let (etype, key) = self.active_key();
            gss_unwrap_wrap_token(etype, key, token)?
        };
        self.accept_recv_seq(seq)?;
        Ok(payload)
    }

    /// Build a non-confidential GSS_Wrap token with auto-incremented sequence number.
    ///
    /// The preferred method for post-handshake per-message protection.
    pub fn wrap_next(&mut self, qop: u8, max_buffer: u32) -> Result<Vec<u8>> {
        let seq = self.next_send_seq()?;
        let (etype, key) = self.active_key();
        gss_wrap_token(etype, key, qop, max_buffer, seq)
    }

    /// Generate an RFC 4121 MIC token (sign-only integrity) with auto-incremented sequence number.
    pub fn mic_token(&mut self, data: &[u8]) -> Result<Vec<u8>> {
        let seq = self.next_send_seq()?;
        let (etype, key) = self.active_key();
        gss_mic_token(etype, key, data, seq, false)
    }

    /// Verify an RFC 4121 MIC token from the acceptor and enforce replay/ordering.
    ///
    /// The checksum is verified first; only then is the token's `SND_SEQ` compared with
    /// the receive sequence and the context advanced. A token whose checksum fails (or
    /// which is malformed) therefore never consumes a sequence number, while a replayed
    /// or out-of-order token is rejected with [`KerberosError::Gss`] even though its
    /// checksum is valid.
    ///
    /// `SND_SEQ` is shared with [`Self::unwrap`] in the receive direction (RFC 4121
    /// §4.2), so MIC and WRAP tokens from the acceptor must be strictly increasing
    /// across both token types. Returns the verified sequence number.
    pub fn verify_mic_token(&mut self, token: &[u8], data: &[u8]) -> Result<u64> {
        let seq = {
            let (etype, key) = self.active_key();
            verify_gss_mic_token(etype, key, token, data, true)?
        };
        self.accept_recv_seq(seq)?;
        Ok(seq)
    }

    /// GSS_Context_time: return the remaining lifetime of the context in seconds.
    ///
    /// The remaining time is computed from the ticket end time minus the current time.
    /// Returns 0 if the ticket has expired.
    pub fn context_time(&self) -> Result<u32> {
        let endtime_str = self.ticket_endtime.trim_end_matches('Z');
        if endtime_str.len() != 14 {
            return Err(KerberosError::Gss("invalid ticket endtime format".into()));
        }
        let parse_field = |start: usize, len: usize| -> Result<u64> {
            endtime_str[start..start + len]
                .parse::<u64>()
                .map_err(|_| KerberosError::Gss("invalid ticket endtime number".into()))
        };
        let year = parse_field(0, 4)?;
        let month = parse_field(4, 2)?;
        let day = parse_field(6, 2)?;
        let hour = parse_field(8, 2)?;
        let min = parse_field(10, 2)?;
        let sec = parse_field(12, 2)?;

        // Approximate: convert to seconds since UNIX epoch using a simple calculation.
        let days_since_epoch = |y: u64, m: u64, d: u64| -> u64 {
            let y = if m <= 2 { y - 1 } else { y };
            let m = if m <= 2 { m + 12 } else { m };
            // Gregorian calendar: days from 1970-01-01
            365 * y + y / 4 - y / 100 + y / 400 + (153 * (m - 3) + 2) / 5 + d - 719469
        };
        let end_secs = days_since_epoch(year, month, day) * 86400 + hour * 3600 + min * 60 + sec;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        Ok(if end_secs > now {
            (end_secs - now) as u32
        } else {
            0
        })
    }

    /// GSS_Inquire_context: return the negotiated context flags.
    ///
    /// Returns the standard GSS context flags (MUTUAL | REPLAY | SEQUENCE | INTEG = 0x002E).
    /// The caller can use this to check which security services are available.
    pub fn context_flags(&self) -> u32 {
        2 | 4 | 8 | 32 // GSS_C_MUTUAL | GSS_C_REPLAY | GSS_C_SEQUENCE | GSS_C_INTEG
    }

    /// Return the session encryption type in use (after subkey negotiation, if any).
    pub fn current_etype(&self) -> Etype {
        self.subkey.as_ref().map_or(self.session_etype, |(e, _)| *e)
    }

    /// GSS_Wrap_size_limit: compute the maximum input size for a GSS_Wrap token
    /// that must fit within `req_output_size` bytes.
    ///
    /// `conf_req_flag`: true for confidentiality (encrypted), false for integrity-only.
    /// Returns the maximum input payload size, or 0 if the overhead exceeds the output buffer.
    pub fn wrap_size_limit(&self, conf_req_flag: bool, req_output_size: u32) -> u32 {
        gss_wrap_size_limit(self.session_etype, conf_req_flag, req_output_size)
    }

    /// Return the effective (subkey or session) key pair for per-message tokens.
    fn active_key(&self) -> (Etype, &[u8]) {
        self.subkey.as_ref().map_or(
            (self.session_etype, self.session_key.as_slice()),
            |(e, k)| (*e, k.as_slice()),
        )
    }

    /// Next outgoing `SND_SEQ`, failing closed if the 64-bit sequence is exhausted.
    ///
    /// Concrete (non-`gss_next_seq`) sequence numbers are used here, so `seq + 1`
    /// must never wrap: a wrapped number would silently replay an old sequence.
    fn next_send_seq(&mut self) -> Result<u64> {
        let seq = self.seq_send;
        self.seq_send = seq.checked_add(1).ok_or_else(|| {
            KerberosError::Gss("GSS send sequence number overflow (SND_SEQ exhausted)".into())
        })?;
        Ok(seq)
    }

    /// Validate and consume an incoming `SND_SEQ` (shared by WRAP and MIC tokens).
    ///
    /// Sequence numbers must never go backwards: a token whose SND_SEQ is lower than
    /// the next expected value is a replay or an out-of-order delivery and is rejected.
    /// The stored counter is advanced with `checked_add`; exhausting u64 fails closed.
    fn accept_recv_seq(&mut self, seq: u64) -> Result<()> {
        if seq < self.seq_recv {
            return Err(KerberosError::Gss(format!(
                "GSS replay/ordering violation: got SND_SEQ {seq}, expected >= {}",
                self.seq_recv
            )));
        }
        self.seq_recv = seq.checked_add(1).ok_or_else(|| {
            KerberosError::Gss("GSS receive sequence number overflow (SND_SEQ exhausted)".into())
        })?;
        Ok(())
    }
}

/// GSS_Wrap_size_limit: compute the maximum input size for a GSS_Wrap token
/// that must fit within `req_output_size` bytes.
///
/// Non-confidential overhead: 16 (header) + 12 (checksum) = 28 bytes.
/// Confidential overhead: 16 (header) + 16 (confounder) + 16 (embedded header) = 48 bytes
///   (ciphertext = confounder + payload + embedded_header, no CTS expansion).
pub fn gss_wrap_size_limit(_etype: Etype, conf_req_flag: bool, req_output_size: u32) -> u32 {
    let overhead: u32 = if conf_req_flag {
        48 // 16 header + 16 confounder + 16 embedded header
    } else {
        28 // 16 header + 12 checksum
    };
    req_output_size.saturating_sub(overhead)
}

impl NativeGssContext {
    /// Enable subkey generation for per-message protection.
    ///
    /// When enabled, `initial_token` will include a random subkey in the Authenticator.
    /// Subsequent per-message tokens (wrap/MIC) use the subkey instead of the TGS
    /// session key, enhancing security by limiting exposure of the long-term key.
    /// Disabled by default for backward compatibility.
    pub fn with_subkey(mut self) -> Self {
        self.subkey = Some((self.session_etype, Zeroizing::new(Vec::new())));
        self
    }
}

impl GssContext for NativeGssContext {
    fn initial_token(&mut self) -> Result<Vec<u8>> {
        match &self.state {
            GssState::Init => {}
            _ => {
                return Err(KerberosError::Gss(
                    "initial_token called more than once or after establish".into(),
                ));
            }
        }
        let (ctime, cusec) = utc_now_with_micros();
        let subkey_opt = if self.subkey.is_some() {
            let subkey_bytes = crypto::random_key(self.session_etype)?;
            self.subkey = Some((self.session_etype, Zeroizing::new(subkey_bytes.clone())));
            Some(EncryptionKey {
                keytype: self.session_etype as i32,
                keyvalue: subkey_bytes,
            })
        } else {
            None
        };
        let opts = ApReqOptions {
            cname: &self.cname,
            crealm: &self.crealm,
            ticket_der: &self.service_ticket,
            session_etype: self.session_etype,
            session_key: &self.session_key,
            ctime: &ctime,
            cusec,
            seq_number: Some(1),
            subkey: subkey_opt,
        };
        let token = build_ap_req_token(&opts)?;
        self.state = GssState::AwaitingReply { ctime, cusec };
        Ok(token)
    }

    fn handle_challenge(&mut self, challenge: &[u8]) -> Result<Option<Vec<u8>>> {
        match &self.state {
            GssState::AwaitingReply { ctime, cusec } => {
                let ctime = ctime.clone();
                let cusec = *cusec;

                // 验证 AP-REP (双向认证)。GSSAPI mutual authentication 是协议默认:
                // 客户端发送 GSS_C_MUTUAL_FLAG 后, acceptor 必须回 AP-REP 证明身份。
                // 因此这里始终严格验证 —— 无法验证或缺失 AP-REP 直接中断握手 (防伪造 acceptor /
                // 中间人), 不提供「仅告警继续握手」的非严格路径。
                if challenge.is_empty() {
                    return Err(KerberosError::Gss(
                        "expected AP-REP challenge but received empty token".into(),
                    ));
                }
                match verify_ap_rep_token(
                    challenge,
                    self.session_etype,
                    &self.session_key,
                    &ctime,
                    cusec,
                ) {
                    Ok(part) => {
                        if let Some(sk) = part.subkey {
                            let keytype = sk.keytype;
                            self.session_etype =
                                Etype::from_u32(keytype as u32).unwrap_or(self.session_etype);
                            // Replacing the old key drops its `Zeroizing` buffer, wiping it.
                            self.session_key = Zeroizing::new(sk.into_keyvalue());
                        }
                    }
                    Err(e) => {
                        return Err(KerberosError::Gss(format!(
                            "AP-REP verification failed: {e}"
                        )));
                    }
                }

                self.state = GssState::AwaitingWrap;
                // 返回空 token → 第 3 轮: acceptor 发回 GSS_WRAP token
                Ok(Some(Vec::new()))
            }
            GssState::AwaitingWrap => {
                // ── 第 3 轮: 收到 GSS_WRAP token (32 bytes, 0x0504...) ──
                if challenge.len() < 2 || challenge[0] != 0x05 || challenge[1] != 0x04 {
                    return Err(KerberosError::Gss(format!(
                        "expected GSS_WRAP token (0x0504), got 0x{:02x}{:02x}",
                        challenge.first().copied().unwrap_or(0),
                        challenge.get(1).copied().unwrap_or(0),
                    )));
                }

                // 解包 GSS_WRAP: 提取 QOP 和 max buffer
                let (payload, _seq) =
                    gss_unwrap_wrap_token(self.session_etype, &self.session_key, challenge)?;
                if payload.len() < 4 {
                    return Err(KerberosError::Gss(format!(
                        "WRAP negotiation token payload too short: {} bytes (need 4)",
                        payload.len()
                    )));
                }

                let server_qop = payload[0];
                let max_buf =
                    ((payload[1] as u32) << 16) | ((payload[2] as u32) << 8) | (payload[3] as u32);

                // 构造客户端 WRAP token (使用 acceptor 协商的 QOP 和合理的 buffer size)
                let client_qop = server_qop;
                let client_max_buf = max_buf.min(0x100000); // 限制为 1MB
                let seq = self.next_send_seq()?;

                let client_wrap = gss_wrap_token(
                    self.session_etype,
                    &self.session_key,
                    client_qop,
                    client_max_buf,
                    seq,
                )?;

                // 认证完成
                self.auth_principal = Some(format!(
                    "{}@{}",
                    self.cname.name_string.join("/"),
                    self.crealm
                ));
                self.state = GssState::Established;

                Ok(Some(client_wrap))
            }
            GssState::Init => Err(KerberosError::Gss(
                "handle_challenge called before initial_token".into(),
            )),
            GssState::Established => Err(KerberosError::Gss(
                "handle_challenge called after context already established".into(),
            )),
        }
    }

    fn is_complete(&self) -> bool {
        matches!(self.state, GssState::Established)
    }

    fn authorized_principal(&self) -> Option<&str> {
        self.auth_principal.as_deref()
    }
}

// ===========================================================================
// 工厂函数
// ===========================================================================

/// Asynchronously create a GSS context: first acquire a service ticket from the KDC via `transport`, then build a [`NativeGssContext`].
///
/// `service` is in `service/hostname` format, e.g. `kafka/broker.example.com`
/// or `host/server.example.com`. Any service that interoperates with the krb5 GSS mechanism can be used.
pub async fn acquire_gss_context(
    creds: &KerberosCredentials,
    transport: &dyn KdcTransport,
    service: &str,
) -> Result<Box<dyn GssContext>> {
    let client = KerberosClient::new(creds).map_err(|e| {
        KerberosError::InvalidCredential(format!("create KerberosClient failed: {e}"))
    })?;
    let ticket = client
        .acquire_service_ticket(transport, service)
        .await
        .map_err(|e| {
            KerberosError::Protocol(format!("acquire_service_ticket('{service}') failed: {e}"))
        })?;
    Ok(Box::new(NativeGssContext::from_acquired(ticket)))
}

// ===========================================================================
// GssClient — high-level facade: combines KDC ticket acquisition + GSS context for one-stop integration
// ===========================================================================

/// High-level GSS client: combines KDC ticket acquisition + GSS context, providing **one-stop GSSAPI integration**.
///
/// Given credentials + KDC transport, call [`GssClient::context_for`] to obtain a
/// [`NativeGssContext`] that has already acquired a ticket from the KDC. The caller then uses
/// the standard GSS loop (`GssContext::step`) to complete the handshake with the acceptor.
/// This decouples the GSS layer from the specific transport (Kafka SASL / LDAP / raw TCP):
///
/// ```no_run
/// # async fn run() -> krb5_gss::Result<()> {
/// use krb5_gss::{KerberosCredentials, GssClient, gss::GssContext};
/// let creds = KerberosCredentials::new("client@EXAMPLE.COM").with_keytab("/path/krb5.keytab");
/// let gss = GssClient::new(&creds, "kdc.example.com", 88)?;
/// let mut ctx = gss.context_for("kafka/broker.example.com").await?;
/// let mut out = ctx.step(None)?.unwrap();        // AP-REQ
/// // out = send_to_acceptor_and_recv(out);        // application-layer transport (SASL frames, etc.)
/// // while let Some(tok) = ctx.step(Some(&resp))? { out = tok; /* send again */ }
/// # let _ = out; Ok(())
/// # }
/// ```
pub struct GssClient {
    krb5: Krb5Client,
}

impl GssClient {
    /// Create with a custom KDC transport (does not require tokio).
    pub fn with_transport(
        creds: &KerberosCredentials,
        transport: Box<dyn KdcTransport>,
    ) -> Result<Self> {
        Ok(Self {
            krb5: Krb5Client::with_transport(creds, transport)?,
        })
    }

    /// Create with the built-in tokio TCP KDC transport.
    pub fn new(creds: &KerberosCredentials, kdc_host: &str, kdc_port: u16) -> Result<Self> {
        Ok(Self {
            krb5: Krb5Client::new(creds, kdc_host, kdc_port)?,
        })
    }

    /// Obtain a GSS context for the specified service (KDC ticket already acquired, ready for acceptor handshake).
    ///
    /// The returned [`NativeGssContext`] can be driven directly with [`GssContext::step`] for the handshake;
    /// after the handshake, use [`NativeGssContext::wrap`] / [`NativeGssContext::unwrap`] for per-message protection.
    pub async fn context_for(&self, service: &str) -> Result<NativeGssContext> {
        let ticket = self.krb5.acquire_service_ticket(service).await?;
        Ok(NativeGssContext::from_acquired(ticket))
    }
}

// Time helper functions have been moved to the kerberos::util module

// ===========================================================================
// 测试
// ===========================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kerberos::asn1::{decode_authenticator, encode_enc_data, encode_ticket, tlv_app};

    fn fake_ticket() -> Vec<u8> {
        encode_ticket(&Ticket {
            tkt_vno: 5,
            realm: "EXAMPLE.COM".into(),
            sname: PrincipalName {
                name_type: 2,
                name_string: vec!["kafka".to_string(), "broker.example.com".to_string()],
            },
            enc_part: EncryptedData {
                etype: 18,
                kvno: None,
                cipher: vec![0x11; 16],
            },
        })
    }

    fn fake_session() -> (Etype, Vec<u8>) {
        (Etype::Aes256CtsHmacSha196, vec![0x42u8; 32])
    }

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

    /// 模拟 acceptor AP-REP (GSS InitialContextToken 格式：含 OID 包装)。
    ///
    /// `sun_jgss_prefix` 为 true 时, 按 RFC 4120 用 `[APPLICATION 27]` (tag `0x7b`)
    /// 包裹 `EncAPRepPart SEQUENCE`, 与真实 SunJGSS broker 的明文布局一致。
    /// false 时使用本 crate 自测的裸 `SEQUENCE` 布局。
    fn simulate_server_ap_rep(
        etype: Etype,
        key: &[u8],
        ctime: &str,
        cusec: i32,
        sun_jgss_prefix: bool,
    ) -> Vec<u8> {
        let mut part = Vec::new();
        part.extend(tlv_ctx(0, &tlv_gt(ctime)));
        part.extend(ctx_int(1, cusec));
        let enc_part_plain = tlv_seq(&part);
        // RFC 4120: EncAPRepPart ::= [APPLICATION 27] SEQUENCE {...} —— 真实
        // SunJGSS broker 加密的明文正是以 [APPLICATION 27] (tag 0x7b) 包裹
        // SEQUENCE 的完整 DER。用 `tlv(0x7b, ...)` 构造自洽的 application TLV,
        // 使长度字段正确反映内层 SEQUENCE 的实际长度 (而非硬编码)。
        let plain = if sun_jgss_prefix {
            tlv(0x7b, &enc_part_plain)
        } else {
            enc_part_plain
        };
        let enc_cipher = crypto::encrypt(etype, key, KEY_USAGE_AP_REP_ENC_PART, &plain).unwrap();
        let mut ap_rep = Vec::new();
        ap_rep.extend(ctx_int(0, 5));
        ap_rep.extend(ctx_int(1, 15));
        ap_rep.extend(tlv_ctx(
            2,
            &encode_enc_data(&EncryptedData {
                etype: etype as i32,
                kvno: None,
                cipher: enc_cipher,
            }),
        ));
        let ap_rep_der = tlv_app(15, &tlv_seq(&ap_rep));
        // 包装为 GSS InitialContextToken: [APPLICATION 0] { OID, AP-REP }
        wrap_gss_initial_token(&ap_rep_der)
    }

    fn tlv_gt(s: &str) -> Vec<u8> {
        let mut v = vec![0x18];
        v.extend(der_len(s.len()));
        v.extend_from_slice(s.as_bytes());
        v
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
        let server_token =
            simulate_server_ap_rep(etype, &session_key, &auth.ctime, auth.cusec, true);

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

    /// 模拟 acceptor 发送的 non-confidential GSS_WRAP token。
    fn simulate_server_wrap(etype: Etype, session_key: &[u8]) -> Vec<u8> {
        // QOP=0, max_buf=1MB
        simulate_server_wrap_payload(etype, session_key, &[0u8, 0x10, 0x00, 0x00], 1)
    }

    /// 模拟 acceptor 发送的 non-confidential GSS_WRAP token（自定义 payload / SND_SEQ）。
    fn simulate_server_wrap_payload(
        etype: Etype,
        session_key: &[u8],
        payload: &[u8],
        seq_num: u64,
    ) -> Vec<u8> {
        let ec = etype.mac_len(); // 12
        let flags: u8 = 0x01; // FLAG_SENDER_IS_ACCEPTOR

        // Kc = DK(session_key, ACCEPTOR_SEAL | 0x99)
        let kc = crypto::dk_for(
            etype,
            session_key,
            &crypto::usage_constant(super::GSS_USAGE_ACCEPTOR_SEAL, 0x99),
        )
        .unwrap();

        // checksum input: payload || header_with_EC=0
        let mut cksum_input = Vec::new();
        cksum_input.extend_from_slice(payload);
        cksum_input.extend_from_slice(&[0x05, 0x04]); // TOK_ID
        cksum_input.push(flags); // flags
        cksum_input.push(0xFF); // filler
        cksum_input.extend_from_slice(&[0, 0, 0, 0]); // EC=0, RRC=0
        cksum_input.extend_from_slice(&seq_num.to_be_bytes());

        let hmac = crypto::hmac_for(etype, &kc, &cksum_input);
        let cksum = &hmac[..ec];

        let mut token = Vec::with_capacity(16 + payload.len() + ec);
        token.extend_from_slice(&[0x05, 0x04]); // TOK_ID
        token.push(flags); //
        token.push(0xFF); //
        token.extend_from_slice(&(ec as u16).to_be_bytes()); // EC
        token.extend_from_slice(&[0, 0]); // RRC
        token.extend_from_slice(&seq_num.to_be_bytes()); // seqnum
        token.extend_from_slice(payload);
        token.extend_from_slice(cksum);
        token
    }

    /// 模拟 acceptor 发送的 confidential GSS_WRAP token (RFC 4121 §4.2.2)。
    ///
    /// 保密性 WRAP 结构:
    ///   Header (16 bytes): TOK_ID | flags | filler | EC | RRC | seqnum
    ///   Body: AES-CTS-encrypt(confounder || payload || embedded_header)
    ///
    /// embedded_header = TOK_ID(2) | flags(1) | filler(1) | EC(2) | RRC(2) | seqnum(8)
    fn simulate_server_wrap_confidential(
        etype: Etype,
        session_key: &[u8],
        payload: &[u8],
        seq_num: u64,
    ) -> Vec<u8> {
        let flags: u8 = 0x03; // FLAG_SENDER_IS_ACCEPTOR | FLAG_WRAP_CONFIDENTIAL
        let ec: u16 = 0; // 保密性模式下 EC 字段为 0 (checksum 嵌入密文)
        let rrc: u16 = 0;

        // 生成 16 字节 confounder
        let confounder = vec![0xAAu8; 16];

        // 构建 embedded header (16 bytes)
        let mut emb_hdr = Vec::with_capacity(16);
        emb_hdr.extend_from_slice(&[0x05, 0x04]); // TOK_ID
        emb_hdr.push(flags);
        emb_hdr.push(0xFF); // filler
        emb_hdr.extend_from_slice(&ec.to_be_bytes()); // EC=0
        emb_hdr.extend_from_slice(&rrc.to_be_bytes()); // RRC=0
        emb_hdr.extend_from_slice(&seq_num.to_be_bytes());

        // 明文 = confounder || payload || embedded_header
        let mut plaintext = Vec::new();
        plaintext.extend_from_slice(&confounder);
        plaintext.extend_from_slice(payload);
        plaintext.extend_from_slice(&emb_hdr);

        // Kc_enc = DK(session_key, ACCEPTOR_SEAL | 0xAA)
        let kc_enc = crypto::dk_for(
            etype,
            session_key,
            &crypto::usage_constant(super::GSS_USAGE_ACCEPTOR_SEAL, 0xAA),
        )
        .unwrap();

        // AES-CTS 加密 (IV = 0)
        let iv = vec![0u8; 16];
        let ciphertext = crypto::cts_encrypt_for(etype, &kc_enc, &iv, &plaintext).unwrap();

        // 构建完整 token: header || ciphertext
        let mut token = Vec::with_capacity(16 + ciphertext.len());
        token.extend_from_slice(&[0x05, 0x04]); // TOK_ID
        token.push(flags);
        token.push(0xFF); // filler
        token.extend_from_slice(&ec.to_be_bytes()); // EC=0
        token.extend_from_slice(&rrc.to_be_bytes()); // RRC=0
        token.extend_from_slice(&seq_num.to_be_bytes()); // seqnum
        token.extend_from_slice(&ciphertext);

        token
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
        let server_token =
            simulate_server_ap_rep(etype, &session_key, &auth.ctime, auth.cusec, true);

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
        let (dec_payload, dec_seq) =
            gss_unwrap_wrap_token(etype, &session_key, &conf_wrap).unwrap();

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
        let server_token =
            simulate_server_ap_rep(etype, &session_key, &auth.ctime, auth.cusec, true);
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
        let (dec_payload, dec_seq) =
            gss_unwrap_wrap_token(etype, &session_key, &conf_wrap).unwrap();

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

        let tok =
            gss_wrap_token_confidential(etype, &key, payload, seq, true /* acceptor */).unwrap();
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

    // ==================== R-03: SND_SEQ 逐消息重放/乱序校验 ====================

    /// 构造一个已完成 `from_acquired` 的上下文（未握手；MIC 校验不需要 Established）。
    fn test_context() -> (NativeGssContext, Etype, Vec<u8>) {
        let etype = Etype::Aes256CtsHmacSha196;
        let session_key = vec![0x42u8; 32];
        let acquired = AcquiredTicket {
            ticket_der: fake_ticket(),
            session_etype: etype,
            session_key: session_key.clone(),
            cname: PrincipalName {
                name_type: 1,
                name_string: vec!["client".into()],
            },
            crealm: "EXAMPLE.COM".into(),
            endtime: "20260717000000Z".into(),
        };
        (
            NativeGssContext::from_acquired(acquired),
            etype,
            session_key,
        )
    }

    /// 构造一个完成 3 轮握手、处于 Established 的上下文。
    fn established_context() -> (NativeGssContext, Etype, Vec<u8>) {
        let (mut ctx, etype, session_key) = test_context();
        let token = ctx.initial_token().unwrap();
        let (_ticket, enc_auth) = unwrap_ap_req_token(&token).unwrap();
        let plain =
            crypto::decrypt(etype, &session_key, KEY_USAGE_AP_REQ_AUTH, &enc_auth.cipher).unwrap();
        let auth = decode_authenticator(&plain).unwrap();
        let server_token =
            simulate_server_ap_rep(etype, &session_key, &auth.ctime, auth.cusec, true);
        ctx.handle_challenge(&server_token).unwrap();
        let acceptor_wrap = simulate_server_wrap(etype, &session_key);
        ctx.handle_challenge(&acceptor_wrap).unwrap();
        assert!(ctx.is_complete(), "context should be established");
        (ctx, etype, session_key)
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
}

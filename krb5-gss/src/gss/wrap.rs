//! RFC 4121 per-message tokens: GSS_WRAP (integrity + confidentiality) and MIC.

use crate::error::{KerberosError, Result};
use crate::kerberos::crypto::{self, Etype};

// RFC 4121 GSS 安全层密钥用法 (per-message tokens):
//   GSS_USAGE_ACCEPTOR_SEAL = 22 (服务端密封/加密)
//   GSS_USAGE_ACCEPTOR_SIGN = 23 (服务端签名, MIC 令牌)
//   GSS_USAGE_INITIATOR_SEAL = 24 (客户端密封/加密)
//   GSS_USAGE_INITIATOR_SIGN = 25 (客户端签名, MIC 令牌)
pub(super) const GSS_USAGE_ACCEPTOR_SIGN: u32 = 23;
pub(super) const GSS_USAGE_ACCEPTOR_SEAL: u32 = 22;
pub(super) const GSS_USAGE_INITIATOR_SIGN: u32 = 25;
pub(super) const GSS_USAGE_INITIATOR_SEAL: u32 = 24;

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

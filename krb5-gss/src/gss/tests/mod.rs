//! Unit tests for the GSS-API layer, grouped by responsibility.
//!
//! Shared fixtures live here; `token`, `ap`, `wrap` and `context` hold the tests for
//! the corresponding submodule. Every child module starts with `use super::*;`, so
//! this module is the single place where test imports are declared.

use super::wrap::GSS_USAGE_ACCEPTOR_SEAL;
use super::*;
use crate::error::{KerberosError, Result};
use crate::kerberos::asn1::{
    EncryptedData, PrincipalName, Ticket, ctx_int, decode_ap_rep, decode_authenticator,
    decode_enc_ap_rep_part, der_len, encode_enc_data, encode_ticket, tlv, tlv_app, tlv_ctx,
    tlv_seq,
};
use crate::kerberos::client::AcquiredTicket;
use crate::kerberos::crypto::{self, Etype};
use crate::kerberos::messages::{KEY_USAGE_AP_REP_ENC_PART, KEY_USAGE_AP_REQ_AUTH};

mod ap;
mod context;
mod token;
mod wrap;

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
        &crypto::usage_constant(GSS_USAGE_ACCEPTOR_SEAL, 0x99),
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
        &crypto::usage_constant(GSS_USAGE_ACCEPTOR_SEAL, 0xAA),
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
    let server_token = simulate_server_ap_rep(etype, &session_key, &auth.ctime, auth.cusec, true);
    ctx.handle_challenge(&server_token).unwrap();
    let acceptor_wrap = simulate_server_wrap(etype, &session_key);
    ctx.handle_challenge(&acceptor_wrap).unwrap();
    assert!(ctx.is_complete(), "context should be established");
    (ctx, etype, session_key)
}

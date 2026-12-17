//! AP-REQ / AP-REP (RFC 4120 §5.5) construction and verification.

use crate::error::{KerberosError, Result};
use crate::kerberos::asn1::{
    Authenticator, EncApRepPart, EncryptedData, EncryptionKey, PrincipalName, Ticket, ctx_int,
    decode_ap_rep, decode_ap_req, decode_enc_ap_rep_part, encode_ap_req, encode_authenticator, tlv,
    tlv_ctx, tlv_seq,
};
use crate::kerberos::crypto::{self, Etype};
use crate::kerberos::messages::{
    KEY_USAGE_AP_REP_ENC_PART, KEY_USAGE_AP_REP_ENC_PART_RFC4120, KEY_USAGE_AP_REQ_AUTH,
};

use super::token::{unwrap_gss_token, wrap_gss_initial_token};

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

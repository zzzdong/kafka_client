//! GSS InitialContextToken framing (RFC 1964 / RFC 2743): krb5 OID + TOKEN_ID wrapper.

use crate::error::{KerberosError, Result};
use crate::kerberos::asn1::{der_len, read_len, tlv};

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

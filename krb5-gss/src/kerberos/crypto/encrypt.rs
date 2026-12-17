use super::aes::{cts_decrypt_for, cts_encrypt_for};
use super::ct_eq;
use super::etype::Etype;
use super::kdf::{dk_for, hmac_for, usage_constant};
use crate::error::{KerberosError, Result};

// ------------------------- 随机数辅助 -------------------------

/// 生成 16 字节安全随机数 (用于 confounder)。
fn random_16_bytes() -> Result<Vec<u8>> {
    let mut buf = vec![0u8; 16];
    getrandom::fill(&mut buf)
        .map_err(|e| KerberosError::Crypto(format!("failed to generate confounder random: {e}")))?;
    Ok(buf)
}

/// Generate a random key of the appropriate length for the given `etype`.
pub fn random_key(etype: Etype) -> Result<Vec<u8>> {
    let len = etype.key_len();
    let mut buf = vec![0u8; len];
    getrandom::fill(&mut buf)
        .map_err(|e| KerberosError::Crypto(format!("failed to generate random key: {e}")))?;
    Ok(buf)
}

// ------------------------- EncryptedData 封装 (RFC 3962 §5 / RFC 3961 简化配置) -------------------------
//
// 正确顺序 (RFC 3962 §5):
//   1. Ke = DK(key, usage | 0xAA); Ki = DK(key, usage | 0x55)
//   2. ciphertext = AES-CTS(Ke, confounder || plaintext)
//   3. MAC = HMAC(Ki, ciphertext)[:h]
//   4. output = ciphertext || MAC

/// Encrypt — dispatches to RFC 3962 profile (HMAC over plaintext) or
/// RFC 8009 profile (HMAC over ciphertext) based on etype.
///
/// For etypes 17/18 (RFC 3962):
///   1. HMAC = HMAC(Ki, confounder || plaintext)
///   2. C = AES-CTS(Ke, confounder || plaintext)
///   3. Output = C || `HMAC[..h]`
///
/// For etypes 19/20 (RFC 8009):
///   1. C = AES-CTS(Ke, confounder || plaintext, IV=0)
///   2. H = `HMAC(Ki, IV || C)[:h]`
///   3. Output = C || H
pub fn encrypt(etype: Etype, key: &[u8], usage: u32, plaintext: &[u8]) -> Result<Vec<u8>> {
    if etype.is_rfc8009() {
        return encrypt_rfc8009(etype, key, usage, plaintext);
    }
    let confounder = random_16_bytes()?;
    let mut basic_plaintext = confounder;
    basic_plaintext.extend_from_slice(plaintext);

    let ke = dk_for(etype, key, &usage_constant(usage, 0xAA))?;
    let ki = dk_for(etype, key, &usage_constant(usage, 0x55))?;

    let mac = hmac_for(etype, &ki, &basic_plaintext);

    let iv = vec![0u8; 16];
    let cipher = cts_encrypt_for(etype, &ke, &iv, &basic_plaintext)?;

    let mut out = cipher;
    out.extend_from_slice(&mac[..etype.mac_len()]);
    Ok(out)
}

/// 加密 (RFC 3962 §5): MAC on ciphertext.
/// 用于 GSS-API / Java JRE 互操作场景。
pub fn encrypt_rfc3962(etype: Etype, key: &[u8], usage: u32, plaintext: &[u8]) -> Result<Vec<u8>> {
    let confounder = random_16_bytes()?;
    let mut basic_plaintext = confounder;
    basic_plaintext.extend_from_slice(plaintext);

    let ke = dk_for(etype, key, &usage_constant(usage, 0xAA))?;
    let ki = dk_for(etype, key, &usage_constant(usage, 0x55))?;

    // 先加密
    let iv = vec![0u8; 16];
    let cipher = cts_encrypt_for(etype, &ke, &iv, &basic_plaintext)?;

    // 再对密文计算 MAC (RFC 3962 §5: HMAC of ciphertext)
    let mac = hmac_for(etype, &ki, &cipher);

    let mut out = cipher;
    out.extend_from_slice(&mac[..etype.mac_len()]);
    Ok(out)
}

/// 解密 (RFC 3962 §5): 先验 MAC on ciphertext, 再解密。
/// 用于 GSS-API / Java JRE 互操作场景。
pub fn decrypt_rfc3962(etype: Etype, key: &[u8], usage: u32, data: &[u8]) -> Result<Vec<u8>> {
    let mac_len = etype.mac_len();
    if data.len() < mac_len + 16 {
        return Err(KerberosError::Crypto("ciphertext too short".into()));
    }
    let (cipher, mac) = data.split_at(data.len() - mac_len);

    // 先验 HMAC (对密文)
    let ki = dk_for(etype, key, &usage_constant(usage, 0x55))?;
    let computed = hmac_for(etype, &ki, cipher);
    if !ct_eq(&computed[..mac_len], mac) {
        return Err(KerberosError::Crypto("HMAC verification failed".into()));
    }

    // 再解密
    let ke = dk_for(etype, key, &usage_constant(usage, 0xAA))?;
    let iv = vec![0u8; 16];
    let basic_plaintext = cts_decrypt_for(etype, &ke, &iv, cipher)?;

    if basic_plaintext.len() < 16 {
        return Err(KerberosError::Crypto("decrypt too short".into()));
    }
    Ok(basic_plaintext[16..].to_vec())
}

// ------------------------- RFC 8009 Encrypt/Decrypt (etypes 19/20) -------------------------
//
// RFC 8009 §5:
//   N = random 128-bit confounder
//   C = AES-CBC-CS3(Ke, N || plaintext, IV=0)
//   H = HMAC(Ki, IV || C)[:h]
//   ciphertext = C || H
//
// Decryption:
//   (C, H) = ciphertext
//   verify H == HMAC(Ki, IV || C)[:h]
//   (N, P) = AES-CBC-CS3(Ke, C, IV=0)
//   discard N, return P

/// Encrypt using RFC 8009 profile (HMAC over ciphertext).
pub fn encrypt_rfc8009(etype: Etype, key: &[u8], usage: u32, plaintext: &[u8]) -> Result<Vec<u8>> {
    let confounder = random_16_bytes()?;
    let mut data = confounder;
    data.extend_from_slice(plaintext);

    let ke = dk_for(etype, key, &usage_constant(usage, 0xAA))?;
    let ki = dk_for(etype, key, &usage_constant(usage, 0x55))?;

    let iv = vec![0u8; 16];
    let cipher = cts_encrypt_for(etype, &ke, &iv, &data)?;

    // HMAC(Ki, IV || C)[:h]
    let mut mac_input = Vec::with_capacity(16 + cipher.len());
    mac_input.extend_from_slice(&iv);
    mac_input.extend_from_slice(&cipher);
    let mac = hmac_for(etype, &ki, &mac_input);
    let h = etype.mac_len();

    let mut out = cipher;
    out.extend_from_slice(&mac[..h]);
    Ok(out)
}

/// Decrypt using RFC 8009 profile (HMAC verification before decryption).
pub fn decrypt_rfc8009(etype: Etype, key: &[u8], usage: u32, data: &[u8]) -> Result<Vec<u8>> {
    let h = etype.mac_len();
    if data.len() < h + 16 + 1 {
        return Err(KerberosError::Crypto("ciphertext too short".into()));
    }
    let (cipher, mac) = data.split_at(data.len() - h);

    let ki = dk_for(etype, key, &usage_constant(usage, 0x55))?;
    let iv = vec![0u8; 16];
    let mut mac_input = Vec::with_capacity(16 + cipher.len());
    mac_input.extend_from_slice(&iv);
    mac_input.extend_from_slice(cipher);
    let computed = hmac_for(etype, &ki, &mac_input);
    if !ct_eq(&computed[..h], mac) {
        return Err(KerberosError::Crypto(
            "RFC 8009 HMAC verification failed".into(),
        ));
    }

    let ke = dk_for(etype, key, &usage_constant(usage, 0xAA))?;
    let plain = cts_decrypt_for(etype, &ke, &iv, cipher)?;

    if plain.len() < 16 {
        return Err(KerberosError::Crypto("decrypt too short".into()));
    }
    Ok(plain[16..].to_vec())
}

/// Decrypt — dispatches to RFC 3962 profile (HMAC over plaintext) or
/// RFC 8009 profile (HMAC over ciphertext, verify before decrypt) based on etype.
pub fn decrypt(etype: Etype, key: &[u8], usage: u32, data: &[u8]) -> Result<Vec<u8>> {
    if etype.is_rfc8009() {
        return decrypt_rfc8009(etype, key, usage, data);
    }
    let mac_len = etype.mac_len();
    if data.len() < mac_len + 16 {
        return Err(KerberosError::Crypto("ciphertext too short".into()));
    }
    let (cipher, mac) = data.split_at(data.len() - mac_len);

    let ke = dk_for(etype, key, &usage_constant(usage, 0xAA))?;
    let iv = vec![0u8; 16];
    let basic_plaintext = cts_decrypt_for(etype, &ke, &iv, cipher)?;

    let ki = dk_for(etype, key, &usage_constant(usage, 0x55))?;
    let computed = hmac_for(etype, &ki, &basic_plaintext);
    if !ct_eq(&computed[..mac_len], mac) {
        return Err(KerberosError::Crypto("HMAC verification failed".into()));
    }

    if basic_plaintext.len() < 16 {
        return Err(KerberosError::Crypto("decrypt too short".into()));
    }
    Ok(basic_plaintext[16..].to_vec())
}

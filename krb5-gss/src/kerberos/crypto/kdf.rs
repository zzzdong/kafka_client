use aes::cipher::{BlockCipherEncrypt, KeyInit as AesKeyInit};
use sha2::{Sha256, Sha384};

use super::etype::{Etype, validate_key};
use super::nfold::nfold;
use crate::error::{KerberosError, Result};

// ------------------------- string-to-key & HMAC helpers -------------------------

/// HMAC-SHA1 (RFC 2104), implemented via the `hmac` crate.
pub(super) fn hmac_sha1(key: &[u8], data: &[u8]) -> Vec<u8> {
    use hmac::{Hmac, Mac};
    type HmacSha1 = Hmac<sha1::Sha1>;
    let mut mac = HmacSha1::new_from_slice(key).expect("HMAC accepts keys of any length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

/// HMAC-SHA-256 (RFC 8009 etype 19).
fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    use hmac::{Hmac, Mac};
    type HmacSha256 = Hmac<Sha256>;
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts keys of any length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

/// HMAC-SHA-384 (RFC 8009 etype 20).
fn hmac_sha384(key: &[u8], data: &[u8]) -> Vec<u8> {
    use hmac::{Hmac, Mac};
    type HmacSha384 = Hmac<Sha384>;
    let mut mac = HmacSha384::new_from_slice(key).expect("HMAC accepts keys of any length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

// ------------------------- KDF-HMAC-SHA2 (RFC 8009 §3) -------------------------

/// KDF-HMAC-SHA2 as defined in RFC 8009 §3.
///
/// ```text
/// K1 = HMAC-SHA-256/384(key, 0x00000001 | label | 0x00 | k)
/// output = k-truncate(K1)
/// ```
///
/// `label` is `usage(4B BE) | suffix(1B)` (same format as RFC 3961).
/// `k` is the desired output length in bits (as 4-byte big-endian).
///
/// # Panics
///
/// Panics for RFC 3962 etypes (17/18), which use the RFC 3961 AES-driven DK
/// instead of KDF-HMAC-SHA2.
pub fn kdf_hmac_sha2(etype: Etype, key: &[u8], label: &[u8], out_bits: u32) -> Vec<u8> {
    let mut input = Vec::with_capacity(4 + label.len() + 1 + 4);
    input.extend_from_slice(&1u32.to_be_bytes()); // iteration counter i=1
    input.extend_from_slice(label);
    input.push(0x00); // separator
    input.extend_from_slice(&out_bits.to_be_bytes()); // k
    let k_bytes = (out_bits / 8) as usize;
    let h = match etype {
        Etype::Aes128CtsHmacSha256128 => hmac_sha256(key, &input),
        Etype::Aes256CtsHmacSha384192 => hmac_sha384(key, &input),
        // KDF-HMAC-SHA2 is defined only for RFC 8009 etypes (19/20); etypes 17/18
        // use the RFC 3961 AES-driven DR path in `dk_for`.
        Etype::Aes128CtsHmacSha196 | Etype::Aes256CtsHmacSha196 => {
            unreachable!("KDF-HMAC-SHA2 is only defined for RFC 8009 etypes (19/20)")
        }
    };
    h[..k_bytes].to_vec()
}

/// Derive a per-message key (Kc/Ke/Ki) for RFC 8009 etypes.
///
/// For etype 19: Kc=128, Ke=128, Ki=128 bits.
/// For etype 20: Kc=192, Ke=256, Ki=192 bits.
fn dk_rfc8009(etype: Etype, key: &[u8], constant: &[u8], out_bits: u32) -> Vec<u8> {
    kdf_hmac_sha2(etype, key, constant, out_bits)
}

/// Return the output bit length for the given etype and suffix.
/// - `0x99` (checksum): Kc → 128 (etype 19) or 192 (etype 20)
/// - `0xAA` (encryption): Ke → 128 (etype 19) or 256 (etype 20)
/// - `0x55` (integrity): Ki → 128 (etype 19) or 192 (etype 20)
fn rfc8009_out_bits(etype: Etype, suffix: u8) -> Option<u32> {
    match (etype, suffix) {
        (Etype::Aes128CtsHmacSha256128, 0x99) => Some(128),
        (Etype::Aes128CtsHmacSha256128, 0xAA) => Some(128),
        (Etype::Aes128CtsHmacSha256128, 0x55) => Some(128),
        (Etype::Aes256CtsHmacSha384192, 0x99) => Some(192),
        (Etype::Aes256CtsHmacSha384192, 0xAA) => Some(256),
        (Etype::Aes256CtsHmacSha384192, 0x55) => Some(192),
        _ => None,
    }
}

// ------------------------- string-to-key (RFC 3962 / RFC 8009) -------------------------

/// AES string-to-key: dispatches to RFC 3962 or RFC 8009 based on etype.
///
/// For RFC 3962 (etypes 17/18):
///   1. t1 = PBKDF2-HMAC-SHA1(password, salt, iter, key_length)
///   2. K = DK(t1, "kerberos") via AES-based DR
///
/// For RFC 8009 (etypes 19/20):
///   1. saltp = enctype-name | 0x00 | salt
///   2. tkey = PBKDF2-HMAC-SHA256/384(password, saltp, iter, key_length)
///   3. base-key = KDF-HMAC-SHA2(tkey, "kerberos", key_length)
pub fn string_to_key(etype: Etype, password: &[u8], salt: &[u8], iter: u32) -> Result<Vec<u8>> {
    let kl = etype.key_len();
    match etype {
        Etype::Aes128CtsHmacSha196 => {
            let t = pbkdf2_hmac_sha1(password, salt, iter, kl)?;
            Ok(dk_aes_aes128(&t, b"kerberos", kl))
        }
        Etype::Aes256CtsHmacSha196 => {
            let t = pbkdf2_hmac_sha1(password, salt, iter, kl)?;
            Ok(dk_aes_aes(&t, b"kerberos", kl))
        }
        Etype::Aes128CtsHmacSha256128 => {
            rfc8009_string_to_key(etype, password, salt, iter, hmac_sha256)
        }
        Etype::Aes256CtsHmacSha384192 => {
            rfc8009_string_to_key(etype, password, salt, iter, hmac_sha384)
        }
    }
}

/// RFC 8009 string-to-key: PBKDF2-HMAC-SHA2 over the enctype-name-prefixed salt,
/// followed by the KDF-HMAC-SHA2 "kerberos" base-key derivation.
fn rfc8009_string_to_key(
    etype: Etype,
    password: &[u8],
    salt: &[u8],
    iter: u32,
    hmac_fn: fn(&[u8], &[u8]) -> Vec<u8>,
) -> Result<Vec<u8>> {
    let kl = etype.key_len();
    // saltp = enctype-name | 0x00 | salt
    let name = etype.rfc8009_name();
    let mut saltp = Vec::with_capacity(name.len() + 1 + salt.len());
    saltp.extend_from_slice(name.as_bytes());
    saltp.push(0x00);
    saltp.extend_from_slice(salt);
    let tkey = pbkdf2(password, &saltp, iter, kl, hmac_fn)?;
    let kl_bits = (kl as u32) * 8;
    Ok(kdf_hmac_sha2(etype, &tkey, b"kerberos", kl_bits))
}

/// PBKDF2-HMAC-SHA1 (RFC 2898).
pub(super) fn pbkdf2_hmac_sha1(
    password: &[u8],
    salt: &[u8],
    iter: u32,
    dk_len: usize,
) -> Result<Vec<u8>> {
    pbkdf2(password, salt, iter, dk_len, hmac_sha1)
}

/// Generic PBKDF2 implementation.
fn pbkdf2(
    password: &[u8],
    salt: &[u8],
    iter: u32,
    dk_len: usize,
    hmac: impl Fn(&[u8], &[u8]) -> Vec<u8>,
) -> Result<Vec<u8>> {
    let h_len = hmac(password, b"").len();
    let l = dk_len.div_ceil(h_len);
    let mut dk = Vec::with_capacity(l * h_len);
    for i in 1..=l as u32 {
        let mut u = hmac(password, &[salt, &i.to_be_bytes()].concat());
        let mut t = u.clone();
        for _ in 1..iter {
            u = hmac(password, &u);
            for j in 0..h_len {
                t[j] ^= u[j];
            }
        }
        dk.extend_from_slice(&t);
    }
    dk.truncate(dk_len);
    Ok(dk)
}

// ------------------------- 密钥派生 (RFC 3961 §5.1 + MIT krb5 实现) -------------------------
//
// MIT krb5 的 `k5_derive_random_rfc3961` 使用 AES 分组加密做 DR (不是 HMAC):
//   block = nfold(constant, blocksize)
//   K1 = AES(base_key, block)
//   K2 = AES(base_key, K1)   ← chain 模式: 每次输出作为下次输入
//   ...
//   DR = k-truncate(K1 || K2 || ...)
//
//  (参考: krb5/src/lib/crypto/builtin/kdf.c:141)
//
// MIT krb5 的 Ke/Ki 派生常量为 usage(4B, BE) | suffix(1B):
//   Ke = DK(key, usage | 0xAA)
//   Ki = DK(key, usage | 0x55)
//  (参考: krb5/src/lib/crypto/krb/enc_dk_hmac.c:130-141)

/// AES 加密驱动的 DR 函数 (MIT krb5 兼容).
pub(super) fn dk_aes_aes(key: &[u8], constant: &[u8], out_len: usize) -> Vec<u8> {
    let bs = 16;
    // nfold constant to block size
    let mut block = nfold(constant, bs * 8);
    let cipher = aes::Aes256::new_from_slice(key)
        .expect("dk_aes_aes caller validates a 32-byte AES-256 key");
    let mut result = Vec::with_capacity(out_len);
    while result.len() < out_len {
        let iv = [0u8; 16];
        let mut buf = [0u8; 16];
        buf.copy_from_slice(&block[..16]);
        for j in 0..16 {
            buf[j] ^= iv[j];
        }
        cipher.encrypt_block(
            (&mut buf[..])
                .try_into()
                .expect("a 16-byte buffer is always one AES block"),
        );
        let remaining = out_len - result.len();
        let take = remaining.min(16);
        result.extend_from_slice(&buf[..take]);
        block = buf.to_vec();
    }
    result
}

pub(super) fn dk_aes_aes128(key: &[u8], constant: &[u8], out_len: usize) -> Vec<u8> {
    let bs = 16;
    let mut block = nfold(constant, bs * 8);
    let cipher = aes::Aes128::new_from_slice(key)
        .expect("dk_aes_aes128 caller validates a 16-byte AES-128 key");
    let mut result = Vec::with_capacity(out_len);
    while result.len() < out_len {
        let iv = [0u8; 16];
        let mut buf = [0u8; 16];
        buf.copy_from_slice(&block[..16]);
        for j in 0..16 {
            buf[j] ^= iv[j];
        }
        cipher.encrypt_block(
            (&mut buf[..])
                .try_into()
                .expect("a 16-byte buffer is always one AES block"),
        );
        let remaining = out_len - result.len();
        let take = remaining.min(16);
        result.extend_from_slice(&buf[..take]);
        block = buf.to_vec();
    }
    result
}

/// Derive a per-message key: dispatches to RFC 3961 DK or RFC 8009 KDF.
///
/// For RFC 3961 (etypes 17/18): output = key_len bytes (AES-based DR).
/// For RFC 8009 (etypes 19/20): output length determined by suffix byte
/// in the constant (last byte).
pub fn dk_for(etype: Etype, key: &[u8], constant: &[u8]) -> Result<Vec<u8>> {
    validate_key(etype, key)?;
    let kl = etype.key_len();
    Ok(match etype {
        Etype::Aes128CtsHmacSha196 => dk_aes_aes128(key, constant, kl),
        Etype::Aes256CtsHmacSha196 => dk_aes_aes(key, constant, kl),
        Etype::Aes128CtsHmacSha256128 | Etype::Aes256CtsHmacSha384192 => {
            // Extract suffix from last byte of constant (usage|suffix format)
            let suffix = *constant.last().unwrap_or(&0);
            let out_bits = rfc8009_out_bits(etype, suffix).ok_or_else(|| {
                KerberosError::Crypto(format!(
                    "unsupported RFC 8009 key-derivation suffix 0x{suffix:02x} for {etype:?}"
                ))
            })?;
            dk_rfc8009(etype, key, constant, out_bits)
        }
    })
}

/// RFC 3962 DK: n-fold(HMAC(key, constant), key_len * 8)
///
/// Java JDK's Krb5 CipherHelper.dk() uses this approach.
pub fn dk_rfc(etype: Etype, key: &[u8], constant: &[u8]) -> Vec<u8> {
    let out_bits = etype.key_len() * 8;
    let h = hmac_for(etype, key, constant);
    nfold(&h, out_bits)
}

pub fn hmac_for(etype: Etype, key: &[u8], data: &[u8]) -> Vec<u8> {
    match etype {
        Etype::Aes128CtsHmacSha196 | Etype::Aes256CtsHmacSha196 => hmac_sha1(key, data),
        Etype::Aes128CtsHmacSha256128 => hmac_sha256(key, data),
        Etype::Aes256CtsHmacSha384192 => hmac_sha384(key, data),
    }
}

/// Build a DK constant: usage (4-byte big-endian) + suffix (1 byte).
/// Simplified profile (RFC 3961 §5.3):
///   Ke = DK(key, usage | 0xAA)
///   Ki = DK(key, usage | 0x55)
pub fn usage_constant(usage: u32, suffix: u8) -> Vec<u8> {
    let mut v = Vec::with_capacity(5);
    v.extend_from_slice(&usage.to_be_bytes());
    v.push(suffix);
    v
}

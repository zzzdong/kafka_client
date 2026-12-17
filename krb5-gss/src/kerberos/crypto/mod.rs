//! Kerberos cryptography core (built on RustCrypto primitives).
//!
//! Implemented and verified by unit tests:
//! - [`nfold`] (RFC 3961 §6.1)
//! - [`string_to_key`] (RFC 3962 / RFC 8009)
//! - AES-CTS (RFC 3962 ciphertext stealing, CS3 variant) encryption/decryption
//! - `EncryptedData` envelope (confounder + CTS + HMAC truncation)
//! - RFC 8009 etypes 19/20 (AES-CTS-HMAC-SHA256/384)
//!
//! Source layout: `etype` ([`Etype`] + key validation), `nfold` (RFC 3961 n-fold),
//! `kdf` (HMAC helpers, string-to-key, RFC 3961 DK / RFC 8009 KDF), `aes` (AES-CTS),
//! and `encrypt` (`EncryptedData` envelope + random key/confounder helpers). All public
//! items are re-exported here so `krb5_gss::kerberos::crypto::*` stays the public API.
use subtle::ConstantTimeEq;

mod aes;
mod encrypt;
mod etype;
mod kdf;
mod nfold;

pub use aes::{cts_decrypt_for, cts_encrypt_for};
pub use encrypt::{
    decrypt, decrypt_rfc3962, decrypt_rfc8009, encrypt, encrypt_rfc3962, encrypt_rfc8009,
    random_key,
};
pub use etype::{Etype, validate_key};
pub use kdf::{dk_for, dk_rfc, hmac_for, kdf_hmac_sha2, string_to_key, usage_constant};
pub use nfold::nfold;

/// Constant-time byte comparison for MACs/checksums.
pub fn ct_eq(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len() && bool::from(left.ct_eq(right))
}

#[cfg(test)]
mod tests;

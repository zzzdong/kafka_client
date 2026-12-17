use crate::error::{KerberosError, Result};

/// Kerberos encryption type (etype).
///
/// Supported types:
/// - `Aes128CtsHmacSha196` (17) — RFC 3962
/// - `Aes256CtsHmacSha196` (18) — RFC 3962
/// - `Aes128CtsHmacSha256128` (19) — RFC 8009
/// - `Aes256CtsHmacSha384192` (20) — RFC 8009
///
/// All non-deprecated AES-based etypes are implemented (17-20).
/// Other etypes (DES, DES3, RC4-hmac = 23) are deprecated per RFC 8429
/// and intentionally excluded. They are deliberately left out of the
/// AS-REQ/TGS-REQ etype lists to prevent the KDC from selecting them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Etype {
    Aes128CtsHmacSha196 = 17,
    Aes256CtsHmacSha196 = 18,
    /// AES-128-CTS-HMAC-SHA256-128 (RFC 8009).
    Aes128CtsHmacSha256128 = 19,
    /// AES-256-CTS-HMAC-SHA384-192 (RFC 8009).
    Aes256CtsHmacSha384192 = 20,
}

impl Etype {
    pub fn from_u32(v: u32) -> Option<Self> {
        match v {
            17 => Some(Etype::Aes128CtsHmacSha196),
            18 => Some(Etype::Aes256CtsHmacSha196),
            19 => Some(Etype::Aes128CtsHmacSha256128),
            20 => Some(Etype::Aes256CtsHmacSha384192),
            _ => None,
        }
    }
    pub fn key_len(&self) -> usize {
        match self {
            Etype::Aes128CtsHmacSha196 | Etype::Aes128CtsHmacSha256128 => 16,
            Etype::Aes256CtsHmacSha196 | Etype::Aes256CtsHmacSha384192 => 32,
        }
    }
    /// HMAC truncation length in bytes.
    /// RFC 3962 (etypes 17/18): 96-bit = 12 bytes.
    /// RFC 8009 (etype 19): 128-bit = 16 bytes.
    /// RFC 8009 (etype 20): 192-bit = 24 bytes.
    pub fn mac_len(&self) -> usize {
        match self {
            Etype::Aes128CtsHmacSha196 | Etype::Aes256CtsHmacSha196 => 12,
            Etype::Aes128CtsHmacSha256128 => 16,
            Etype::Aes256CtsHmacSha384192 => 24,
        }
    }
    /// Whether this etype uses the RFC 8009 KDF (HMAC-SHA2 based).
    pub fn is_rfc8009(&self) -> bool {
        matches!(
            self,
            Etype::Aes128CtsHmacSha256128 | Etype::Aes256CtsHmacSha384192
        )
    }
    /// The enctype name string used in RFC 8009 string-to-key salt prefix.
    ///
    /// # Panics
    ///
    /// Panics for RFC 3962 etypes (17/18), which have no RFC 8009 enctype name;
    /// only call this for etypes where [`Self::is_rfc8009`] returns `true`.
    pub fn rfc8009_name(&self) -> &'static str {
        match self {
            Etype::Aes128CtsHmacSha256128 => "aes128-cts-hmac-sha256-128",
            Etype::Aes256CtsHmacSha384192 => "aes256-cts-hmac-sha384-192",
            // RFC 8009 defines enctype-name strings only for etypes 19/20; the
            // RFC 3962 string-to-key path never calls this method.
            Etype::Aes128CtsHmacSha196 | Etype::Aes256CtsHmacSha196 => {
                unreachable!("rfc8009_name is only defined for RFC 8009 etypes (19/20)")
            }
        }
    }
}

/// Validate that `key` has the length required by `etype`.
///
/// All key-derivation and encryption entry points go through this check so a
/// keytab entry of the wrong enctype (or a peer-supplied subkey) produces an
/// error instead of a panic inside the AES constructor.
pub fn validate_key(etype: Etype, key: &[u8]) -> Result<()> {
    if key.len() != etype.key_len() {
        return Err(KerberosError::Crypto(format!(
            "invalid key length {} for {:?} (expected {})",
            key.len(),
            etype,
            etype.key_len()
        )));
    }
    Ok(())
}

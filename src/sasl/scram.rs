use super::{SaslCredentials, SaslMechanismType};
use crate::error::SaslError;
use base64::{Engine as _, engine::general_purpose};
use bytes::Bytes;
use hmac::{Hmac, KeyInit, Mac};
use pbkdf2::pbkdf2_hmac;
use rand::Rng;
use sha2::{Digest, Sha256, Sha512};
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

/// Lower/upper bounds for the server-provided SCRAM iteration count.
const MIN_SCRAM_ITERATIONS: u32 = 4096;
const MAX_SCRAM_ITERATIONS: u32 = 1_000_000;
/// Upper bounds for server-provided salt / nonce (prevents memory/CPU abuse).
const MAX_SCRAM_SALT_LEN: usize = 1024;
const MAX_SCRAM_NONCE_LEN: usize = 1024;

/// GS2 channel-binding flag for SCRAM `-PLUS` using RFC 5929
/// `tls-server-end-point` (RFC 5802 §6).
const GS2_HEADER_TLS_SERVER_END_POINT: &str = "p=tls-server-end-point,,";
/// GS2 header for plain SCRAM (no channel binding, no authzid).
const GS2_HEADER_NO_BINDING: &str = "n,,";

/// Channel binding material for SCRAM `-PLUS` mechanisms.
///
/// The data is the RFC 5929 `tls-server-end-point` hash of the TLS server
/// certificate, as exposed by
/// [`NetworkStream::tls_server_end_point`](crate::transport::NetworkStream::tls_server_end_point).
#[derive(Debug, Clone)]
pub struct ScramChannelBinding {
    data: Vec<u8>,
}

impl ScramChannelBinding {
    /// Build a `tls-server-end-point` channel binding from the certificate
    /// hash.
    pub fn tls_server_end_point(data: Vec<u8>) -> Self {
        Self { data }
    }

    /// The GS2 header advertised in the client-first message.
    fn gs2_header(&self) -> &'static str {
        GS2_HEADER_TLS_SERVER_END_POINT
    }

    /// `c=` input: GS2 header followed by the channel binding data.
    fn cbind_input(&self) -> Vec<u8> {
        let mut input = Vec::with_capacity(self.gs2_header().len() + self.data.len());
        input.extend_from_slice(self.gs2_header().as_bytes());
        input.extend_from_slice(&self.data);
        input
    }
}

/// SCRAM state.
#[derive(Debug, PartialEq, Clone, Copy)]
enum ScramState {
    Initial,
    WaitingServerFirst,
    WaitingServerFinal,
    Complete,
}

/// Hash family used by a SCRAM mechanism.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScramHash {
    Sha256,
    Sha512,
}

impl ScramHash {
    fn digest_len(self) -> usize {
        match self {
            ScramHash::Sha256 => 32,
            ScramHash::Sha512 => 64,
        }
    }
}

/// SCRAM mechanism implementation (synchronous version).
///
/// Used by `handshake.rs` for SASL authentication.
pub struct ScramMechanism {
    mechanism_type: SaslMechanismType,
    state: ScramState,
    username: String,
    /// Wrapped in `Zeroizing` so the cleartext password is scrubbed on drop.
    password: Zeroizing<String>,
    client_nonce: String,
    server_nonce: Option<String>,
    salt: Option<Vec<u8>>,
    iterations: Option<u32>,
    /// Channel binding used for `-PLUS` mechanisms (None for plain SCRAM).
    channel_binding: Option<ScramChannelBinding>,
    /// `AuthMessage` contains no long-term secret, but it is derived from the
    /// authentication exchange; scrub it together with the salted password.
    auth_message: Option<Zeroizing<String>>,
    success: bool,
    /// PBKDF2 output — equivalent to the password for this exchange.
    salted_password: Option<Zeroizing<Vec<u8>>>,
}

impl ScramMechanism {
    #[cfg(test)]
    pub fn new_sha256() -> Self {
        Self::new(SaslMechanismType::ScramSha256)
    }

    #[cfg(test)]
    pub fn new_sha512() -> Self {
        Self::new(SaslMechanismType::ScramSha512)
    }

    /// Create the mechanism matching a SCRAM mechanism type.
    ///
    /// Only the `ScramSha256*`/`ScramSha512*` types are supported; other
    /// mechanism types are rejected with [`SaslError::MechanismNotSupported`]
    /// when the exchange starts (see `hash_family`).
    pub fn new_for(mechanism_type: SaslMechanismType) -> Self {
        Self::new(mechanism_type)
    }

    fn new(mechanism_type: SaslMechanismType) -> Self {
        Self {
            mechanism_type,
            state: ScramState::Initial,
            username: String::new(),
            password: Zeroizing::new(String::new()),
            client_nonce: Self::generate_nonce(),
            server_nonce: None,
            salt: None,
            iterations: None,
            channel_binding: None,
            auth_message: None,
            success: false,
            salted_password: None,
        }
    }

    fn generate_nonce() -> String {
        let mut bytes = [0u8; 24];
        rand::rng().fill_bytes(&mut bytes);
        general_purpose::STANDARD.encode(bytes)
    }

    /// Return `true` if the authentication exchange has completed.
    #[cfg(test)]
    pub fn is_complete(&self) -> bool {
        matches!(self.state, ScramState::Complete)
    }

    /// Return `true` if the authentication exchange completed successfully.
    #[cfg(test)]
    pub fn is_success(&self) -> bool {
        self.success
    }

    /// Reset the mechanism state so it can be reused for a retry.
    #[cfg(test)]
    pub fn reset(&mut self) {
        self.state = ScramState::Initial;
        self.client_nonce = Self::generate_nonce();
        self.server_nonce = None;
        self.salt = None;
        self.iterations = None;
        self.channel_binding = None;
        self.auth_message = None;
        self.success = false;
        self.salted_password = None;
    }

    /// Generate the client-first message.
    ///
    /// `channel_binding` is required for `-PLUS` mechanisms and ignored for
    /// plain SCRAM.
    pub fn client_first(
        &mut self,
        credentials: &SaslCredentials,
        channel_binding: Option<&ScramChannelBinding>,
    ) -> Result<Bytes, SaslError> {
        // Reject non-SCRAM mechanisms up front instead of failing later in
        // the crypto helpers.
        self.hash_family()?;

        let requires_channel_binding = matches!(
            self.mechanism_type,
            SaslMechanismType::ScramSha256Plus | SaslMechanismType::ScramSha512Plus
        );
        if requires_channel_binding && channel_binding.is_none() {
            return Err(SaslError::ChannelBindingRequired);
        }
        // A plain SCRAM mechanism ignores channel binding material: downgrade
        // detection is the caller's responsibility (select a `-PLUS` mechanism
        // when channel binding is required).
        self.channel_binding = channel_binding
            .filter(|_| requires_channel_binding)
            .cloned();

        self.username = credentials.username().to_string();
        self.password = Zeroizing::new(credentials.password().to_string());

        // SASLprep normalization + escape special chars (RFC 5802 §5.1)
        // ',' → "=2C", '=' → "=3D"
        let escaped_user = self.escape_name(&self.username);

        // client-first-message = gs2-header client-first-message-bare
        let gs2_header = self
            .channel_binding
            .as_ref()
            .map_or(GS2_HEADER_NO_BINDING, |cb| cb.gs2_header());
        let msg = format!("{}n={},r={}", gs2_header, escaped_user, self.client_nonce);
        self.state = ScramState::WaitingServerFirst;

        Ok(Bytes::from(msg))
    }

    /// Escape username for SCRAM: '=' → "=3D", ',' → "=2C" (RFC 5802 §5.1).
    fn escape_name(&self, s: &str) -> String {
        s.replace('=', "=3D").replace(',', "=2C")
    }

    /// Process the server-first challenge and generate the client-final message.
    pub fn client_final(&mut self, server_first: &[u8]) -> Result<Bytes, SaslError> {
        if self.state != ScramState::WaitingServerFirst {
            return Err(SaslError::InvalidState);
        }

        let challenge_str = String::from_utf8(server_first.to_vec())?;
        self.parse_server_first(&challenge_str)?;
        let client_final = self.generate_client_final()?;
        self.state = ScramState::WaitingServerFinal;

        Ok(Bytes::from(client_final))
    }

    /// Verify the server-final message.
    pub fn verify_server_final(&mut self, server_final: &[u8]) -> Result<(), SaslError> {
        if self.state != ScramState::WaitingServerFinal {
            return Err(SaslError::InvalidState);
        }

        let challenge_str = String::from_utf8(server_final.to_vec())?;

        // RFC 5802 §7: server-final can be "v=<signature>" (success) or "e=<error>" (failure)
        if let Some(sig) = challenge_str.strip_prefix("v=") {
            self.verify_server_signature(sig)?;
            self.state = ScramState::Complete;
            self.success = true;
            Ok(())
        } else if let Some(err_msg) = challenge_str.strip_prefix("e=") {
            Err(SaslError::AuthenticationFailed(format!(
                "Server SCRAM error: {}",
                err_msg
            )))
        } else {
            Err(SaslError::InvalidChallenge(
                "Missing server signature".to_string(),
            ))
        }
    }

    /// Hash family for this mechanism.
    ///
    /// `new_for` accepts any [`SaslMechanismType`]; non-SCRAM mechanisms are
    /// reported as [`SaslError::MechanismNotSupported`] instead of panicking.
    fn hash_family(&self) -> Result<ScramHash, SaslError> {
        match self.mechanism_type {
            SaslMechanismType::ScramSha256 | SaslMechanismType::ScramSha256Plus => {
                Ok(ScramHash::Sha256)
            }
            SaslMechanismType::ScramSha512 | SaslMechanismType::ScramSha512Plus => {
                Ok(ScramHash::Sha512)
            }
            other => Err(SaslError::MechanismNotSupported(format!(
                "{} is not a SCRAM mechanism",
                other.as_str()
            ))),
        }
    }

    fn hmac(&self, key: &[u8], data: &[u8]) -> Result<Vec<u8>, SaslError> {
        match self.hash_family()? {
            ScramHash::Sha256 => {
                let mut mac = Hmac::<Sha256>::new_from_slice(key)
                    .map_err(|_| SaslError::InvalidKey("HMAC-SHA-256 key invalid".to_string()))?;
                mac.update(data);
                Ok(mac.finalize().into_bytes().to_vec())
            }
            ScramHash::Sha512 => {
                let mut mac = Hmac::<Sha512>::new_from_slice(key)
                    .map_err(|_| SaslError::InvalidKey("HMAC-SHA-512 key invalid".to_string()))?;
                mac.update(data);
                Ok(mac.finalize().into_bytes().to_vec())
            }
        }
    }

    fn hash(&self, data: &[u8]) -> Result<Vec<u8>, SaslError> {
        match self.hash_family()? {
            ScramHash::Sha256 => {
                let mut hasher = Sha256::new();
                hasher.update(data);
                Ok(hasher.finalize().to_vec())
            }
            ScramHash::Sha512 => {
                let mut hasher = Sha512::new();
                hasher.update(data);
                Ok(hasher.finalize().to_vec())
            }
        }
    }

    fn hi(&self, password: &str, salt: &[u8], iterations: u32) -> Result<Vec<u8>, SaslError> {
        let family = self.hash_family()?;
        let mut output = vec![0u8; family.digest_len()];

        match family {
            ScramHash::Sha256 => {
                pbkdf2_hmac::<Sha256>(password.as_bytes(), salt, iterations, &mut output);
            }
            ScramHash::Sha512 => {
                pbkdf2_hmac::<Sha512>(password.as_bytes(), salt, iterations, &mut output);
            }
        }

        Ok(output)
    }

    fn parse_server_first(&mut self, challenge: &str) -> Result<(), SaslError> {
        let mut nonce = None;
        let mut salt = None;
        let mut iterations = None;

        for part in challenge.split(',') {
            // RFC 5802 §6: reject mandatory (m=) extensions
            if part.starts_with("m=") {
                return Err(SaslError::InvalidChallenge(
                    "Mandatory extension (m=) not supported".to_string(),
                ));
            }
            if let Some(value) = part.strip_prefix("r=") {
                nonce = Some(value.to_string());
            } else if let Some(value) = part.strip_prefix("s=") {
                salt = Some(general_purpose::STANDARD.decode(value).map_err(|e| {
                    SaslError::InvalidChallenge(format!("Invalid base64 salt: {}", e))
                })?);
            } else if let Some(value) = part.strip_prefix("i=") {
                iterations = Some(value.parse().map_err(|e| {
                    SaslError::InvalidChallenge(format!("Invalid iterations: {}", e))
                })?);
            }
        }

        let nonce =
            nonce.ok_or_else(|| SaslError::InvalidChallenge("Missing nonce".to_string()))?;
        let salt = salt.ok_or_else(|| SaslError::InvalidChallenge("Missing salt".to_string()))?;
        let iterations = iterations
            .ok_or_else(|| SaslError::InvalidChallenge("Missing iterations".to_string()))?;

        // Verify that server nonce starts with client nonce
        if !nonce.starts_with(&self.client_nonce) {
            return Err(SaslError::InvalidChallenge(
                "Server nonce does not start with client nonce".to_string(),
            ));
        }

        // Reject dangerously low iteration counts and absurdly expensive ones
        // (a malicious/buggy server must not be able to pin CPU in PBKDF2).
        if iterations < MIN_SCRAM_ITERATIONS {
            return Err(SaslError::InvalidChallenge(format!(
                "Iteration count {iterations} too low (minimum {MIN_SCRAM_ITERATIONS})"
            )));
        }
        if iterations > MAX_SCRAM_ITERATIONS {
            return Err(SaslError::InvalidChallenge(format!(
                "Iteration count {iterations} too high (maximum {MAX_SCRAM_ITERATIONS})"
            )));
        }
        if salt.len() > MAX_SCRAM_SALT_LEN {
            return Err(SaslError::InvalidChallenge(format!(
                "Salt length {} too large (maximum {MAX_SCRAM_SALT_LEN})",
                salt.len()
            )));
        }
        if nonce.len() > MAX_SCRAM_NONCE_LEN {
            return Err(SaslError::InvalidChallenge(format!(
                "Server nonce length {} too large (maximum {MAX_SCRAM_NONCE_LEN})",
                nonce.len()
            )));
        }

        self.server_nonce = Some(nonce);
        self.salt = Some(salt);
        self.iterations = Some(iterations);

        Ok(())
    }

    fn generate_client_final(&mut self) -> Result<String, SaslError> {
        let server_nonce = self.server_nonce.as_ref().ok_or(SaslError::InvalidState)?;
        let salt = self.salt.as_ref().ok_or(SaslError::InvalidState)?;
        let iterations = self.iterations.ok_or(SaslError::InvalidState)?;

        // Calculate SaltedPassword
        let salted_password = Zeroizing::new(self.hi(self.password.as_str(), salt, iterations)?);

        // ClientKey = HMAC(SaltedPassword, "Client Key")
        let client_key = Zeroizing::new(self.hmac(salted_password.as_slice(), b"Client Key")?);

        // StoredKey = H(ClientKey)
        let stored_key = Zeroizing::new(self.hash(client_key.as_slice())?);

        // ClientFirstMessageBare = "n=", escaped_username, ",r=", client_nonce
        // Must use escaped username (same as what was sent in client_first)
        let client_first_message_bare = format!(
            "n={},r={}",
            self.escape_name(&self.username),
            self.client_nonce
        );

        // ServerFirstMessage = "r=", server_nonce, ",s=", base64(salt), ",i=", iterations
        let server_first_message = format!(
            "r={},s={},i={}",
            server_nonce,
            general_purpose::STANDARD.encode(salt),
            iterations
        );

        // ClientFinalMessageWithoutProof = "c=" base64(cbind-input) ",r=", server_nonce
        // For plain SCRAM the cbind input is the GS2 header "n,," → "biws".
        let cbind_input = self.channel_binding.as_ref().map_or_else(
            || GS2_HEADER_NO_BINDING.as_bytes().to_vec(),
            |binding| binding.cbind_input(),
        );
        let client_final_message_without_proof = format!(
            "c={},r={}",
            general_purpose::STANDARD.encode(cbind_input),
            server_nonce
        );

        // AuthMessage = ClientFirstMessageBare + "," + ServerFirstMessage + "," + ClientFinalMessageWithoutProof
        let auth_message = Zeroizing::new(format!(
            "{},{},{}",
            client_first_message_bare, server_first_message, client_final_message_without_proof
        ));

        // ClientSignature = HMAC(StoredKey, AuthMessage)
        let client_signature =
            Zeroizing::new(self.hmac(stored_key.as_slice(), auth_message.as_bytes())?);

        // ClientProof = ClientKey XOR ClientSignature
        let client_proof = Zeroizing::new(
            client_key
                .iter()
                .zip(client_signature.iter())
                .map(|(k, s)| k ^ s)
                .collect::<Vec<u8>>(),
        );

        // Persist what server-signature verification needs.
        self.salted_password = Some(salted_password);
        self.auth_message = Some(auth_message);

        Ok(format!(
            "{},p={}",
            client_final_message_without_proof,
            general_purpose::STANDARD.encode(client_proof.as_slice())
        ))
    }

    #[cfg(test)]
    fn set_nonce(&mut self, nonce: &str) {
        self.client_nonce = nonce.to_string();
    }

    fn verify_server_signature(&self, signature: &str) -> Result<(), SaslError> {
        let salted_password = self
            .salted_password
            .as_ref()
            .ok_or(SaslError::InvalidState)?;
        let auth_message = self.auth_message.as_ref().ok_or(SaslError::InvalidState)?;

        // ServerKey = HMAC(SaltedPassword, "Server Key")
        let server_key = Zeroizing::new(self.hmac(salted_password.as_slice(), b"Server Key")?);

        // ServerSignature = HMAC(ServerKey, AuthMessage)
        let expected_signature = self.hmac(server_key.as_slice(), auth_message.as_bytes())?;

        let signature_bytes = general_purpose::STANDARD
            .decode(signature)
            .map_err(|e| SaslError::InvalidChallenge(format!("Invalid server signature: {}", e)))?;
        if !bool::from(signature_bytes.ct_eq(&expected_signature)) {
            return Err(SaslError::AuthenticationFailed(
                "Server signature verification failed".to_string(),
            ));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sha256_creds() -> SaslCredentials {
        SaslCredentials::scram_sha256("user", "pencil")
    }

    fn new_sha256(nonce: &str) -> ScramMechanism {
        let mut m = ScramMechanism::new_sha256();
        m.set_nonce(nonce);
        m
    }

    // ── State machine ────────────────────────────────────────────────

    #[test]
    fn test_initial_state() {
        let m = ScramMechanism::new_sha256();
        assert!(!m.is_complete());
        assert!(!m.is_success());
    }

    #[test]
    fn test_nonce_is_random() {
        let m1 = ScramMechanism::new_sha256();
        let m2 = ScramMechanism::new_sha256();
        assert_ne!(m1.client_nonce, m2.client_nonce);
    }

    #[test]
    fn test_state_gating() {
        let mut m = ScramMechanism::new_sha256();
        // Can't verify before challenge
        assert!(m.verify_server_final(b"v=x").is_err());
    }

    #[test]
    fn test_reset_clears_state() {
        let mut m = new_sha256("test-nonce");
        m.client_first(&sha256_creds(), None).unwrap();
        m.reset();
        assert!(!m.is_complete());
        assert!(!m.is_success());
        assert!(m.server_nonce.is_none());
        assert!(m.salt.is_none());
    }

    // ── Crypto primitives ────────────────────────────────────────────

    #[test]
    fn test_hash_sha256() {
        let m = ScramMechanism::new_sha256();
        let h = m.hash(b"hello").unwrap();
        assert_eq!(
            hex::encode(&h),
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
    }

    #[test]
    fn test_hmac_sha256() {
        let m = ScramMechanism::new_sha256();
        let mac = m
            .hmac(b"key", b"The quick brown fox jumps over the lazy dog")
            .unwrap();
        assert_eq!(
            hex::encode(&mac),
            "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
        );
    }

    #[test]
    fn test_hi_sha256() {
        let m = ScramMechanism::new_sha256();
        let dk = m.hi("password", b"salt", 1).unwrap();
        assert_eq!(
            hex::encode(&dk),
            "120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b"
        );
    }

    #[test]
    fn test_hash_sha512() {
        let m = ScramMechanism::new_sha512();
        assert_eq!(m.hash(b"hello").unwrap().len(), 64); // SHA-512 → 64 bytes
    }

    #[test]
    fn test_hi_sha512() {
        let m = ScramMechanism::new_sha512();
        let dk = m.hi("password", b"salt", 1).unwrap();
        assert_eq!(dk.len(), 64);
    }

    /// `new_for` accepts any mechanism type; a non-SCRAM mechanism must be
    /// reported as an error rather than hitting an `unreachable!()` in the
    /// crypto helpers.
    #[test]
    fn non_scram_mechanism_is_rejected_without_panicking() {
        let mut m = ScramMechanism::new_for(SaslMechanismType::Plain);
        let err = m.client_first(&sha256_creds(), None).unwrap_err();
        assert!(
            matches!(err, SaslError::MechanismNotSupported(_)),
            "unexpected error: {err:?}"
        );
        assert!(matches!(
            m.hmac(b"key", b"data"),
            Err(SaslError::MechanismNotSupported(_))
        ));
        assert!(matches!(
            m.hash(b"data"),
            Err(SaslError::MechanismNotSupported(_))
        ));
        assert!(matches!(
            m.hi("password", b"salt", 4096),
            Err(SaslError::MechanismNotSupported(_))
        ));
    }

    // ── RFC 7677 partial: Client-First + Server-First parsing ────────

    #[test]
    fn test_rfc7677_client_first() {
        let mut m = new_sha256("rOprNGfwEbeRWgbNEkqO");
        let cf = m.client_first(&sha256_creds(), None).unwrap();
        assert_eq!(
            std::str::from_utf8(&cf).unwrap(),
            "n,,n=user,r=rOprNGfwEbeRWgbNEkqO"
        );
    }

    #[test]
    fn test_rfc7677_parse_server_first() {
        let mut m = new_sha256("rOprNGfwEbeRWgbNEkqO");
        m.client_first(&sha256_creds(), None).unwrap();

        let sf = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let msg = m.client_final(sf.as_bytes()).unwrap();
        let s = std::str::from_utf8(&msg).unwrap();

        // Must contain c=biws (no channel binding) and a proof
        assert!(s.starts_with("c=biws,r="), "{s}");
        assert!(s.contains(",p="), "{s}");

        // Proof should be non-empty base64
        let proof = s.split("p=").nth(1).unwrap();
        assert!(!proof.is_empty());
        general_purpose::STANDARD.decode(proof).unwrap();
    }

    /// Full SCRAM-SHA-256 roundtrip: client-first → server-first → client-final → server-final.
    /// Uses deterministic nonce so the exchange is reproducible.
    #[test]
    fn test_scram_sha256_full_roundtrip() {
        let mut client = new_sha256("rOprNGfwEbeRWgbNEkqO");

        // 1. Client-First
        let cf = client.client_first(&sha256_creds(), None).unwrap();
        assert!(std::str::from_utf8(&cf).unwrap().contains("n,,n=user,r="));

        // 2. Simulate server: parse client-first, generate server-first with known salt
        let sf = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let cf_msg = client.client_final(sf.as_bytes()).unwrap();
        let cf_str = std::str::from_utf8(&cf_msg).unwrap();
        assert!(cf_str.contains(",p="));

        // 3. Simulate server: compute server signature from same inputs
        // Use a second SCRAM instance to mimic the server-side computation.
        let mut server = new_sha256("rOprNGfwEbeRWgbNEkqO");
        server.client_first(&sha256_creds(), None).unwrap();
        server.client_final(sf.as_bytes()).unwrap();

        // Both sides should compute the same salted_password → same ServerKey → same signature
        let server_key = server
            .hmac(server.salted_password.as_ref().unwrap(), b"Server Key")
            .unwrap();
        let server_sig = server
            .hmac(
                &server_key,
                server.auth_message.as_ref().unwrap().as_bytes(),
            )
            .unwrap();
        let srv_final = format!("v={}", general_purpose::STANDARD.encode(&server_sig));

        // 4. Client verifies
        client.verify_server_final(srv_final.as_bytes()).unwrap();
        assert!(client.is_complete());
        assert!(client.is_success());
    }

    /// Wrong server signature must be rejected.
    #[test]
    fn test_bad_server_signature_rejected() {
        let mut m = new_sha256("rOprNGfwEbeRWgbNEkqO");
        m.client_first(&sha256_creds(), None).unwrap();
        let sf = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        m.client_final(sf.as_bytes()).unwrap();

        let err = m
            .verify_server_final(b"v=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
            .unwrap_err();
        assert!(matches!(err, SaslError::AuthenticationFailed(_)));
    }

    // ── Error paths ──────────────────────────────────────────────────

    #[test]
    fn test_missing_nonce_rejected() {
        let mut m = new_sha256("test");
        m.client_first(&sha256_creds(), None).unwrap();
        assert!(
            m.client_final(b"s=c2FsdA==,i=4096")
                .unwrap_err()
                .to_string()
                .contains("Missing nonce")
        );
    }

    #[test]
    fn test_bad_nonce_prefix_rejected() {
        let mut m = new_sha256("my-nonce");
        m.client_first(&sha256_creds(), None).unwrap();
        assert!(
            m.client_final(b"r=wrong,s=c2FsdA==,i=4096")
                .unwrap_err()
                .to_string()
                .contains("nonce")
        );
    }

    // ── B1: Server-side `e=` error reporting ─────────────────────────

    #[test]
    fn test_server_error_e_is_reported() {
        let mut m = new_sha256("test");
        m.client_first(&sha256_creds(), None).unwrap();
        assert!(m.client_final(b"r=test123,s=c2FsdA==,i=4096").is_ok());
        let err = m
            .verify_server_final(b"e=authentication_failed")
            .unwrap_err();
        assert!(
            err.to_string().contains("authentication_failed"),
            "e= error should be reported: {err}"
        );
    }

    // ── B3: `m=` mandatory extension rejected ────────────────────────

    #[test]
    fn test_m_extension_rejected() {
        let mut m = new_sha256("test");
        m.client_first(&sha256_creds(), None).unwrap();
        let err = m.client_final(b"m=not-supported,r=test-random,s=c2FsdA==,i=4096");
        assert!(err.is_err(), "m= extension should be rejected");
        assert!(
            err.unwrap_err().to_string().contains("Mandatory extension"),
            "error should mention mandatory extension"
        );
    }

    // ── B4: Low iterations rejected ──────────────────────────────────

    #[test]
    fn test_low_iterations_rejected() {
        let mut m = new_sha256("test");
        m.client_first(&sha256_creds(), None).unwrap();
        let err = m.client_final(b"r=test-ok,s=c2FsdA==,i=1");
        assert!(err.is_err(), "i=1 should be rejected");
        assert!(
            err.unwrap_err().to_string().contains("too low"),
            "error should mention too low"
        );
    }

    #[test]
    fn test_edge_iterations_4096_accepted() {
        let mut m = new_sha256("test");
        m.client_first(&sha256_creds(), None).unwrap();
        // i=4096 is the minimum and should be accepted
        assert!(m.client_final(b"r=test-edge,s=c2FsdA==,i=4096").is_ok());
    }

    // ── B2: Username escaping ─────────────────────────────────────────

    #[test]
    fn test_username_with_special_chars_escaped() {
        let creds = SaslCredentials::scram_sha256("u,ser", "pass");
        let mut m = new_sha256("nonce123");
        let cf = m.client_first(&creds, None).unwrap();
        let cf_str = std::str::from_utf8(&cf).unwrap();
        // ',' should be escaped to "=2C"
        assert!(
            cf_str.contains("n=u=2Cser"),
            "comma in username should be escaped: {cf_str}"
        );
    }

    #[test]
    fn test_username_escape_roundtrip() {
        let creds = SaslCredentials::scram_sha256("user", "pass");
        let mut m = new_sha256("nonce123");
        let cf = m.client_first(&creds, None).unwrap();
        let cf_str = std::str::from_utf8(&cf).unwrap();
        // Normal username should be unchanged
        assert!(cf_str.contains("n=user"), "normal username: {cf_str}");
    }

    #[test]
    fn test_username_eq_escaped() {
        let creds = SaslCredentials::scram_sha256("u=ser", "pass");
        let mut m = new_sha256("nonce123");
        let cf = m.client_first(&creds, None).unwrap();
        let cf_str = std::str::from_utf8(&cf).unwrap();
        // '=' should be escaped to "=3D"
        assert!(
            cf_str.contains("n=u=3Dser"),
            "equals sign should be escaped: {cf_str}"
        );
    }

    #[test]
    fn rejects_absurd_server_parameters() {
        let mut m = ScramMechanism::new_sha256();
        m.client_first(&sha256_creds(), None).unwrap();
        let nonce = m.client_nonce.clone();

        let too_high = format!("r={nonce}server,s=c2FsdA==,i={}", MAX_SCRAM_ITERATIONS + 1);
        assert!(m.parse_server_first(&too_high).is_err());

        let too_much_salt = general_purpose::STANDARD.encode(vec![0u8; MAX_SCRAM_SALT_LEN + 1]);
        let huge_salt = format!("r={nonce}server,s={too_much_salt},i=4096");
        assert!(m.parse_server_first(&huge_salt).is_err());
    }

    #[test]
    fn scram_plus_requires_channel_binding() {
        let mut m = ScramMechanism::new_for(SaslMechanismType::ScramSha256Plus);
        let err = m.client_first(&sha256_creds(), None).unwrap_err();
        assert!(matches!(err, SaslError::ChannelBindingRequired), "{err:?}");
    }

    #[test]
    fn scram_plus_embeds_channel_binding_in_messages() {
        let mut m = ScramMechanism::new_for(SaslMechanismType::ScramSha256Plus);
        m.set_nonce("rOprNGfwEbeRWgbNEkqO");
        let binding = ScramChannelBinding::tls_server_end_point(vec![0xaa; 32]);

        let client_first = m.client_first(&sha256_creds(), Some(&binding)).unwrap();
        assert!(
            std::str::from_utf8(&client_first)
                .unwrap()
                .starts_with("p=tls-server-end-point,,n=user,r=")
        );

        let server_first = "r=rOprNGfwEbeRWgbNEkqOserver,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let client_final = m.client_final(server_first.as_bytes()).unwrap();
        let expected_cbind = general_purpose::STANDARD
            .encode([b"p=tls-server-end-point,,".as_slice(), &[0xaa; 32]].concat());
        assert!(
            std::str::from_utf8(&client_final)
                .unwrap()
                .starts_with(&format!("c={expected_cbind},r="))
        );
    }

    #[test]
    fn scram_plus_full_roundtrip_with_server_signature() {
        let mut client = ScramMechanism::new_for(SaslMechanismType::ScramSha512Plus);
        client.set_nonce("rOprNGfwEbeRWgbNEkqO");
        let binding = ScramChannelBinding::tls_server_end_point(vec![0x55; 32]);
        client
            .client_first(
                &SaslCredentials::scram_sha512_plus("user", "pencil"),
                Some(&binding),
            )
            .unwrap();

        let server_first = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        client.client_final(server_first.as_bytes()).unwrap();

        // Simulate the server signature using the same salted password and
        // AuthMessage the client computed.
        let salted_password = client.salted_password.as_ref().unwrap();
        let server_key = client
            .hmac(salted_password.as_slice(), b"Server Key")
            .unwrap();
        let signature = client
            .hmac(
                &server_key,
                client.auth_message.as_ref().unwrap().as_bytes(),
            )
            .unwrap();
        client
            .verify_server_final(
                format!("v={}", general_purpose::STANDARD.encode(signature)).as_bytes(),
            )
            .unwrap();
        assert!(client.is_success());
    }
}

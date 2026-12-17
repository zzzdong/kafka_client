//! RFC 5929 `tls-server-end-point` channel binding.
//!
//! SCRAM `-PLUS` mechanisms bind the SASL exchange to the TLS server
//! certificate (RFC 5802 §6, RFC 5929 §4.1). Kafka's Java broker/client
//! currently do not implement `SCRAM-*-PLUS`, so this data is only used when
//! the caller explicitly selects a `-PLUS` mechanism.
//!
//! The binding value is the hash of the peer certificate's DER encoding, using
//! the hash algorithm of the certificate's signature (SHA-256 for MD5/SHA-1
//! and for algorithms without a separate hash). Only the signature algorithm
//! OID embedded in the certificate is inspected here — the certificate itself
//! has already been validated by rustls.

use sha2::{Digest, Sha256, Sha384, Sha512};

/// Compute the RFC 5929 `tls-server-end-point` channel binding data for a
/// DER-encoded X.509 certificate.
///
/// Returns `None` when the certificate structure cannot be parsed; callers must
/// treat that as "channel binding unavailable" rather than falling back to a
/// different hash silently.
pub(crate) fn tls_server_end_point(cert_der: &[u8]) -> Option<Vec<u8>> {
    // Certificate ::= SEQUENCE { tbsCertificate, signatureAlgorithm, signatureValue }
    let (tag, cert_content, _) = take_tlv(cert_der)?;
    if tag != 0x30 {
        return None;
    }
    let (tbs_tag, _, after_tbs) = take_tlv(cert_content)?;
    if tbs_tag != 0x30 {
        return None;
    }
    let (alg_tag, alg_content, _) = take_tlv(after_tbs)?;
    if alg_tag != 0x30 {
        return None;
    }
    // AlgorithmIdentifier ::= SEQUENCE { algorithm OBJECT IDENTIFIER, parameters }
    let (oid_tag, oid, _) = take_tlv(alg_content)?;
    if oid_tag != 0x06 {
        return None;
    }

    Some(match signature_hash_algorithm(oid) {
        HashAlgorithm::Sha256 => Sha256::digest(cert_der).to_vec(),
        HashAlgorithm::Sha384 => Sha384::digest(cert_der).to_vec(),
        HashAlgorithm::Sha512 => Sha512::digest(cert_der).to_vec(),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HashAlgorithm {
    Sha256,
    Sha384,
    Sha512,
}

/// Map a certificate signature-algorithm OID to the RFC 5929 hash algorithm.
///
/// SHA-1/MD5 based signatures (and unknown algorithms) fall back to SHA-256.
fn signature_hash_algorithm(oid: &[u8]) -> HashAlgorithm {
    // sha384WithRSAEncryption (1.2.840.113549.1.1.12)
    const SHA384_RSA: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0c];
    // sha512WithRSAEncryption (1.2.840.113549.1.1.13)
    const SHA512_RSA: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0d];
    // ecdsa-with-SHA384 (1.2.840.10045.4.3.3)
    const SHA384_ECDSA: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x03];
    // ecdsa-with-SHA512 (1.2.840.10045.4.3.4)
    const SHA512_ECDSA: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x04];

    if oid == SHA384_RSA || oid == SHA384_ECDSA {
        HashAlgorithm::Sha384
    } else if oid == SHA512_RSA || oid == SHA512_ECDSA {
        HashAlgorithm::Sha512
    } else {
        HashAlgorithm::Sha256
    }
}

/// Read one DER TLV, returning `(tag, content, rest)`.
fn take_tlv(data: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    if data.is_empty() {
        return None;
    }
    let tag = data[0];
    let (len, len_bytes) = read_len(&data[1..])?;
    let content_start = 1usize.checked_add(len_bytes)?;
    let content_end = content_start.checked_add(len)?;
    if content_end > data.len() {
        return None;
    }
    Some((tag, &data[content_start..content_end], &data[content_end..]))
}

/// Read a DER length field, returning `(length, bytes_consumed)`.
fn read_len(data: &[u8]) -> Option<(usize, usize)> {
    let first = *data.first()?;
    if first < 0x80 {
        return Some((first as usize, 1));
    }
    let nbytes = (first & 0x7f) as usize;
    // 0x80 is the indefinite length form (not valid DER); more than 8 length
    // bytes cannot fit in a usize on any supported platform.
    if nbytes == 0 || nbytes > 8 || data.len() < 1 + nbytes {
        return None;
    }
    let mut len = 0usize;
    for byte in &data[1..1 + nbytes] {
        len = len.checked_mul(256)?.checked_add(*byte as usize)?;
    }
    Some((len, 1 + nbytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn der_len(n: usize) -> Vec<u8> {
        if n < 0x80 {
            return vec![n as u8];
        }
        let mut bytes = Vec::new();
        let mut value = n;
        while value > 0 {
            bytes.push((value & 0xff) as u8);
            value >>= 8;
        }
        bytes.reverse();
        let mut out = vec![0x80 | bytes.len() as u8];
        out.extend_from_slice(&bytes);
        out
    }

    fn tlv(tag: u8, content: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        out.extend_from_slice(&der_len(content.len()));
        out.extend_from_slice(content);
        out
    }

    fn synthetic_certificate(signature_oid: &[u8]) -> Vec<u8> {
        let tbs_certificate = tlv(0x30, &[]);
        let signature_algorithm = tlv(0x30, &tlv(0x06, signature_oid));
        let signature_value = tlv(0x03, &[0x00, 0x00]);
        let mut content = Vec::new();
        content.extend_from_slice(&tbs_certificate);
        content.extend_from_slice(&signature_algorithm);
        content.extend_from_slice(&signature_value);
        tlv(0x30, &content)
    }

    #[test]
    fn sha256_signature_uses_sha256() {
        // sha256WithRSAEncryption
        const OID: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0b];
        let cert = synthetic_certificate(OID);
        let binding = tls_server_end_point(&cert).expect("binding");
        assert_eq!(binding, Sha256::digest(&cert).to_vec());
    }

    #[test]
    fn sha384_and_sha512_signatures_use_matching_hash() {
        const SHA384_RSA: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0c];
        const SHA512_ECDSA: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x04];

        let cert = synthetic_certificate(SHA384_RSA);
        assert_eq!(
            tls_server_end_point(&cert).unwrap(),
            Sha384::digest(&cert).to_vec()
        );

        let cert = synthetic_certificate(SHA512_ECDSA);
        assert_eq!(
            tls_server_end_point(&cert).unwrap(),
            Sha512::digest(&cert).to_vec()
        );
    }

    #[test]
    fn sha1_signature_falls_back_to_sha256() {
        // sha1WithRSAEncryption
        const SHA1_RSA: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x05];
        let cert = synthetic_certificate(SHA1_RSA);
        assert_eq!(
            tls_server_end_point(&cert).unwrap(),
            Sha256::digest(&cert).to_vec()
        );
    }

    #[test]
    fn malformed_certificates_return_none() {
        assert!(tls_server_end_point(&[]).is_none());
        assert!(tls_server_end_point(&[0x30]).is_none());
        // Indefinite length is not valid DER.
        assert!(tls_server_end_point(&[0x30, 0x80, 0x00, 0x00]).is_none());
        // Length claims more bytes than available.
        assert!(tls_server_end_point(&[0x30, 0x82, 0xff, 0xff]).is_none());
        // The outer tag is not a SEQUENCE.
        assert!(tls_server_end_point(&[0x31, 0x00]).is_none());
    }

    #[test]
    fn absurd_length_does_not_overflow() {
        // 8 length bytes of 0xff would overflow a 64-bit usize when computing
        // the content end; the parser must reject it instead of wrapping.
        let mut cert = vec![0x30, 0x88];
        cert.extend_from_slice(&[0xff; 8]);
        assert!(tls_server_end_point(&cert).is_none());
    }
}

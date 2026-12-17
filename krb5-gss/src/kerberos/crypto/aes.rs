use aes::Aes128;
use aes::Aes256;
use aes::cipher::{BlockCipherDecrypt, BlockCipherEncrypt, KeyInit as AesKeyInit};
use cts::{CbcCs3, Decrypt as CtsDecrypt, Encrypt as CtsEncrypt, KeyIvInit as CtsKeyIvInit};

use super::etype::Etype;
use crate::error::{KerberosError, Result};

// ------------------------- AES-CTS (RFC 3962, CS3) -------------------------

pub(super) fn cts_encrypt<C: BlockCipherEncrypt + BlockCipherDecrypt + AesKeyInit>(
    key: &[u8],
    iv: &[u8],
    data: &[u8],
) -> Result<Vec<u8>> {
    const BS: usize = 16;
    if data.is_empty() {
        return Ok(Vec::new());
    }
    if data.len() <= BS {
        // Single block: AES (ECB mode) per RFC 3962 §5.
        let cipher = <C as AesKeyInit>::new_from_slice(key)
            .map_err(|e| KerberosError::Crypto(format!("invalid key length: {e}")))?;
        let mut block = [0u8; BS];
        block[..data.len()].copy_from_slice(data);
        cipher.encrypt_block(
            (&mut block[..])
                .try_into()
                .map_err(|_| KerberosError::Crypto("internal: block size mismatch".into()))?,
        );
        return Ok(block[..data.len()].to_vec());
    }
    // For exact block-size multiples (> 1 block): CBC + swap last two blocks (RFC 3962 CS3).
    if data.len().is_multiple_of(BS) {
        let cipher = <C as AesKeyInit>::new_from_slice(key)
            .map_err(|e| KerberosError::Crypto(format!("invalid key length: {e}")))?;
        let n_blocks = data.len() / BS;
        let mut out = vec![0u8; data.len()];
        let mut prev = [0u8; BS];
        prev.copy_from_slice(iv);
        for blk in 0..n_blocks {
            let mut buf = [0u8; BS];
            let start = blk * BS;
            buf.copy_from_slice(&data[start..start + BS]);
            for j in 0..BS {
                buf[j] ^= prev[j];
            }
            cipher.encrypt_block(
                (&mut buf[..])
                    .try_into()
                    .map_err(|_| KerberosError::Crypto("internal: block size mismatch".into()))?,
            );
            out[start..start + BS].copy_from_slice(&buf);
            prev = buf;
        }
        // CS3: swap last two blocks
        let last_two_start = out.len() - 2 * BS;
        let mut swapped = out[last_two_start + BS..].to_vec();
        swapped.extend_from_slice(&out[last_two_start..last_two_start + BS]);
        out[last_two_start..].copy_from_slice(&swapped);
        return Ok(out);
    }
    // Non-block-aligned multi-block: use cts crate (CbcCs3, CS3 variant, RFC 3962)
    let cipher = CbcCs3::<C>::new_from_slices(key, iv)
        .map_err(|e| KerberosError::Crypto(format!("invalid key/iv length: {e}")))?;
    let mut out = vec![0u8; data.len()];
    cipher
        .encrypt_b2b(data, &mut out)
        .map_err(|e| KerberosError::Crypto(format!("CTS encrypt failed: {e:?}")))?;
    Ok(out)
}

pub(super) fn cts_decrypt<C: BlockCipherEncrypt + BlockCipherDecrypt + AesKeyInit>(
    key: &[u8],
    iv: &[u8],
    data: &[u8],
) -> Result<Vec<u8>> {
    const BS: usize = 16;
    if data.is_empty() {
        return Ok(Vec::new());
    }
    if data.len() <= BS {
        // Single block: AES decrypt (ECB mode) per RFC 3962 §5.
        let cipher = <C as AesKeyInit>::new_from_slice(key)
            .map_err(|e| KerberosError::Crypto(format!("invalid key length: {e}")))?;
        let mut block = [0u8; BS];
        block[..data.len()].copy_from_slice(data);
        cipher.decrypt_block(
            (&mut block[..])
                .try_into()
                .map_err(|_| KerberosError::Crypto("internal: block size mismatch".into()))?,
        );
        return Ok(block[..data.len()].to_vec());
    }
    // For exact block-size multiples (> 1 block):
    // undo the CS3 swap first (swap last two blocks back), then CBC decrypt
    if data.len().is_multiple_of(BS) {
        let cipher = <C as AesKeyInit>::new_from_slice(key)
            .map_err(|e| KerberosError::Crypto(format!("invalid key length: {e}")))?;
        let n_blocks = data.len() / BS;
        // Undo CS3 swap: swap last two ciphertext blocks back
        let mut swapped = data.to_vec();
        let last_two_start = swapped.len() - 2 * BS;
        let mut reordered = swapped[last_two_start + BS..].to_vec();
        reordered.extend_from_slice(&swapped[last_two_start..last_two_start + BS]);
        swapped[last_two_start..].copy_from_slice(&reordered);

        // Standard CBC decrypt
        let mut out = vec![0u8; data.len()];
        let mut prev = [0u8; BS];
        prev.copy_from_slice(iv);
        for blk in 0..n_blocks {
            let mut buf = [0u8; BS];
            let start = blk * BS;
            buf.copy_from_slice(&swapped[start..start + BS]);
            cipher.decrypt_block(
                (&mut buf[..])
                    .try_into()
                    .map_err(|_| KerberosError::Crypto("internal: block size mismatch".into()))?,
            );
            for j in 0..BS {
                buf[j] ^= prev[j];
            }
            out[start..start + BS].copy_from_slice(&buf);
            prev.copy_from_slice(&swapped[start..start + BS]);
        }
        return Ok(out);
    }
    // Non-block-aligned multi-block: use cts crate
    let cipher = CbcCs3::<C>::new_from_slices(key, iv)
        .map_err(|e| KerberosError::Crypto(format!("invalid key/iv length: {e}")))?;
    let mut buf = data.to_vec();
    cipher
        .decrypt(&mut buf)
        .map_err(|e| KerberosError::Crypto(format!("CTS decrypt failed: {e:?}")))?;
    Ok(buf)
}

pub fn cts_encrypt_for(etype: Etype, key: &[u8], iv: &[u8], data: &[u8]) -> Result<Vec<u8>> {
    match etype {
        Etype::Aes128CtsHmacSha196 | Etype::Aes128CtsHmacSha256128 => {
            cts_encrypt::<Aes128>(key, iv, data)
        }
        Etype::Aes256CtsHmacSha196 | Etype::Aes256CtsHmacSha384192 => {
            cts_encrypt::<Aes256>(key, iv, data)
        }
    }
}

pub fn cts_decrypt_for(etype: Etype, key: &[u8], iv: &[u8], data: &[u8]) -> Result<Vec<u8>> {
    match etype {
        Etype::Aes128CtsHmacSha196 | Etype::Aes128CtsHmacSha256128 => {
            cts_decrypt::<Aes128>(key, iv, data)
        }
        Etype::Aes256CtsHmacSha196 | Etype::Aes256CtsHmacSha384192 => {
            cts_decrypt::<Aes256>(key, iv, data)
        }
    }
}

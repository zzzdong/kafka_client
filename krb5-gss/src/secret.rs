//! Shared helpers for handling secret key material (R-07).
//!
//! Two rules are applied consistently across the crate:
//! - **Debug must not leak secrets**: [`Redacted`] implements `Debug` by printing only
//!   the byte length, never the bytes (no decimal, hex or base64 representation).
//! - **Secrets must be zeroized on drop**: owned secret buffers call [`zeroize`] in
//!   their `Drop` impl (or are held in [`zeroize::Zeroizing`] when the field is private).
//!
//! The redaction is intentionally centralized here instead of being ad-hoc `format!`
//! strings in each struct, so a new secret-bearing type cannot accidentally re-use a
//! derived `Debug` and print key bytes.
use std::fmt;

use zeroize::Zeroize;

/// A redacted view over secret bytes.
///
/// `Debug` prints `<redacted: N bytes>`; the contents are never formatted.
pub(crate) struct Redacted<'a>(pub &'a [u8]);

impl fmt::Debug for Redacted<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<redacted: {} bytes>", self.0.len())
    }
}

/// Best-effort in-place wipe of a secret byte buffer.
///
/// Used by `Drop` impls of types that own `Vec<u8>` secret fields. The allocator may
/// still have copies of the bytes, so this is defense in depth, not a guarantee.
pub(crate) fn wipe(buf: &mut Vec<u8>) {
    buf.zeroize();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacted_debug_never_prints_contents() {
        let secret = [0xDE_u8, 0xAD, 0xBE, 0xEF, 0x00, 0x11];
        let rendered = format!("{:?}", Redacted(&secret));
        assert_eq!(rendered, "<redacted: 6 bytes>");
        assert!(!rendered.contains("222")); // decimal byte repr
        assert!(!rendered.contains("deadbeef")); // hex
    }

    #[test]
    fn wipe_clears_the_buffer() {
        let mut buf = vec![0xAA_u8; 32];
        wipe(&mut buf);
        assert!(buf.iter().all(|b| *b == 0), "buffer must be zeroized");
    }
}

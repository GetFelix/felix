//! A key wrapped to a public key, and its encoding.
//!
//! The encoding is fixed-length per suite and big-endian, like the storage
//! formats: `FLWK`, the suite as `u16`, a reserved `u16` (zero), the
//! recipient's 16-byte key id, then the suite's parts. For suite 1 those are
//! the ML-KEM-1024 ciphertext (1568 bytes), the ephemeral P-384 public key
//! (97 bytes, uncompressed) and the sealed key with its tag (48 bytes).
//!
//! Nothing here is checked for integrity: opening the key is the check, since
//! every part feeds the key derivation or the AEAD.

use crate::hybrid::{MLKEM_CIPHERTEXT_LEN, P384_PUBLIC_KEY_LEN, SEALED_LEN};
use crate::{KeyError, KeyId};

const MAGIC: [u8; 4] = *b"FLWK";
const HEADER_LEN: usize = 4 + 2 + 2 + 16;

/// Bytes in an encoded suite 1 [`WrappedKey`].
pub const WRAPPED_KEY_LEN: usize =
    HEADER_LEN + MLKEM_CIPHERTEXT_LEN + P384_PUBLIC_KEY_LEN + SEALED_LEN;

/// A key wrapped to one recipient public key. Opening it needs that key's
/// private half and the context it was wrapped with.
#[derive(Clone, PartialEq, Eq)]
pub struct WrappedKey {
    pub(crate) suite: Suite,
    pub(crate) recipient: KeyId,
    pub(crate) mlkem_ciphertext: Box<[u8]>,
    pub(crate) ecdh_ephemeral: [u8; P384_PUBLIC_KEY_LEN],
    pub(crate) sealed: [u8; SEALED_LEN],
}

impl WrappedKey {
    /// Decode a wrapped key. Refuses anything but a whole suite 1 encoding.
    pub fn decode(bytes: &[u8]) -> Result<Self, KeyError> {
        let malformed = |reason| KeyError::Malformed {
            what: "wrapped key",
            reason,
        };
        if bytes.len() < HEADER_LEN {
            return Err(malformed("shorter than its header"));
        }
        if bytes[0..4] != MAGIC {
            return Err(malformed("bad magic"));
        }
        let suite = Suite::from_code(u16::from_be_bytes([bytes[4], bytes[5]]))?;
        if bytes[6..8] != [0, 0] {
            return Err(malformed("reserved bytes are not zero"));
        }
        if bytes.len() != WRAPPED_KEY_LEN {
            return Err(malformed("wrong length for its suite"));
        }
        let mut recipient = [0u8; 16];
        recipient.copy_from_slice(&bytes[8..HEADER_LEN]);
        let (mlkem, rest) = bytes[HEADER_LEN..].split_at(MLKEM_CIPHERTEXT_LEN);
        let (ecdh, sealed) = rest.split_at(P384_PUBLIC_KEY_LEN);
        Ok(Self {
            suite,
            recipient: KeyId::from_bytes(recipient),
            mlkem_ciphertext: mlkem.into(),
            ecdh_ephemeral: ecdh.try_into().expect("split at its length"),
            sealed: sealed.try_into().expect("the rest is its length"),
        })
    }

    /// The suite the key was wrapped with.
    pub fn suite(&self) -> Suite {
        self.suite
    }

    /// The id of the public key it was wrapped to.
    pub fn recipient(&self) -> KeyId {
        self.recipient
    }

    /// The encoding [`WrappedKey::decode`] reads.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(WRAPPED_KEY_LEN);
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&self.suite.code().to_be_bytes());
        out.extend_from_slice(&[0, 0]);
        out.extend_from_slice(self.recipient.as_bytes());
        out.extend_from_slice(&self.mlkem_ciphertext);
        out.extend_from_slice(&self.ecdh_ephemeral);
        out.extend_from_slice(&self.sealed);
        out
    }
}

impl std::fmt::Debug for WrappedKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WrappedKey")
            .field("suite", &self.suite)
            .field("recipient", &self.recipient)
            .finish_non_exhaustive()
    }
}

/// A key wrap suite: the KEMs, KDF and AEAD a wrapped key was made with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Suite {
    /// ML-KEM-1024 and P-384 ECDH, combined with HKDF-SHA-384, sealing with
    /// AES-256-GCM.
    MlKem1024P384,
}

impl Suite {
    /// The suite's code in a wrapped key.
    pub fn code(self) -> u16 {
        match self {
            Self::MlKem1024P384 => 1,
        }
    }

    fn from_code(code: u16) -> Result<Self, KeyError> {
        match code {
            1 => Ok(Self::MlKem1024P384),
            other => Err(KeyError::UnknownSuite(other)),
        }
    }
}

#[cfg(test)]
mod tests;

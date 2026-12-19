//! A 256-bit secret key and the id that names a public key.

use std::fmt;

use zeroize::Zeroize;

use crate::KeyError;

/// Bytes in a [`SecretKey`].
pub const SECRET_KEY_LEN: usize = 32;

/// A 256-bit symmetric key: a data key, or a key derived from one.
///
/// The bytes are cleared when the key is dropped and never printed.
pub struct SecretKey([u8; SECRET_KEY_LEN]);

impl SecretKey {
    /// A fresh key from the system random source.
    pub fn generate() -> Result<Self, KeyError> {
        let mut bytes = [0u8; SECRET_KEY_LEN];
        aws_lc_rs::rand::fill(&mut bytes).map_err(|_| KeyError::Random)?;
        Ok(Self(bytes))
    }

    /// A key from bytes the caller already holds, such as an unwrapped key.
    pub fn from_bytes(bytes: [u8; SECRET_KEY_LEN]) -> Self {
        Self(bytes)
    }

    /// The key's bytes, for handing to a cipher.
    pub fn expose(&self) -> &[u8; SECRET_KEY_LEN] {
        &self.0
    }
}

impl Drop for SecretKey {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl fmt::Debug for SecretKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretKey(..)")
    }
}

/// Sixteen bytes that name a public key, derived from the key itself, so two
/// parties holding the same public key agree on its id without coordinating.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct KeyId([u8; 16]);

impl KeyId {
    /// An id from its bytes, as read from a wrapped key or a key file.
    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// The id's bytes.
    pub fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl fmt::Display for KeyId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for KeyId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "KeyId({self})")
    }
}

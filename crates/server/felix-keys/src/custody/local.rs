//! The root key as a hybrid key pair in a local file.
//!
//! The file is `FLKK`, version `u16` 1, suite `u16` 1, the ML-KEM-1024
//! decapsulation key (3168 bytes), the P-384 scalar (48 bytes), then a CRC-32
//! over everything before it, all big-endian. The CRC catches a damaged file
//! with a clear error; it is not a defence against tampering, which the
//! file's permissions are.
//!
//! A custody made from the public half alone can wrap but not open, for a
//! member that writes keys it never reads. The public half has a file of its
//! own: `FLKP`, version `u16` 1, suite `u16` 1, the ML-KEM-1024
//! encapsulation key (1568 bytes), the uncompressed P-384 point (97 bytes),
//! then a CRC-32, the same way. It holds nothing secret, so it is not held
//! to the key file's permissions.

use std::path::Path;

use zeroize::Zeroizing;

use crate::{
    HybridPrivateKey, HybridPublicKey, KeyCustody, KeyError, KeyId, SecretKey, WrappedKey,
};
use felix_suite::{MLKEM_DECAPSULATION_KEY_LEN, P384_PRIVATE_KEY_LEN};

const MAGIC: [u8; 4] = *b"FLKK";
const VERSION: u16 = 1;
const SUITE: u16 = 1;
const HEADER_LEN: usize = 8;
const FILE_LEN: usize = HEADER_LEN + MLKEM_DECAPSULATION_KEY_LEN + P384_PRIVATE_KEY_LEN + 4;
const PUBLIC_MAGIC: [u8; 4] = *b"FLKP";
/// The ML-KEM-1024 encapsulation key and the uncompressed P-384 point.
const MLKEM_ENCAPSULATION_KEY_LEN: usize = 1568;
const P384_PUBLIC_KEY_LEN: usize = 97;
const PUBLIC_FILE_LEN: usize = HEADER_LEN + MLKEM_ENCAPSULATION_KEY_LEN + P384_PUBLIC_KEY_LEN + 4;

/// A root key held in a local file.
#[derive(Debug)]
pub struct LocalCustody {
    public: HybridPublicKey,
    private: Option<HybridPrivateKey>,
}

impl LocalCustody {
    /// A custody with a fresh key pair.
    pub fn generate() -> Result<Self, KeyError> {
        Ok(Self::from_private(HybridPrivateKey::generate()?))
    }

    /// A custody over a key pair the caller holds.
    pub fn from_private(private: HybridPrivateKey) -> Self {
        Self {
            public: private.public_key().clone(),
            private: Some(private),
        }
    }

    /// A custody that wraps to `public` and cannot open anything.
    pub fn wrap_only(public: HybridPublicKey) -> Self {
        Self {
            public,
            private: None,
        }
    }

    /// Read a key file. On Unix a file that its group or others can read is
    /// refused: it is the key every other key is wrapped under.
    pub fn load(path: &Path) -> Result<Self, KeyError> {
        let io = |source| KeyError::Io {
            path: path.to_owned(),
            source,
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(path).map_err(io)?.permissions().mode();
            if mode & 0o077 != 0 {
                return Err(KeyError::Malformed {
                    what: "root key file",
                    reason: "readable by its group or others; it must be mode 0600 or tighter",
                });
            }
        }
        let bytes = Zeroizing::new(std::fs::read(path).map_err(io)?);
        Self::from_file_bytes(&bytes)
    }

    /// Write the key file to `path`, which must not exist, readable by its
    /// owner only. Refuses a wrap-only custody.
    pub fn save(&self, path: &Path) -> Result<(), KeyError> {
        use std::io::Write;
        let io = |source| KeyError::Io {
            path: path.to_owned(),
            source,
        };
        let bytes = self.file_bytes()?;
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut file = options.open(path).map_err(io)?;
        file.write_all(&bytes).map_err(io)?;
        file.sync_all().map_err(io)
    }

    /// Decode a key file's bytes.
    pub fn from_file_bytes(bytes: &[u8]) -> Result<Self, KeyError> {
        let malformed = |reason| KeyError::Malformed {
            what: "root key file",
            reason,
        };
        if bytes.len() != FILE_LEN {
            return Err(malformed("wrong length"));
        }
        if bytes[0..4] != MAGIC {
            return Err(malformed("bad magic"));
        }
        if u16::from_be_bytes([bytes[4], bytes[5]]) != VERSION {
            return Err(malformed("unknown version"));
        }
        let suite = u16::from_be_bytes([bytes[6], bytes[7]]);
        if suite != SUITE {
            return Err(KeyError::UnknownSuite(suite));
        }
        let (body, crc) = bytes.split_at(FILE_LEN - 4);
        if crc32fast::hash(body).to_be_bytes() != crc {
            return Err(malformed("checksum mismatch"));
        }
        let (mlkem, ecdh) = body[HEADER_LEN..].split_at(MLKEM_DECAPSULATION_KEY_LEN);
        Ok(Self::from_private(HybridPrivateKey::from_bytes(
            mlkem, ecdh,
        )?))
    }

    /// The key file's bytes, cleared on drop. Refuses a wrap-only custody.
    pub fn file_bytes(&self) -> Result<Zeroizing<Vec<u8>>, KeyError> {
        let private = self.private.as_ref().ok_or(KeyError::WrapOnly)?;
        let (mlkem, ecdh) = private.to_bytes()?;
        let mut out = Zeroizing::new(Vec::with_capacity(FILE_LEN));
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&VERSION.to_be_bytes());
        out.extend_from_slice(&SUITE.to_be_bytes());
        out.extend_from_slice(&mlkem);
        out.extend_from_slice(&ecdh);
        let crc = crc32fast::hash(&out);
        out.extend_from_slice(&crc.to_be_bytes());
        Ok(out)
    }

    /// The public half, which can be given to members that only wrap.
    pub fn public_key(&self) -> &HybridPublicKey {
        &self.public
    }

    /// Read a public key file into a custody that wraps but cannot open.
    pub fn load_public(path: &Path) -> Result<Self, KeyError> {
        let bytes = std::fs::read(path).map_err(|source| KeyError::Io {
            path: path.to_owned(),
            source,
        })?;
        Self::from_public_file_bytes(&bytes)
    }

    /// Write the public half's file to `path`, which must not exist.
    pub fn save_public(&self, path: &Path) -> Result<(), KeyError> {
        use std::io::Write;
        let io = |source| KeyError::Io {
            path: path.to_owned(),
            source,
        };
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(io)?;
        file.write_all(&self.public_file_bytes()).map_err(io)?;
        file.sync_all().map_err(io)
    }

    /// Decode a public key file's bytes into a wrap-only custody.
    pub fn from_public_file_bytes(bytes: &[u8]) -> Result<Self, KeyError> {
        let malformed = |reason| KeyError::Malformed {
            what: "root public key file",
            reason,
        };
        if bytes.len() != PUBLIC_FILE_LEN {
            return Err(malformed("wrong length"));
        }
        if bytes[0..4] != PUBLIC_MAGIC {
            return Err(malformed("bad magic"));
        }
        if u16::from_be_bytes([bytes[4], bytes[5]]) != VERSION {
            return Err(malformed("unknown version"));
        }
        let suite = u16::from_be_bytes([bytes[6], bytes[7]]);
        if suite != SUITE {
            return Err(KeyError::UnknownSuite(suite));
        }
        let (body, crc) = bytes.split_at(PUBLIC_FILE_LEN - 4);
        if crc32fast::hash(body).to_be_bytes() != crc {
            return Err(malformed("checksum mismatch"));
        }
        let (mlkem, ecdh) = body[HEADER_LEN..].split_at(MLKEM_ENCAPSULATION_KEY_LEN);
        Ok(Self::wrap_only(HybridPublicKey::from_bytes(mlkem, ecdh)?))
    }

    /// The public half's file bytes.
    pub fn public_file_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(PUBLIC_FILE_LEN);
        out.extend_from_slice(&PUBLIC_MAGIC);
        out.extend_from_slice(&VERSION.to_be_bytes());
        out.extend_from_slice(&SUITE.to_be_bytes());
        out.extend_from_slice(self.public.mlkem_bytes());
        out.extend_from_slice(self.public.ecdh_bytes());
        let crc = crc32fast::hash(&out);
        out.extend_from_slice(&crc.to_be_bytes());
        out
    }
}

impl KeyCustody for LocalCustody {
    fn root_id(&self) -> KeyId {
        self.public.id()
    }

    fn wrap(&self, key: &SecretKey, context: &[u8]) -> Result<Vec<u8>, KeyError> {
        Ok(self.public.wrap(key, context)?.encode())
    }

    fn unwrap(&self, wrapped: &[u8], context: &[u8]) -> Result<SecretKey, KeyError> {
        let private = self.private.as_ref().ok_or(KeyError::WrapOnly)?;
        private.unwrap(&WrappedKey::decode(wrapped)?, context)
    }
}

#[cfg(test)]
mod tests;

//! The keys bodies and whole files are sealed under, derived from a data key.
//!
//! A segment key is HKDF-SHA-384 of the data key, salted with the segment
//! header's random salt, over the keyring id, the data key's id and the
//! segment's first index or offset. Every segment therefore has its own key
//! even when two segments start at the same position, as after a cut.
//!
//! A body is sealed with AES-256-GCM. The nonce is the body's byte position
//! in the segment, 8 bytes big-endian then 4 zero bytes, and the associated
//! data is the header that describes the body. The position is a safe nonce
//! only because an encrypted segment never has two different bodies written
//! at one position; the segment writer keeps that rule.

use std::fmt;

use aws_lc_rs::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use aws_lc_rs::hkdf::{HKDF_SHA384, KeyType, Salt};
use felix_keys::{KeyError, SecretKey};

use super::keyring::{DataKeyId, KeyringId, OpenKeyring};
use crate::error::{Corruption, CorruptionKind};

/// The bytes of salt a segment header carries.
pub const SALT_LEN: usize = 16;

/// The bytes AES-GCM adds to every sealed body.
pub const TAG_LEN: usize = 16;

const SEGMENT_LABEL: &[u8] = b"felix segment key v1";
const FILE_LABEL: &[u8] = b"felix file key v1";
const FILE_HEADER_LEN: usize = 4 + NONCE_LEN;

/// A segment header's random salt.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SegmentSalt([u8; SALT_LEN]);

impl SegmentSalt {
    pub fn generate() -> Result<Self, KeyError> {
        let mut bytes = [0u8; SALT_LEN];
        aws_lc_rs::rand::fill(&mut bytes).map_err(|_| KeyError::Random)?;
        Ok(Self(bytes))
    }

    pub fn from_bytes(bytes: [u8; SALT_LEN]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; SALT_LEN] {
        &self.0
    }
}

impl fmt::Debug for SegmentSalt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SegmentSalt(")?;
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        write!(f, ")")
    }
}

/// The key one segment file's bodies are sealed under.
pub struct SegmentKey {
    key: LessSafeKey,
}

impl SegmentKey {
    /// The key for the segment whose header names data key `key_id`, starts
    /// at `first` and carries `salt`. `None` when the keyring has no such
    /// key, which is damage.
    pub fn derive(
        keyring: &OpenKeyring,
        key_id: DataKeyId,
        first: u64,
        salt: &SegmentSalt,
    ) -> Option<Self> {
        let data_key = keyring.get(key_id)?;
        let keyring_id = keyring.id();
        let info = [
            SEGMENT_LABEL,
            keyring_id.as_bytes(),
            &key_id.to_be_bytes(),
            &first.to_be_bytes(),
        ];
        Some(Self {
            key: expand(data_key, salt.as_bytes(), &info),
        })
    }

    /// Seal `body` in place, as the bytes at `position` described by
    /// `header`. Appends the tag.
    pub fn seal(&self, position: u64, header: &[u8], body: &mut Vec<u8>) {
        self.key
            .seal_in_place_append_tag(position_nonce(position), Aad::from(header), body)
            .expect("AES-GCM seals any body a segment holds");
    }

    /// [`Self::seal`] of a body already in place, for a caller that has
    /// room after it: encrypts `body` and returns the tag to put after it.
    pub fn seal_in_place(&self, position: u64, header: &[u8], body: &mut [u8]) -> [u8; TAG_LEN] {
        let tag = self
            .key
            .seal_in_place_separate_tag(position_nonce(position), Aad::from(header), body)
            .expect("AES-GCM seals any body a segment holds");
        let mut out = [0u8; TAG_LEN];
        out.copy_from_slice(tag.as_ref());
        out
    }

    /// Open a body sealed at `position` under `header`, in place. Returns the
    /// plaintext, which is `sealed` without its tag.
    pub fn open<'a>(
        &self,
        position: u64,
        header: &[u8],
        sealed: &'a mut [u8],
    ) -> Result<&'a mut [u8], Corruption> {
        let len = sealed.len();
        self.key
            .open_in_place(position_nonce(position), Aad::from(header), sealed)
            .map(|plain| &mut plain[..])
            .map_err(|_| {
                Corruption::new(CorruptionKind::BodyAuthentication { len }).at_position(position)
            })
    }
}

impl fmt::Debug for SegmentKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SegmentKey(..)")
    }
}

/// Seals a file that is replaced whole, such as `keys.idx`, `head` or
/// `producers`, under the keyring's newest key.
///
/// Sealed layout: the data key's id (u32 big-endian), a random 12-byte
/// nonce, the ciphertext and its tag. The associated data is the file's name
/// and the keyring's id, so a sealed file renamed or moved to another
/// keyring does not open.
pub struct FileSeal;

impl FileSeal {
    /// The bytes to store for `plaintext` as the file `name`.
    pub fn seal(keyring: &OpenKeyring, name: &str, plaintext: &[u8]) -> Result<Vec<u8>, KeyError> {
        let (key_id, data_key) = keyring.newest();
        let mut nonce = [0u8; NONCE_LEN];
        aws_lc_rs::rand::fill(&mut nonce).map_err(|_| KeyError::Random)?;
        let key = file_key(keyring.id(), key_id, data_key, name);
        let mut out = Vec::with_capacity(FILE_HEADER_LEN + plaintext.len() + TAG_LEN);
        out.extend_from_slice(&key_id.to_be_bytes());
        out.extend_from_slice(&nonce);
        let mut body = plaintext.to_vec();
        key.seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(&file_aad(keyring.id(), name)),
            &mut body,
        )
        .map_err(|_| KeyError::Crypto("file seal"))?;
        out.extend_from_slice(&body);
        Ok(out)
    }

    /// The plaintext of `sealed`, stored as the file `name`.
    pub fn open(keyring: &OpenKeyring, name: &str, sealed: &[u8]) -> Result<Vec<u8>, Corruption> {
        let damaged = |detail| Corruption::new(CorruptionKind::Keyring { detail });
        if sealed.len() < FILE_HEADER_LEN + TAG_LEN {
            return Err(damaged("sealed file shorter than its header and tag"));
        }
        let key_id = u32::from_be_bytes(sealed[..4].try_into().expect("four bytes"));
        let nonce: [u8; NONCE_LEN] = sealed[4..FILE_HEADER_LEN].try_into().expect("twelve bytes");
        let data_key = keyring
            .get(key_id)
            .ok_or_else(|| damaged("sealed file names a data key the keyring lacks"))?;
        let key = file_key(keyring.id(), key_id, data_key, name);
        let mut body = sealed[FILE_HEADER_LEN..].to_vec();
        let len = body.len();
        let plain_len = key
            .open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(&file_aad(keyring.id(), name)),
                &mut body,
            )
            .map_err(|_| Corruption::new(CorruptionKind::BodyAuthentication { len }))?
            .len();
        body.truncate(plain_len);
        Ok(body)
    }
}

fn file_key(
    keyring: KeyringId,
    key_id: DataKeyId,
    data_key: &SecretKey,
    name: &str,
) -> LessSafeKey {
    let info = [
        FILE_LABEL,
        keyring.as_bytes(),
        &key_id.to_be_bytes(),
        name.as_bytes(),
    ];
    expand(data_key, &[], &info)
}

fn file_aad(keyring: KeyringId, name: &str) -> Vec<u8> {
    let mut aad = Vec::with_capacity(16 + name.len());
    aad.extend_from_slice(keyring.as_bytes());
    aad.extend_from_slice(name.as_bytes());
    aad
}

fn position_nonce(position: u64) -> Nonce {
    let mut nonce = [0u8; NONCE_LEN];
    nonce[..8].copy_from_slice(&position.to_be_bytes());
    Nonce::assume_unique_for_key(nonce)
}

struct Aes256;

impl KeyType for Aes256 {
    fn len(&self) -> usize {
        AES_256_GCM.key_len()
    }
}

fn expand(data_key: &SecretKey, salt: &[u8], info: &[&[u8]]) -> LessSafeKey {
    let prk = Salt::new(HKDF_SHA384, salt).extract(data_key.expose());
    let mut key = zeroize::Zeroizing::new([0u8; 32]);
    prk.expand(info, Aes256)
        .and_then(|okm| okm.fill(&mut key[..]))
        .expect("32 bytes is within HKDF-SHA-384's output");
    LessSafeKey::new(UnboundKey::new(&AES_256_GCM, &key[..]).expect("a 32-byte AES-256 key"))
}

#[cfg(test)]
mod tests;

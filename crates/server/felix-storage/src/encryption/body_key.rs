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
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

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
const SNAPSHOT_LABEL: &[u8] = b"felix snapshot key v1";
/// `"FXSF"`: the first bytes of a sealed whole file.
const FILE_MAGIC: [u8; 4] = *b"FXSF";
const FILE_FORMAT: u16 = 1;
/// magic(4) format(2) data_key_id(4) nonce(12).
const FILE_HEADER_LEN: usize = 4 + 2 + 4 + NONCE_LEN;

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
    /// The keyring's count of bytes sealed, for its rotation schedule.
    sealed: Arc<AtomicU64>,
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
            sealed: keyring.sealed_counter(),
        })
    }

    /// Seal `body` in place, as the bytes at `position` described by
    /// `header`. Appends the tag.
    pub fn seal(&self, position: u64, header: &[u8], body: &mut Vec<u8>) {
        self.count(body.len());
        self.key
            .seal_in_place_append_tag(position_nonce(position), Aad::from(header), body)
            .expect("AES-GCM seals any body a segment holds");
    }

    /// [`Self::seal`] of a body already in place, for a caller that has
    /// room after it: encrypts `body` and returns the tag to put after it.
    pub fn seal_in_place(&self, position: u64, header: &[u8], body: &mut [u8]) -> [u8; TAG_LEN] {
        self.count(body.len());
        let tag = self
            .key
            .seal_in_place_separate_tag(position_nonce(position), Aad::from(header), body)
            .expect("AES-GCM seals any body a segment holds");
        let mut out = [0u8; TAG_LEN];
        out.copy_from_slice(tag.as_ref());
        out
    }

    fn count(&self, len: usize) {
        self.sealed
            .fetch_add(u64::try_from(len).unwrap_or(u64::MAX), Ordering::Relaxed);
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

/// The key one sealed snapshot file's chunks are sealed under.
///
/// HKDF-SHA-384 of the data key, salted with the file's random salt, over
/// the keyring id and the data key's id. The nonce is the chunk's number,
/// which is safe because every file has its own salt and so its own key.
pub struct SnapshotKey {
    key: LessSafeKey,
}

impl SnapshotKey {
    /// The key for a snapshot file whose header names data key `key_id` and
    /// carries `salt`. `None` when the keyring has no such key.
    pub fn derive(keyring: &OpenKeyring, key_id: DataKeyId, salt: &SegmentSalt) -> Option<Self> {
        let data_key = keyring.get(key_id)?;
        let keyring_id = keyring.id();
        let info = [SNAPSHOT_LABEL, keyring_id.as_bytes(), &key_id.to_be_bytes()];
        Some(Self {
            key: expand(data_key, salt.as_bytes(), &info),
        })
    }

    /// Seal `chunk` in place as chunk number `number`, bound to `aad`.
    /// Appends the tag.
    pub fn seal(&self, number: u64, aad: &[u8], chunk: &mut Vec<u8>) {
        self.key
            .seal_in_place_append_tag(position_nonce(number), Aad::from(aad), chunk)
            .expect("AES-GCM seals any chunk a snapshot holds");
    }

    /// Open chunk number `number` in place. Returns the plaintext, which is
    /// `sealed` without its tag.
    pub fn open<'a>(
        &self,
        number: u64,
        aad: &[u8],
        sealed: &'a mut [u8],
    ) -> Result<&'a mut [u8], Corruption> {
        let len = sealed.len();
        self.key
            .open_in_place(position_nonce(number), Aad::from(aad), sealed)
            .map(|plain| &mut plain[..])
            .map_err(|_| Corruption::new(CorruptionKind::BodyAuthentication { len }))
    }
}

impl fmt::Debug for SnapshotKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SnapshotKey(..)")
    }
}

/// Seals a file that is replaced whole, such as `keys.idx`, `head` or
/// `producers`, under the keyring's newest key.
///
/// Sealed layout: the magic `"FXSF"`, the format (u16, 1), the data key's
/// id (u32), a random 12-byte nonce, then the ciphertext and its tag, all
/// big-endian. The associated data is that header, the keyring's id and the
/// file's name, so a sealed file renamed or moved to another keyring does
/// not open. Each file has its own key, derived from the data key over the
/// keyring id, the data key's id and the file's name.
pub struct FileSeal;

impl FileSeal {
    /// The bytes to store for `plaintext` as the file `name`.
    pub fn seal(keyring: &OpenKeyring, name: &str, plaintext: &[u8]) -> Result<Vec<u8>, KeyError> {
        let (key_id, data_key) = keyring.newest();
        let mut nonce = [0u8; NONCE_LEN];
        aws_lc_rs::rand::fill(&mut nonce).map_err(|_| KeyError::Random)?;
        let key = file_key(keyring.id(), key_id, data_key, name);
        let mut out = Vec::with_capacity(FILE_HEADER_LEN + plaintext.len() + TAG_LEN);
        out.extend_from_slice(&FILE_MAGIC);
        out.extend_from_slice(&FILE_FORMAT.to_be_bytes());
        out.extend_from_slice(&key_id.to_be_bytes());
        out.extend_from_slice(&nonce);
        let aad = file_aad(&out, keyring.id(), name);
        out.extend_from_slice(plaintext);
        let tag = key
            .seal_in_place_separate_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(&aad),
                &mut out[FILE_HEADER_LEN..],
            )
            .map_err(|_| KeyError::Crypto("file seal"))?;
        out.extend_from_slice(tag.as_ref());
        Ok(out)
    }

    /// Whether `bytes` begin as a sealed file does. A file without the magic
    /// was written in the clear.
    pub fn is_sealed(bytes: &[u8]) -> bool {
        bytes.starts_with(&FILE_MAGIC)
    }

    /// The plaintext of `sealed`, stored as the file `name`.
    pub fn open(keyring: &OpenKeyring, name: &str, sealed: &[u8]) -> Result<Vec<u8>, Corruption> {
        let damaged = |detail| Corruption::new(CorruptionKind::Keyring { detail });
        if sealed.len() < FILE_HEADER_LEN + TAG_LEN {
            return Err(damaged("sealed file shorter than its header and tag"));
        }
        if !Self::is_sealed(sealed) {
            return Err(damaged("sealed file without its magic"));
        }
        if sealed[4..6] != FILE_FORMAT.to_be_bytes() {
            return Err(damaged("sealed file of an unknown format"));
        }
        let key_id = Self::key_id(sealed).expect("checked length");
        let nonce: [u8; NONCE_LEN] = sealed[10..FILE_HEADER_LEN]
            .try_into()
            .expect("twelve bytes");
        let data_key = keyring.get(key_id).ok_or_else(|| {
            Corruption::new(CorruptionKind::SegmentKey {
                key_id,
                detail: "a sealed file names a data key the keyring lacks",
            })
        })?;
        let key = file_key(keyring.id(), key_id, data_key, name);
        let aad = file_aad(&sealed[..FILE_HEADER_LEN], keyring.id(), name);
        let mut body = sealed[FILE_HEADER_LEN..].to_vec();
        let len = body.len();
        let plain_len = key
            .open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(&aad),
                &mut body,
            )
            .map_err(|_| Corruption::new(CorruptionKind::BodyAuthentication { len }))?
            .len();
        body.truncate(plain_len);
        Ok(body)
    }

    /// The data key a sealed file names, when it is long enough to name one.
    pub fn key_id(sealed: &[u8]) -> Option<DataKeyId> {
        Some(u32::from_be_bytes(sealed.get(6..10)?.try_into().ok()?))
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

fn file_aad(header: &[u8], keyring: KeyringId, name: &str) -> Vec<u8> {
    let mut aad = Vec::with_capacity(header.len() + 16 + name.len());
    aad.extend_from_slice(header);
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

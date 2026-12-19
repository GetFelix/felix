//! A snapshot file sealed under its log's keyring.
//!
//! The file starts with a seal header: `"FXSN"`, a format, the data key's
//! id and a random salt. The snapshot's own 40-byte header follows in the
//! clear, then its metadata and data, cut into 64 KiB chunks that are each
//! sealed with AES-256-GCM under a key derived for this file
//! ([`SnapshotKey`]). Chunk *i* uses nonce *i*, and its associated data is
//! the seal header, the snapshot header up to its crc (which names the
//! snapshot's index, generation and lengths) and whether the chunk is the
//! last. A cut, reordered or spliced file fails to open, and a reader can
//! stream it a chunk at a time. A snapshot with no metadata and no data
//! still has one empty chunk, so a cut cannot pass for an empty snapshot.
//!
//! The crc in the snapshot header covers the plaintext, as in a file kept
//! in the clear: a receive writes it once the data is all here, after the
//! chunks are sealed, so it is not part of their associated data.

use std::io::{self, Read};

use crate::encryption::{OpenKeyring, SegmentSalt, SnapshotKey, TAG_LEN};
use crate::raft_log::invalid;

use super::HEADER_LEN;

/// `"FXSN"`: the first bytes of a sealed snapshot file.
const MAGIC: [u8; 4] = *b"FXSN";
const FORMAT: u16 = 1;
/// magic(4) format(2) data_key_id(4) salt(16).
pub(super) const SEAL_HEADER_LEN: usize = 4 + 2 + 4 + crate::encryption::SALT_LEN;
/// The plaintext bytes in every chunk but the last.
pub(super) const CHUNK_LEN: usize = 64 * 1024;
/// The bytes of the snapshot header the chunks are bound to: all but the crc.
const BOUND_HEADER_LEN: usize = 36;

/// Whether `prefix`, a file's first bytes, begins a sealed snapshot.
pub(super) fn is_sealed(prefix: &[u8]) -> bool {
    prefix.starts_with(&MAGIC)
}

/// How many chunks hold `body` bytes of metadata and data: at least one.
pub(super) fn chunks(body: u64) -> u64 {
    body.div_ceil(CHUNK_LEN as u64).max(1)
}

/// The length of a sealed file whose metadata and data are `body` bytes, or
/// `None` past `u64`: a damaged header can declare any length.
pub(super) fn file_len(body: u64) -> Option<u64> {
    chunks(body)
        .checked_mul(TAG_LEN as u64)?
        .checked_add(body)?
        .checked_add((SEAL_HEADER_LEN + HEADER_LEN) as u64)
}

/// The metadata and data length a snapshot header declares, or `None` past
/// `u64`.
fn body_len(header: &[u8; HEADER_LEN]) -> Option<u64> {
    let meta = u32::from_be_bytes(header[24..28].try_into().expect("4 bytes"));
    let data = u64::from_be_bytes(header[28..36].try_into().expect("8 bytes"));
    u64::from(meta).checked_add(data)
}

/// The body length a snapshot header declares, when a sealed file of that
/// body fits in `u64`.
fn sealed_body_len(header: &[u8; HEADER_LEN]) -> Option<u64> {
    body_len(header).filter(|&body| file_len(body).is_some())
}

fn aad(seal_header: &[u8; SEAL_HEADER_LEN], header: &[u8; HEADER_LEN]) -> Vec<u8> {
    let mut aad = Vec::with_capacity(SEAL_HEADER_LEN + BOUND_HEADER_LEN + 1);
    aad.extend_from_slice(seal_header);
    aad.extend_from_slice(&header[..BOUND_HEADER_LEN]);
    // The last-chunk flag, set per chunk.
    aad.push(0);
    aad
}

/// Seals a snapshot's metadata and data as they are written, a chunk at a
/// time, under the keyring's newest key and a fresh salt.
pub(super) struct Sealer {
    key: SnapshotKey,
    seal_header: [u8; SEAL_HEADER_LEN],
    aad: Vec<u8>,
    chunks: u64,
    body_len: u64,
    taken: u64,
    next: u64,
    pending: Vec<u8>,
}

impl Sealer {
    /// A sealer for the snapshot whose header, its crc not yet known, is
    /// `header`.
    pub(super) fn new(keyring: &OpenKeyring, header: &[u8; HEADER_LEN]) -> io::Result<Self> {
        let salt = SegmentSalt::generate()
            .map_err(|err| io::Error::other(format!("sealing a snapshot: {err}")))?;
        let (key_id, _) = keyring.newest();
        let key = SnapshotKey::derive(keyring, key_id, &salt).expect("the newest key is held");
        let mut seal_header = [0u8; SEAL_HEADER_LEN];
        seal_header[0..4].copy_from_slice(&MAGIC);
        seal_header[4..6].copy_from_slice(&FORMAT.to_be_bytes());
        seal_header[6..10].copy_from_slice(&key_id.to_be_bytes());
        seal_header[10..].copy_from_slice(salt.as_bytes());
        let body_len = sealed_body_len(header)
            .ok_or_else(|| invalid("a snapshot too large to seal".to_owned()))?;
        Ok(Self {
            key,
            aad: aad(&seal_header, header),
            seal_header,
            chunks: chunks(body_len),
            body_len,
            taken: 0,
            next: 0,
            pending: Vec::with_capacity(CHUNK_LEN.min(body_len as usize) + TAG_LEN),
        })
    }

    /// The bytes the file starts with, before the snapshot header.
    pub(super) fn seal_header(&self) -> &[u8; SEAL_HEADER_LEN] {
        &self.seal_header
    }

    /// Take `bytes` of metadata or data, and append every chunk they fill,
    /// sealed, to `out`. More than the header declared is an error.
    pub(super) fn push(&mut self, mut bytes: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
        if self.taken + bytes.len() as u64 > self.body_len {
            return Err(invalid(format!(
                "snapshot body is longer than the {} bytes declared",
                self.body_len
            )));
        }
        self.taken += bytes.len() as u64;
        while !bytes.is_empty() {
            let room = CHUNK_LEN - self.pending.len();
            let (now, rest) = bytes.split_at(room.min(bytes.len()));
            self.pending.extend_from_slice(now);
            bytes = rest;
            if self.pending.len() == CHUNK_LEN {
                self.seal_pending(out);
            }
        }
        Ok(())
    }

    /// Seal the last chunk into `out`. Fails unless the whole body was
    /// taken.
    pub(super) fn finish(&mut self, out: &mut Vec<u8>) -> io::Result<()> {
        if self.taken != self.body_len {
            return Err(invalid(format!(
                "snapshot body ended at {} of the {} bytes declared",
                self.taken, self.body_len
            )));
        }
        if self.next < self.chunks {
            self.seal_pending(out);
        }
        Ok(())
    }

    fn seal_pending(&mut self, out: &mut Vec<u8>) {
        let last = self.next + 1 == self.chunks;
        *self.aad.last_mut().expect("flag byte") = u8::from(last);
        self.key.seal(self.next, &self.aad, &mut self.pending);
        out.extend_from_slice(&self.pending);
        self.pending.clear();
        self.next += 1;
    }
}

/// The whole sealed file for a snapshot whose header is `header`: the seal
/// header, the snapshot header and its body in sealed chunks.
pub(super) fn seal(
    keyring: &OpenKeyring,
    header: &[u8; HEADER_LEN],
    parts: &[&[u8]],
) -> io::Result<Vec<u8>> {
    let mut sealer = Sealer::new(keyring, header)?;
    let len = file_len(sealer.body_len).expect("checked by the sealer");
    let mut out = Vec::with_capacity(len as usize);
    out.extend_from_slice(sealer.seal_header());
    out.extend_from_slice(header);
    for part in parts {
        sealer.push(part, &mut out)?;
    }
    sealer.finish(&mut out)?;
    Ok(out)
}

/// Opens a sealed snapshot's chunks in order.
pub(super) struct Opener {
    key: SnapshotKey,
    aad: Vec<u8>,
    chunks: u64,
    next: u64,
    remaining: u64,
}

impl Opener {
    /// An opener for the file whose seal header and snapshot header are
    /// `seal_header` and `header`, under `keys`. `what` names the file in
    /// errors.
    pub(super) fn new(
        keys: Option<&OpenKeyring>,
        seal_header: &[u8; SEAL_HEADER_LEN],
        header: &[u8; HEADER_LEN],
        what: &str,
    ) -> io::Result<Self> {
        if !is_sealed(seal_header) || seal_header[4..6] != FORMAT.to_be_bytes() {
            return Err(invalid(format!(
                "{what} is not a sealed snapshot this build reads"
            )));
        }
        let key_id = u32::from_be_bytes(seal_header[6..10].try_into().expect("4 bytes"));
        let keys = keys.ok_or_else(|| {
            invalid(format!(
                "{what} is sealed, and was read without its keyring"
            ))
        })?;
        let salt = SegmentSalt::from_bytes(seal_header[10..].try_into().expect("16 bytes"));
        let key = SnapshotKey::derive(keys, key_id, &salt).ok_or_else(|| {
            invalid(format!(
                "{what} is sealed under data key {key_id}, which its keyring lacks"
            ))
        })?;
        let body = sealed_body_len(header)
            .ok_or_else(|| invalid(format!("{what} declares a length past any file")))?;
        Ok(Self {
            key,
            aad: aad(seal_header, header),
            chunks: chunks(body),
            next: 0,
            remaining: body,
        })
    }

    /// The sealed length of the next chunk, or `None` once all are open.
    pub(super) fn next_len(&self) -> Option<usize> {
        (self.next < self.chunks).then(|| self.remaining.min(CHUNK_LEN as u64) as usize + TAG_LEN)
    }

    /// Open the next chunk, `sealed`, in place, leaving its plaintext.
    pub(super) fn open(&mut self, sealed: &mut Vec<u8>) -> io::Result<()> {
        let last = self.next + 1 == self.chunks;
        *self.aad.last_mut().expect("flag byte") = u8::from(last);
        let plain = self
            .key
            .open(self.next, &self.aad, sealed)
            .map_err(|err| invalid(format!("snapshot chunk {} does not open: {err}", self.next)))?
            .len();
        sealed.truncate(plain);
        self.remaining -= plain as u64;
        self.next += 1;
        Ok(())
    }
}

/// The plaintext of a whole sealed file, `bytes`: the snapshot header,
/// metadata and data, as a file kept in the clear holds them. Fails when
/// the file is cut or does not open.
pub(super) fn open(keys: Option<&OpenKeyring>, bytes: &[u8], what: &str) -> io::Result<Vec<u8>> {
    let damaged = || invalid(format!("{what} is cut short"));
    let seal_header: &[u8; SEAL_HEADER_LEN] = bytes
        .get(..SEAL_HEADER_LEN)
        .ok_or_else(damaged)?
        .try_into()
        .expect("sliced to length");
    let header: &[u8; HEADER_LEN] = bytes
        .get(SEAL_HEADER_LEN..SEAL_HEADER_LEN + HEADER_LEN)
        .ok_or_else(damaged)?
        .try_into()
        .expect("sliced to length");
    let body = sealed_body_len(header)
        .ok_or_else(|| invalid(format!("{what} declares a length past any file")))?;
    if Some(bytes.len() as u64) != file_len(body) {
        return Err(invalid(format!(
            "{what} is {} bytes, not what its header declares",
            bytes.len()
        )));
    }
    let mut opener = Opener::new(keys, seal_header, header, what)?;
    let mut out = Vec::with_capacity(HEADER_LEN + body as usize);
    out.extend_from_slice(header);
    let mut at = SEAL_HEADER_LEN + HEADER_LEN;
    let mut chunk = Vec::new();
    while let Some(len) = opener.next_len() {
        chunk.clear();
        chunk.extend_from_slice(&bytes[at..at + len]);
        opener.open(&mut chunk)?;
        out.extend_from_slice(&chunk);
        at += len;
    }
    Ok(out)
}

/// The sealed snapshot file read from `input`, `len` bytes long, opened
/// under `old` and written to `out` sealed again under `new`'s newest key
/// with a fresh salt, a chunk at a time, so only one chunk is held. `what`
/// names it in errors.
pub(super) fn reseal(
    old: &OpenKeyring,
    new: &OpenKeyring,
    input: &mut impl Read,
    len: u64,
    out: &mut impl io::Write,
    what: &str,
) -> io::Result<()> {
    let cut = |err: io::Error| {
        if err.kind() == io::ErrorKind::UnexpectedEof {
            invalid(format!("{what} is cut short"))
        } else {
            err
        }
    };
    let mut seal_header = [0u8; SEAL_HEADER_LEN];
    let mut header = [0u8; HEADER_LEN];
    input.read_exact(&mut seal_header).map_err(cut)?;
    input.read_exact(&mut header).map_err(cut)?;
    let body = sealed_body_len(&header)
        .ok_or_else(|| invalid(format!("{what} declares a length past any file")))?;
    if Some(len) != file_len(body) {
        return Err(invalid(format!(
            "{what} is {len} bytes, not what its header declares"
        )));
    }
    let mut opener = Opener::new(Some(old), &seal_header, &header, what)?;
    let mut sealer = Sealer::new(new, &header)?;
    out.write_all(sealer.seal_header())?;
    out.write_all(&header)?;
    let mut chunk = Vec::new();
    let mut sealed = Vec::new();
    while let Some(next) = opener.next_len() {
        chunk.resize(next, 0);
        input.read_exact(&mut chunk).map_err(cut)?;
        opener
            .open(&mut chunk)
            .map_err(|err| invalid(format!("{what}: {err}")))?;
        sealer.push(&chunk, &mut sealed)?;
        out.write_all(&sealed)?;
        sealed.clear();
    }
    sealer.finish(&mut sealed)?;
    out.write_all(&sealed)
}

/// A snapshot file's metadata and data read as plaintext, from just after
/// its header, whether it was sealed or kept in the clear. Blocking.
pub(super) struct Body {
    file: crate::fs::File,
    sealed: Option<Opened>,
}

struct Opened {
    opener: Opener,
    /// Plaintext opened and not yet read.
    buffer: Vec<u8>,
    at: usize,
}

impl Body {
    /// `file` positioned just after the snapshot header, opened by `opener`
    /// when it is sealed.
    pub(super) fn new(file: crate::fs::File, opener: Option<Opener>) -> Self {
        Self {
            file,
            sealed: opener.map(|opener| Opened {
                opener,
                buffer: Vec::new(),
                at: 0,
            }),
        }
    }

    /// The next `len` bytes of plaintext.
    pub(super) fn read(&mut self, len: usize) -> io::Result<Vec<u8>> {
        let mut out = vec![0u8; len];
        let Some(sealed) = &mut self.sealed else {
            self.file.read_exact(&mut out)?;
            return Ok(out);
        };
        let mut filled = 0;
        while filled < len {
            if sealed.at == sealed.buffer.len() {
                let next = sealed
                    .opener
                    .next_len()
                    .ok_or_else(|| invalid("a sealed snapshot ended early".to_string()))?;
                sealed.buffer.resize(next, 0);
                self.file.read_exact(&mut sealed.buffer)?;
                sealed.opener.open(&mut sealed.buffer)?;
                sealed.at = 0;
            }
            let take = (len - filled).min(sealed.buffer.len() - sealed.at);
            out[filled..filled + take].copy_from_slice(&sealed.buffer[sealed.at..sealed.at + take]);
            filled += take;
            sealed.at += take;
        }
        Ok(out)
    }

    /// Check that every chunk was opened: a sealed file's last chunk may
    /// hold nothing, and only opening it shows it was not cut.
    pub(super) fn finish(&mut self) -> io::Result<()> {
        let Some(sealed) = &mut self.sealed else {
            return Ok(());
        };
        if sealed.at != sealed.buffer.len() {
            return Err(invalid(
                "a sealed snapshot holds more than declared".to_string(),
            ));
        }
        if let Some(next) = sealed.opener.next_len() {
            sealed.buffer.resize(next, 0);
            self.file.read_exact(&mut sealed.buffer)?;
            sealed.opener.open(&mut sealed.buffer)?;
            if !sealed.buffer.is_empty() || sealed.opener.next_len().is_some() {
                return Err(invalid(
                    "a sealed snapshot holds more than declared".to_string(),
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

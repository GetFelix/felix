//! A snapshot on its way in from a peer, and the stored one on its way out.

use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;

use super::sealed::{self, Body, Opener, SEAL_HEADER_LEN, Sealer};
use super::{
    FILE_NAME, HEADER_LEN, RECEIVE_NAME, Shared, SnapshotId, StoredSnapshot, decode_header,
    decode_owned, header_without_crc,
};
use crate::disk_log::crash_point;
use crate::encryption::OpenKeyring;
use crate::raft_log::invalid;

/// A snapshot being received into `raft-snapshot.recv`.
///
/// Written in the stored file's format, sealed under this member's keyring
/// when the store has one, so committing it is a rename. The
/// file is deleted when this is dropped without [`Self::commit`], and the
/// receive slot is let go of only after that. A blocking call that works on
/// the file by its name (the create, the rename) holds the slot itself, so
/// a future dropped mid-call cannot free the name for the next receive
/// while the call still runs.
pub struct StagedSnapshot {
    shared: Arc<Shared>,
    file: Option<crate::fs::File>,
    /// Seals the body as it is written, when the store has a keyring.
    /// Boxed, so a receive in the clear stays small.
    sealer: Option<Box<Sealer>>,
    last: Option<SnapshotId>,
    header: [u8; HEADER_LEN],
    data_len: u64,
    written: u64,
    crc: crc32fast::Hasher,
    finished: bool,
    /// Set once the file was read back whole and its crc matched.
    verified: bool,
    /// The file has been handed to a commit, which deletes it if it does
    /// not rename it.
    handed_off: bool,
    reading: Option<StoredReader>,
    closing: tokio::sync::watch::Receiver<bool>,
    slot: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl std::fmt::Debug for StagedSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StagedSnapshot")
            .field("last", &self.last)
            .field("data_len", &self.data_len)
            .field("written", &self.written)
            .finish()
    }
}

impl StagedSnapshot {
    pub(super) async fn begin(
        shared: Arc<Shared>,
        last: Option<SnapshotId>,
        meta: Bytes,
        data_len: u64,
    ) -> io::Result<Self> {
        let slot = Arc::clone(&shared.receiving)
            .try_acquire_owned()
            .map_err(|_| busy(&shared.dir))?;
        if shared.closed.load(Ordering::Acquire) {
            return Err(closed(&shared.dir));
        }
        let header = header_without_crc(last, meta.len(), data_len)?;
        let mut crc = crc32fast::Hasher::new();
        crc.update(&header[0..36]);
        crc.update(&meta);
        // The file's first bytes: the seal header when sealed, then the
        // snapshot header and the metadata, sealed or not.
        // Held until the file's first bytes, which name the key, are
        // written: a held key is never pruned (see `SegmentKeys`).
        let held = shared.keyring();
        let mut sealer = match &held {
            Some(keys) => Some(Box::new(Sealer::new(keys, &header)?)),
            None => None,
        };
        let mut start = Vec::with_capacity(SEAL_HEADER_LEN + HEADER_LEN + meta.len());
        match &mut sealer {
            Some(sealer) => {
                start.extend_from_slice(sealer.seal_header());
                start.extend_from_slice(&header);
                sealer.push(&meta, &mut start)?;
            }
            None => {
                start.extend_from_slice(&header);
                start.extend_from_slice(&meta);
            }
        }
        let gated = Arc::clone(&shared);
        let (file, slot) = felix_common::blocking::spawn(move || {
            gated.pass_gate();
            let dir = &gated.dir;
            let created = (|| {
                crash_point::reached(dir)?;
                // Read too: the install reads the snapshot back through it.
                let mut file = crate::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(dir.join(RECEIVE_NAME))?;
                file.write_all(&start)?;
                drop(held);
                Ok::<_, io::Error>(file)
            })();
            if created.is_err() {
                let _ = crate::fs::remove_file(dir.join(RECEIVE_NAME));
            }
            (created, slot)
        })
        .await
        .map_err(io::Error::other)?;
        let file = file?;
        let closing = shared.closing.subscribe();
        Ok(Self {
            shared,
            file: Some(file),
            sealer,
            last,
            header,
            data_len,
            written: 0,
            crc,
            finished: false,
            verified: false,
            handed_off: false,
            reading: None,
            closing,
            slot: Some(slot),
        })
    }

    /// The last entry the snapshot covers.
    pub fn last(&self) -> Option<SnapshotId> {
        self.last
    }

    /// The data length the sender declared.
    pub fn data_len(&self) -> u64 {
        self.data_len
    }

    /// The data bytes written so far.
    pub fn written(&self) -> u64 {
        self.written
    }

    /// Resolves once the store is closing: a receive waiting on its sender
    /// stops and drops this. Owns what it waits on, so it can be awaited
    /// while this is being written.
    pub fn closing(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let mut closing = self.closing.clone();
        async move {
            let _ = closing.wait_for(|closing| *closing).await;
        }
    }

    /// Append `chunk` to the data. More than the declared length is an
    /// error.
    pub async fn write(&mut self, chunk: Bytes) -> io::Result<()> {
        if self.finished {
            return Err(invalid("snapshot data after its end".to_string()));
        }
        if self.written.saturating_add(chunk.len() as u64) > self.data_len {
            return Err(invalid(format!(
                "snapshot data is longer than the {} bytes declared",
                self.data_len
            )));
        }
        if *self.closing.borrow() {
            return Err(closed(&self.shared.dir));
        }
        self.crc.update(&chunk);
        self.written += chunk.len() as u64;
        let mut file = self.file.take().ok_or_else(broken)?;
        let mut sealer = self.sealer.take();
        let (file, sealer, wrote) = felix_common::blocking::spawn(move || {
            let wrote = match &mut sealer {
                Some(sealer) => {
                    let mut out = Vec::with_capacity(chunk.len() + sealed::CHUNK_LEN);
                    sealer
                        .push(&chunk, &mut out)
                        .and_then(|()| file.write_all(&out))
                }
                None => file.write_all(&chunk),
            };
            (file, sealer, wrote)
        })
        .await
        .map_err(io::Error::other)?;
        self.file = Some(file);
        self.sealer = sealer;
        wrote
    }

    /// The data is all here: write the header's crc and make the file
    /// durable. Fails when less than the declared length arrived.
    pub async fn finish(&mut self) -> io::Result<()> {
        if self.written != self.data_len {
            return Err(invalid(format!(
                "snapshot data ended at {} of the {} bytes declared",
                self.written, self.data_len
            )));
        }
        let crc = self.crc.clone().finalize();
        self.header[36..40].copy_from_slice(&crc.to_be_bytes());
        let mut file = self.file.take().ok_or_else(broken)?;
        let dir = self.shared.dir.clone();
        let mut sealer = self.sealer.take();
        // Where the crc sits: after the seal header when sealed.
        let crc_at = 36 + if sealer.is_some() { SEAL_HEADER_LEN } else { 0 };
        let (file, done) = felix_common::blocking::spawn(move || {
            let done = (|| {
                crash_point::reached(&dir)?;
                if let Some(sealer) = &mut sealer {
                    let mut last = Vec::new();
                    sealer.finish(&mut last)?;
                    file.write_all(&last)?;
                }
                file.seek(SeekFrom::Start(crc_at as u64))?;
                file.write_all(&crc.to_be_bytes())?;
                crate::io::sync_all(&file)
            })();
            (file, done)
        })
        .await
        .map_err(io::Error::other)?;
        self.file = Some(file);
        done?;
        self.finished = true;
        Ok(())
    }

    /// The whole snapshot, read back from the file and checked against its
    /// crc, in memory. A group that cannot hold its state whole reads it
    /// with [`Self::next_chunk`] instead.
    pub async fn read(&mut self) -> io::Result<StoredSnapshot> {
        if !self.finished {
            return Err(invalid("snapshot read before it was finished".to_string()));
        }
        let mut file = self.file.take().ok_or_else(broken)?;
        let (file, bytes) = felix_common::blocking::spawn(move || {
            let read = (|| {
                file.seek(SeekFrom::Start(0))?;
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes)?;
                Ok::<_, io::Error>(bytes)
            })();
            (file, read)
        })
        .await
        .map_err(io::Error::other)?;
        self.file = Some(file);
        let mut bytes = bytes?;
        if sealed::is_sealed(&bytes) {
            bytes = sealed::open(
                self.shared.keyring().as_deref(),
                &bytes,
                "a received snapshot",
            )?;
        }
        let snapshot = decode_owned(Bytes::from(bytes))
            .ok_or_else(|| invalid("a received snapshot does not decode".to_string()))?;
        self.verified = true;
        Ok(snapshot)
    }

    /// The next piece of the data, read back from the file, at most `max`
    /// bytes, or `None` at its end. The end is reported only once the
    /// file's crc matched, which is what lets [`Self::commit`] go ahead.
    pub async fn next_chunk(&mut self, max: usize) -> io::Result<Option<Bytes>> {
        if !self.finished {
            return Err(invalid("snapshot read before it was finished".to_string()));
        }
        if self.reading.is_none() {
            let path = self.shared.dir.join(RECEIVE_NAME);
            let shared = Arc::clone(&self.shared);
            let reader = felix_common::blocking::spawn(move || {
                StoredReader::open_path(&path, shared.keyring().as_deref())
            })
            .await
            .map_err(io::Error::other)??;
            self.reading = Some(reader.ok_or_else(broken)?);
        }
        let reader = self.reading.as_mut().expect("opened above");
        let chunk = reader.next_chunk(max).await?;
        if chunk.is_none() {
            self.verified = true;
        }
        Ok(chunk)
    }

    /// Make this the stored snapshot. Returns false, and deletes the file,
    /// when the stored one covers a later entry: a snapshot never goes
    /// back. Fails once the store is closed, and fails unless the file was
    /// read back whole and checked ([`Self::read`] or [`Self::next_chunk`]
    /// to its end): only a verified file may replace the stored one.
    pub async fn commit(mut self) -> io::Result<bool> {
        if !self.verified {
            return Err(invalid(
                "snapshot committed before it was read back and checked".to_string(),
            ));
        }
        // Closed first, so the rename never replaces a file under an open
        // descriptor on Windows.
        drop(self.file.take());
        drop(self.reading.take());
        let shared = Arc::clone(&self.shared);
        let last = self.last;
        // Where the data starts in the file, and how much of it a
        // `SnapshotEnd` is shown.
        let meta_len = u32::from_be_bytes(self.header[24..28].try_into().expect("4 bytes"));
        let prefix_len = self.data_len.min(super::SNAPSHOT_END_PREFIX as u64) as usize;
        let slot = self.slot.take();
        // From here the closure owns the file and the slot: dropped while it
        // runs, this neither deletes the file under the rename nor lets the
        // next receive create one the rename would move into place.
        self.handed_off = true;
        felix_common::blocking::spawn(move || {
            let _slot = slot;
            shared.pass_gate();
            let renamed = (|| {
                let mut stored = shared.stored.lock();
                if shared.closed.load(Ordering::Acquire) {
                    return Err(closed(&shared.dir));
                }
                let index = |last: Option<SnapshotId>| last.map(|last| last.index);
                if stored.is_some_and(|stored| index(stored) > index(last)) {
                    return Ok(false);
                }
                let step = || crash_point::reached(&shared.dir);
                step()?;
                let prefix = match shared.ends {
                    Some(_) => data_prefix(
                        &shared.dir.join(RECEIVE_NAME),
                        shared.keyring().as_deref(),
                        meta_len as usize,
                        prefix_len,
                    )?,
                    None => Vec::new(),
                };
                crate::fs::rename(shared.dir.join(RECEIVE_NAME), shared.dir.join(FILE_NAME))?;
                step()?;
                crate::io::sync_dir(&shared.dir)?;
                *stored = Some(last);
                *shared.covered.lock() = shared.covering(last, &prefix);
                Ok(true)
            })();
            if !matches!(renamed, Ok(true)) {
                // Best effort: a file left here is deleted by the next open.
                let _ = crate::fs::remove_file(shared.dir.join(RECEIVE_NAME));
            }
            renamed
        })
        .await
        .map_err(io::Error::other)?
    }
}

impl Drop for StagedSnapshot {
    fn drop(&mut self) {
        if self.handed_off {
            return;
        }
        drop(self.file.take());
        drop(self.reading.take());
        // Best effort: a file left here is deleted by the next open.
        let _ = crate::fs::remove_file(self.shared.dir.join(RECEIVE_NAME));
    }
}

/// The stored snapshot's file, read in pieces for a sender. Holds the
/// descriptor it opened, so a later install does not change what it reads.
pub struct StoredReader {
    body: Option<Body>,
    last: Option<SnapshotId>,
    meta: Bytes,
    data_len: u64,
    remaining: u64,
    crc: crc32fast::Hasher,
    expected: u32,
}

impl std::fmt::Debug for StoredReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoredReader")
            .field("last", &self.last)
            .field("data_len", &self.data_len)
            .field("remaining", &self.remaining)
            .finish()
    }
}

impl StoredReader {
    pub(super) async fn open(shared: Arc<Shared>) -> io::Result<Option<Self>> {
        felix_common::blocking::spawn(move || {
            let _stored = shared.stored.lock();
            Self::open_path(&shared.dir.join(FILE_NAME), shared.keyring().as_deref())
        })
        .await
        .map_err(io::Error::other)?
    }

    /// A reader over the snapshot file at `path`, or `None` when there is
    /// none, opened under `keys` when it is sealed. Blocking.
    fn open_path(path: &Path, keys: Option<&OpenKeyring>) -> io::Result<Option<Self>> {
        let file = match crate::fs::File::open(path) {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err),
        };
        let (header, mut body) = open_body(file, path, keys)?;
        let decoded = decode_header(&header).expect("checked by open_body");
        let meta = body.read(decoded.meta_len)?;
        let mut crc = crc32fast::Hasher::new();
        crc.update(&header[0..36]);
        crc.update(&meta);
        Ok(Some(Self {
            body: Some(body),
            last: decoded.last,
            meta: Bytes::from(meta),
            data_len: decoded.data_len,
            remaining: decoded.data_len,
            crc,
            expected: decoded.crc,
        }))
    }

    /// The last entry the snapshot covers.
    pub fn last(&self) -> Option<SnapshotId> {
        self.last
    }

    /// The caller's metadata kept with the snapshot.
    pub fn meta(&self) -> &Bytes {
        &self.meta
    }

    /// The data's length.
    pub fn data_len(&self) -> u64 {
        self.data_len
    }

    /// The next piece of the data, at most `max` bytes, or `None` at its
    /// end. The end is reported only once the file's crc matched, so a
    /// damaged file fails the send instead of reaching a peer.
    pub async fn next_chunk(&mut self, max: usize) -> io::Result<Option<Bytes>> {
        if self.remaining == 0 {
            if let Some(body) = &mut self.body {
                body.finish()?;
            }
            if self.crc.clone().finalize() != self.expected {
                return Err(invalid(
                    "the stored snapshot's crc does not match".to_string(),
                ));
            }
            return Ok(None);
        }
        let len = usize::try_from(self.remaining)
            .unwrap_or(usize::MAX)
            .min(max.max(1));
        let mut body = self.body.take().ok_or_else(broken)?;
        let (body, read) = felix_common::blocking::spawn(move || {
            let read = body.read(len);
            (body, read)
        })
        .await
        .map_err(io::Error::other)?;
        self.body = Some(body);
        let chunk = read?;
        self.crc.update(&chunk);
        self.remaining -= chunk.len() as u64;
        Ok(Some(Bytes::from(chunk)))
    }
}

/// Delete the receive file a crash left. It is never read.
pub(super) fn remove_leftover(dir: &Path) -> io::Result<()> {
    match crate::fs::remove_file(dir.join(RECEIVE_NAME)) {
        Err(err) if err.kind() != io::ErrorKind::NotFound => Err(err),
        _ => Ok(()),
    }
}

fn busy(dir: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::WouldBlock,
        format!("a snapshot is already being received in {}", dir.display()),
    )
}

fn closed(dir: &Path) -> io::Error {
    io::Error::other(crate::StorageError::Closed(dir.display().to_string()))
}

/// A blocking call that panicked took the file with it.
fn broken() -> io::Error {
    io::Error::other("the snapshot file was lost to a failed write")
}

/// The first `len` bytes of the data in the snapshot file at `path`, whose
/// metadata is `meta_len` bytes: the head of a received snapshot's data.
fn data_prefix(
    path: &Path,
    keys: Option<&OpenKeyring>,
    meta_len: usize,
    len: usize,
) -> io::Result<Vec<u8>> {
    let file = crate::fs::File::open(path)?;
    let (_, mut body) = open_body(file, path, keys)?;
    body.read(meta_len)?;
    body.read(len)
}

/// The snapshot header of the file at `path`, open as `file`, and a reader
/// over its body, after checking the file is as long as the header says.
/// A sealed file opens under `keys`.
fn open_body(
    mut file: crate::fs::File,
    path: &Path,
    keys: Option<&OpenKeyring>,
) -> io::Result<([u8; HEADER_LEN], Body)> {
    let damaged = || invalid(format!("{} does not decode", path.display()));
    let mut magic = [0u8; 4];
    file.read_exact(&mut magic).map_err(|_| damaged())?;
    let mut header = [0u8; HEADER_LEN];
    let opener = if sealed::is_sealed(&magic) {
        let mut seal_header = [0u8; SEAL_HEADER_LEN];
        seal_header[..4].copy_from_slice(&magic);
        file.read_exact(&mut seal_header[4..])
            .map_err(|_| damaged())?;
        file.read_exact(&mut header).map_err(|_| damaged())?;
        let what = path.display().to_string();
        Some(Opener::new(keys, &seal_header, &header, &what)?)
    } else {
        header[..4].copy_from_slice(&magic);
        file.read_exact(&mut header[4..]).map_err(|_| damaged())?;
        None
    };
    let decoded = decode_header(&header).ok_or_else(damaged)?;
    // A damaged header can declare any length, so the sums are checked.
    let body = (decoded.meta_len as u64)
        .checked_add(decoded.data_len)
        .ok_or_else(damaged)?;
    let expected = match opener {
        Some(_) => sealed::file_len(body),
        None => (HEADER_LEN as u64).checked_add(body),
    }
    .ok_or_else(damaged)?;
    if file.metadata()?.len() != expected {
        return Err(damaged());
    }
    Ok((header, Body::new(file, opener)))
}

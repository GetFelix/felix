//! The offload manifest: which sealed segments have a verified copy in the
//! object store.
//!
//! Unlike an index it is not derived. Once a segment's local file is gone this
//! is the only record that its records still exist, so a manifest that is
//! present but does not decode fails the open instead of reading as empty.
//! It is rewritten whole (temporary, fsync, rename, directory fsync) so a
//! crash leaves the old manifest or the new one and never a mix.
//!
//! Version 2 adds, per entry, the tenant key the shard's keyring was wrapped
//! to when the segment was uploaded. Version 1 still loads, its entries
//! naming no key. A broker that only knows version 1 refuses a version 2
//! file at open instead of reading it wrongly.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use felix_keys::KeyId;

use crate::io::sync_dir;
use crate::log::{Offset, SegmentDescriptor, SegmentId};
use crate::{Result, StorageError};

/// `"FLOF"`.
const MAGIC: u32 = 0x464C_4F46;
const VERSION: u16 = 2;
/// The first version, whose entries carry no tenant key.
const VERSION_WITHOUT_KEYS: u16 = 1;
/// magic(4) + version(2) + reserved(2) + count(4)
const HEADER_LEN: usize = 12;
/// id, base, last, size, oldest and newest timestamp (8 each), checksum(4),
/// key length(2), then the key and, from version 2, the tenant key tag(1)
/// and, for tag 1, the key id(16).
const ENTRY_FIXED_LEN: usize = 6 * 8 + 4 + 2;
const CRC_LEN: usize = 4;
/// The tag(1) and key id(16) closing a version 2 entry, at most.
const TENANT_KEY_FIELD_LEN: usize = 17;
const TAG_UNKNOWN: u8 = 2;
const TAG_NO_TENANT_KEY: u8 = 0;
const TAG_TENANT_KEY: u8 = 1;
pub(crate) const FILE_NAME: &str = "offload.manifest";
/// The copies being deleted from the store, in the manifest's format. Written
/// before they leave the manifest and removed once their objects are gone, so
/// the tenant key census still counts them in between.
pub(crate) const REMOVING_FILE_NAME: &str = "offload.removing";

/// The tenant key a keyring was wrapped to when a segment was uploaded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UploadedUnder {
    /// Recorded before manifests carried the key, so it is not known.
    Unknown,
    /// The shard has no tenant key, so no version can retire under it.
    NoTenantKey,
    Tenant(KeyId),
}

/// The tenant key versions a shard's offloaded segments name.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct OffloadedKeys {
    /// Every version some entry names.
    pub(crate) versions: HashSet<KeyId>,
    /// Some entry names no version, so the shard's tenant cannot be cleared
    /// to retire any key.
    pub(crate) unsure: bool,
}

/// One segment with a verified copy in the object store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ManifestEntry {
    pub(crate) segment_id: SegmentId,
    pub(crate) base_offset: Offset,
    pub(crate) last_offset: Offset,
    /// Length of the object, which is the segment's valid bytes.
    pub(crate) size_bytes: u64,
    /// CRC-32 of the object's bytes.
    pub(crate) checksum: u32,
    pub(crate) oldest_timestamp_micros: u64,
    pub(crate) newest_timestamp_micros: u64,
    pub(crate) key: String,
    pub(crate) uploaded_under: UploadedUnder,
}

impl ManifestEntry {
    /// Whether this entry is a copy of the local segment `descriptor`.
    pub(crate) fn describes(&self, descriptor: &SegmentDescriptor) -> bool {
        self.segment_id == descriptor.id
            && self.base_offset == descriptor.base_offset
            && self.last_offset == descriptor.last_offset
            && self.size_bytes == descriptor.size_bytes
    }
}

/// A shard's offloaded segments, ordered by base offset and never
/// overlapping. Gaps are allowed: a segment retention deleted while offload was
/// off was never copied.
#[derive(Debug, Clone, Default)]
pub(crate) struct Manifest {
    entries: Vec<ManifestEntry>,
    /// Written as version 2 even with no tenant key named: set for a shard
    /// that was plaintext and got a keyring, whose entries are then explicit.
    keyed: bool,
}

/// Equal when the entries are: the file's version does not change what it says.
impl PartialEq for Manifest {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries
    }
}

impl Eq for Manifest {}

impl Manifest {
    pub(crate) fn entries(&self) -> &[ManifestEntry] {
        &self.entries
    }

    /// The tenant key versions the entries name, for the key census.
    pub(crate) fn tenant_keys(&self) -> OffloadedKeys {
        let mut keys = OffloadedKeys::default();
        for entry in &self.entries {
            match entry.uploaded_under {
                UploadedUnder::Unknown => keys.unsure = true,
                UploadedUnder::NoTenantKey => {}
                UploadedUnder::Tenant(id) => {
                    keys.versions.insert(id);
                }
            }
        }
        keys
    }

    /// Whether `descriptor` has a recorded copy.
    pub(crate) fn records(&self, descriptor: &SegmentDescriptor) -> bool {
        self.entries.iter().any(|entry| entry.describes(descriptor))
    }

    /// Whether some entry overlaps `[base, last]`.
    pub(crate) fn overlaps(&self, base: Offset, last: Offset) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.base_offset <= last && base <= entry.last_offset)
    }

    /// Whether entries cover every offset in `[from, to)` with no gap.
    pub(crate) fn covers(&self, from: Offset, to: Offset) -> bool {
        let mut next = from;
        for entry in &self.entries {
            if next >= to {
                break;
            }
            if entry.last_offset < next {
                continue;
            }
            if entry.base_offset > next {
                return false;
            }
            next = entry.last_offset + 1;
        }
        next >= to
    }

    /// Add `entry`, keeping the order. Refuses one that overlaps an entry
    /// already here: two copies claiming the same offsets cannot both be right.
    pub(crate) fn insert(&mut self, entry: ManifestEntry) -> Result<()> {
        if self.overlaps(entry.base_offset, entry.last_offset) {
            return Err(StorageError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "offload manifest already covers part of offsets {}..={}",
                    entry.base_offset, entry.last_offset
                ),
            )));
        }
        let at = self
            .entries
            .partition_point(|existing| existing.base_offset < entry.base_offset);
        self.entries.insert(at, entry);
        Ok(())
    }

    /// Drop every entry holding an offset at or after `offset`, returning
    /// whether any went. For a truncation: those copies hold records the log
    /// no longer has, and new records will take their offsets.
    pub(crate) fn forget_from(&mut self, offset: Offset) -> bool {
        let before = self.entries.len();
        self.entries.retain(|entry| entry.last_offset < offset);
        self.entries.len() != before
    }

    /// The entries of `of`, for [`REMOVING_FILE_NAME`]. Always version 2, so
    /// what each one says about its tenant key does not depend on whether the
    /// shard has a keyring by the time the file is read.
    pub(super) fn removing(of: Vec<ManifestEntry>) -> Self {
        Self {
            entries: of,
            keyed: true,
        }
    }

    /// Whether some entry's copy is at `key`.
    pub(super) fn names(&self, key: &str) -> bool {
        self.entries.iter().any(|entry| entry.key == key)
    }

    /// Drop the entries `removing` holds.
    pub(super) fn forget_all_of(&mut self, removing: &Manifest) {
        self.entries.retain(|entry| !removing.names(&entry.key));
    }

    /// Drop every entry. For a reset, which discards the whole history.
    pub(crate) fn clear(&mut self) -> bool {
        let had = !self.entries.is_empty();
        self.entries.clear();
        had
    }

    /// Version 2 only once an entry names a tenant key, which needs encrypted
    /// storage. Until then the bytes are version 1, so a broker that predates
    /// version 2 can still open a shard whose offload never met a key.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let keyed = self.keyed
            || self
                .entries
                .iter()
                .any(|entry| matches!(entry.uploaded_under, UploadedUnder::Tenant(_)));
        if !keyed {
            return self.encode_v1();
        }
        let mut out = Vec::with_capacity(
            HEADER_LEN
                + self
                    .entries
                    .iter()
                    .map(|entry| ENTRY_FIXED_LEN + entry.key.len() + TENANT_KEY_FIELD_LEN)
                    .sum::<usize>()
                + CRC_LEN,
        );
        out.extend_from_slice(&MAGIC.to_be_bytes());
        out.extend_from_slice(&VERSION.to_be_bytes());
        out.extend_from_slice(&[0, 0]);
        out.extend_from_slice(&(self.entries.len() as u32).to_be_bytes());
        for entry in &self.entries {
            for value in [
                entry.segment_id,
                entry.base_offset,
                entry.last_offset,
                entry.size_bytes,
                entry.oldest_timestamp_micros,
                entry.newest_timestamp_micros,
            ] {
                out.extend_from_slice(&value.to_be_bytes());
            }
            out.extend_from_slice(&entry.checksum.to_be_bytes());
            out.extend_from_slice(&(entry.key.len() as u16).to_be_bytes());
            out.extend_from_slice(entry.key.as_bytes());
            match entry.uploaded_under {
                // A v1 entry carried into a v2 file stays unknown. Writing it
                // as "no tenant key" would say a retire is safe when nothing
                // does.
                UploadedUnder::Unknown => out.push(TAG_UNKNOWN),
                UploadedUnder::NoTenantKey => out.push(TAG_NO_TENANT_KEY),
                UploadedUnder::Tenant(id) => {
                    out.push(TAG_TENANT_KEY);
                    out.extend_from_slice(id.as_bytes());
                }
            }
        }
        let crc = crate::segment::format::crc32(&[&out]);
        out.extend_from_slice(&crc.to_be_bytes());
        out
    }

    /// Version 1, which has no tenant key per entry.
    pub(crate) fn encode_v1(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&MAGIC.to_be_bytes());
        out.extend_from_slice(&VERSION_WITHOUT_KEYS.to_be_bytes());
        out.extend_from_slice(&[0, 0]);
        out.extend_from_slice(&(self.entries.len() as u32).to_be_bytes());
        for entry in &self.entries {
            for value in [
                entry.segment_id,
                entry.base_offset,
                entry.last_offset,
                entry.size_bytes,
                entry.oldest_timestamp_micros,
                entry.newest_timestamp_micros,
            ] {
                out.extend_from_slice(&value.to_be_bytes());
            }
            out.extend_from_slice(&entry.checksum.to_be_bytes());
            out.extend_from_slice(&(entry.key.len() as u16).to_be_bytes());
            out.extend_from_slice(entry.key.as_bytes());
        }
        let crc = crate::segment::format::crc32(&[&out]);
        out.extend_from_slice(&crc.to_be_bytes());
        out
    }

    #[cfg(test)]
    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        Self::decode_as(bytes, UploadedUnder::Unknown)
    }

    /// Decode, reading a version 1 entry's tenant key as `v1_entries`.
    pub(crate) fn decode_as(bytes: &[u8], v1_entries: UploadedUnder) -> Option<Self> {
        if bytes.len() < HEADER_LEN + CRC_LEN {
            return None;
        }
        let (body, crc) = bytes.split_at(bytes.len() - CRC_LEN);
        if crate::segment::format::crc32(&[body]) != u32::from_be_bytes(crc.try_into().ok()?) {
            return None;
        }
        let mut reader = Reader { bytes: body };
        if reader.u32()? != MAGIC {
            return None;
        }
        let version = reader.u16()?;
        if version != VERSION && version != VERSION_WITHOUT_KEYS {
            return None;
        }
        reader.take(2)?;
        let count = reader.u32()? as usize;
        let mut manifest = Manifest::default();
        for _ in 0..count {
            let segment_id = reader.u64()?;
            let base_offset = reader.u64()?;
            let last_offset = reader.u64()?;
            let size_bytes = reader.u64()?;
            let oldest_timestamp_micros = reader.u64()?;
            let newest_timestamp_micros = reader.u64()?;
            let checksum = reader.u32()?;
            let key_len = reader.u16()? as usize;
            let key = String::from_utf8(reader.take(key_len)?.to_vec()).ok()?;
            let uploaded_under = if version == VERSION_WITHOUT_KEYS {
                v1_entries
            } else {
                match reader.take(1)?[0] {
                    TAG_UNKNOWN => UploadedUnder::Unknown,
                    TAG_NO_TENANT_KEY => UploadedUnder::NoTenantKey,
                    TAG_TENANT_KEY => {
                        UploadedUnder::Tenant(KeyId::from_bytes(reader.take(16)?.try_into().ok()?))
                    }
                    _ => return None,
                }
            };
            if last_offset < base_offset {
                return None;
            }
            manifest
                .insert(ManifestEntry {
                    segment_id,
                    base_offset,
                    last_offset,
                    size_bytes,
                    checksum,
                    oldest_timestamp_micros,
                    newest_timestamp_micros,
                    key,
                    uploaded_under,
                })
                .ok()?;
        }
        manifest.keyed = version == VERSION;
        reader.bytes.is_empty().then_some(manifest)
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        if self.bytes.len() < len {
            return None;
        }
        let (head, rest) = self.bytes.split_at(len);
        self.bytes = rest;
        Some(head)
    }

    fn u16(&mut self) -> Option<u16> {
        Some(u16::from_be_bytes(self.take(2)?.try_into().ok()?))
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_be_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_be_bytes(self.take(8)?.try_into().ok()?))
    }
}

/// Read a shard's manifest. Absent reads as empty: nothing was offloaded.
pub(crate) fn load(dir: &Path) -> Result<Manifest> {
    load_as(dir, UploadedUnder::Unknown)
}

/// [`load`] for a shard that does or does not have a keyring. A version 1
/// entry of a shard that has one reads as unknown, unless
/// [`tag_plaintext_entries`] rewrote it when the keyring was made.
pub(crate) fn load_for(dir: &Path, has_keyring: bool) -> Result<Manifest> {
    load_as(
        dir,
        if has_keyring {
            UploadedUnder::Unknown
        } else {
            UploadedUnder::NoTenantKey
        },
    )
}

/// Rewrite a version 1 manifest as version 2 with every entry tagged "no
/// tenant key", for a plaintext shard about to get its keyring. Run before
/// the keyring is stored so no open can see the keyring and still guess.
/// Only reached once encrypted storage is finalized, which rules out a
/// rollback to a build that reads only version 1. Does nothing for a
/// manifest that is absent, empty or already version 2.
pub(crate) fn tag_plaintext_entries(dir: &Path) -> Result<()> {
    let mut manifest = load_as(dir, UploadedUnder::NoTenantKey)?;
    if manifest.entries.is_empty() || manifest.keyed {
        return Ok(());
    }
    manifest.keyed = true;
    store(dir, &manifest)
}

/// [`load`], reading version 1 entries as `v1_entries`. A shard with no
/// keyring never sealed under a tenant key, so its old entries name none.
pub(crate) fn load_as(dir: &Path, v1_entries: UploadedUnder) -> Result<Manifest> {
    let path = path_in(dir);
    match crate::fs::read(&path) {
        Ok(bytes) => Manifest::decode_as(&bytes, v1_entries).ok_or_else(|| {
            StorageError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "{} does not decode; it is the only record of which segments \
                     exist only in the object store and cannot be rebuilt",
                    path.display()
                ),
            ))
        }),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(Manifest::default()),
        Err(err) => Err(StorageError::Io(err)),
    }
}

/// Write a shard's manifest durably. Returns once the new manifest and its
/// directory entry are flushed, which is what makes an unlink after it safe.
pub(crate) fn store(dir: &Path, manifest: &Manifest) -> Result<()> {
    store_at(dir, &path_in(dir), manifest)
}

/// The copies being deleted from the store, or `None` when none are.
pub(crate) fn load_removing(dir: &Path) -> Result<Option<Manifest>> {
    let path = dir.join(REMOVING_FILE_NAME);
    match crate::fs::read(&path) {
        Ok(bytes) => Manifest::decode_as(&bytes, UploadedUnder::Unknown)
            .map(Some)
            .ok_or_else(|| {
                StorageError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "{} does not decode; it names offloaded copies that were being deleted",
                        path.display()
                    ),
                ))
            }),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(StorageError::Io(err)),
    }
}

/// Write [`REMOVING_FILE_NAME`], durably. Called holding the manifest lock,
/// since it shares the manifest's temporary.
pub(super) fn store_removing(dir: &Path, removing: &Manifest) -> Result<()> {
    store_at(dir, &dir.join(REMOVING_FILE_NAME), removing)
}

fn store_at(dir: &Path, path: &Path, manifest: &Manifest) -> Result<()> {
    let temporary = path.with_extension("tmp");
    {
        let file = crate::fs::File::create(&temporary).map_err(StorageError::Io)?;
        crate::io::write_all(&file, &manifest.encode()).map_err(StorageError::Io)?;
        crate::io::sync_all(&file).map_err(StorageError::Io)?;
    }
    crate::fs::rename(&temporary, path).map_err(StorageError::Io)?;
    sync_dir(dir).map_err(StorageError::Io)?;
    Ok(())
}

pub(crate) fn path_in(dir: &Path) -> PathBuf {
    dir.join(FILE_NAME)
}

#[cfg(test)]
mod tests;

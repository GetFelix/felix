//! A stream shard's snapshot data: what a member that holds no record or
//! entry below the snapshot cannot read from its log. That is the producers
//! it must refuse by name ([`ForgottenProducers`]) and the consumer-group
//! table folded up to the snapshot's last entry ([`GroupTable`]).
//!
//! ```text
//! (empty)                     nothing carried
//! ForgottenProducers::encode  forgotten producers only, as before group tables
//! u32  magic "FLST"           both:
//! u32  crc32 of the rest
//! u32  forgotten producers length, then ForgottenProducers::encode (or nothing)
//! GroupTable::encode, to the end
//!
//! u32  magic "FLSP"           a purge snapshot (`raft_stream_purge`):
//! u32  crc32 of the rest
//! u32  forgotten producers length, then ForgottenProducers::encode (or nothing)
//! u64  carried trim's offset, u64 carried floor
//! u32  carried headers length, then the headers
//! GroupTable::encode, to the end
//!
//! u32  magic "FLSO"           with the next offset (`raft_snapshot_offsets`):
//! u32  crc32 of the rest
//! u64  the offset after the snapshot's last entry
//! u8   1 when a carried floor follows, else 0
//!      (u64 trim's offset, u64 floor, u32 headers length, headers)
//! u32  forgotten producers length, then ForgottenProducers::encode (or nothing)
//! GroupTable::encode, to the end
//!
//! u32  magic "FLSW"           the same, after the offset-rule marker
//! ```
//!
//! "FLSW" says the entry after the snapshot's last one comes after the
//! offset-rule marker, so a member that restarts its log there numbers an
//! empty entry the way the members that kept the marker do.
//!
//! Without a next offset the snapshot's end is one past its last entry's
//! index, which holds for every snapshot written while an entry took one
//! offset. Only a fleet that finalized `raft_snapshot_offsets` writes one; a
//! member that predates it refuses the layout, as it refuses a purge one.
//!
//! A snapshot with no group writes keeps the older layout, so a member that
//! predates group tables still reads every snapshot a fleet without them
//! sends. A member that predates purges refuses a purge snapshot: its magic
//! is not the forgotten producers'.
//!
//! [`ForgottenProducers::encode`] starts with a table of cut batches, which
//! builds before batch entries filled. It is always empty now, and a
//! snapshot whose table is not is refused, so every member that installs it
//! refuses alike.

use felix_storage::log::Index;
use std::io;

use bytes::{BufMut, Bytes, BytesMut};
use felix_broker::{GroupTable, TableRefused};
use felix_storage::disk_log::{CarriedFloor, ForgottenProducers};

use super::codec::invalid;

const MAGIC: u32 = 0x464C_5354;
const PURGE_MAGIC: u32 = 0x464C_5350;
const OFFSET_MAGIC: u32 = 0x464C_534F;
const SWITCHED_MAGIC: u32 = 0x464C_5357;

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct StreamSnapshot {
    /// The producers a purge at the snapshot's end forgets, which no record
    /// below it names any more.
    pub(crate) forgotten: ForgottenProducers,
    pub(crate) groups: GroupTable,
    /// Set on a snapshot written for a purge: the highest floor its writer
    /// serves, with its trim's headers. Every entry the snapshot covers is
    /// below it.
    pub(crate) purge: Option<CarriedFloor>,
    /// The offset after the snapshot's last entry, when its writer's fleet
    /// carries one. `None` means one past the entry's index.
    pub(crate) next_offset: Option<u64>,
    /// The entry after the snapshot's last one comes after the offset-rule
    /// marker. Only set with a next offset.
    pub(crate) switched: bool,
}

/// The [`felix_storage::raft_log::SnapshotEnd`] of a stream group's
/// snapshots, for a tool that reads a stopped copy: see
/// [`StreamSnapshot::next_offset_of`].
pub fn stream_snapshot_end(data: &[u8]) -> Option<felix_storage::raft_log::CarriedEnd> {
    StreamSnapshot::next_offset_of(data)
}

impl StreamSnapshot {
    pub(crate) fn encode(&self) -> Bytes {
        debug_assert!(
            !self.switched || self.next_offset.is_some(),
            "a switched snapshot carries its next offset"
        );
        if let Some(next_offset) = self.next_offset {
            return self.encode_with_offset(next_offset);
        }
        if let Some(purge) = &self.purge {
            return self.encode_purge(purge);
        }
        if self.groups == GroupTable::default() {
            return if self.forgotten.is_empty() {
                Bytes::new()
            } else {
                self.forgotten.encode().into()
            };
        }
        let forgotten = if self.forgotten.is_empty() {
            Vec::new()
        } else {
            self.forgotten.encode()
        };
        let mut body = BytesMut::new();
        body.put_u32(forgotten.len() as u32);
        body.put_slice(&forgotten);
        body.put_slice(&self.groups.encode());
        let mut out = BytesMut::with_capacity(8 + body.len());
        out.put_u32(MAGIC);
        out.put_u32(crc32fast::hash(&body));
        out.put_slice(&body);
        out.freeze()
    }

    fn encode_purge(&self, carried: &CarriedFloor) -> Bytes {
        let forgotten = if self.forgotten.is_empty() {
            Vec::new()
        } else {
            self.forgotten.encode()
        };
        let mut body = BytesMut::new();
        body.put_u32(forgotten.len() as u32);
        body.put_slice(&forgotten);
        body.put_u64(carried.offset);
        body.put_u64(carried.floor);
        body.put_u32(carried.headers.len() as u32);
        body.put_slice(&carried.headers);
        body.put_slice(&self.groups.encode());
        let mut out = BytesMut::with_capacity(8 + body.len());
        out.put_u32(PURGE_MAGIC);
        out.put_u32(crc32fast::hash(&body));
        out.put_slice(&body);
        out.freeze()
    }

    fn encode_with_offset(&self, next_offset: u64) -> Bytes {
        let mut body = BytesMut::new();
        body.put_u64(next_offset);
        match &self.purge {
            Some(carried) => {
                body.put_u8(1);
                body.put_u64(carried.offset);
                body.put_u64(carried.floor);
                body.put_u32(carried.headers.len() as u32);
                body.put_slice(&carried.headers);
            }
            None => body.put_u8(0),
        }
        let forgotten = if self.forgotten.is_empty() {
            Vec::new()
        } else {
            self.forgotten.encode()
        };
        body.put_u32(forgotten.len() as u32);
        body.put_slice(&forgotten);
        body.put_slice(&self.groups.encode());
        let mut out = BytesMut::with_capacity(8 + body.len());
        out.put_u32(if self.switched {
            SWITCHED_MAGIC
        } else {
            OFFSET_MAGIC
        });
        out.put_u32(crc32fast::hash(&body));
        out.put_slice(&body);
        out.freeze()
    }

    /// The next offset and rule an FLSO or FLSW layout carries, read from the data's first
    /// [`felix_storage::raft_log::SNAPSHOT_END_PREFIX`] bytes: the
    /// [`felix_storage::raft_log::SnapshotEnd`] of a stream group's snapshot
    /// store. The crc is not checked here: the store checked the file's,
    /// and the machine refuses damaged data whole.
    pub(crate) fn next_offset_of(data: &[u8]) -> Option<felix_storage::raft_log::CarriedEnd> {
        let magic = u32::from_be_bytes(data.get(..4)?.try_into().ok()?);
        let switched = match magic {
            OFFSET_MAGIC => false,
            SWITCHED_MAGIC => true,
            _ => return None,
        };
        Some(felix_storage::raft_log::CarriedEnd {
            end: u64::from_be_bytes(data.get(8..16)?.try_into().ok()?),
            switched,
        })
    }

    /// The offset after the snapshot's last entry at `index`. One past the
    /// index holds only below the offset-rule marker, so a switched snapshot
    /// that carries no end is refused rather than read that way.
    pub(crate) fn end_after(&self, index: u64) -> io::Result<u64> {
        match self.next_offset {
            Some(end) => Ok(end),
            None if self.switched => Err(invalid(format!(
                "a stream snapshot at entry {index} is past the offset-rule marker and carries no end"
            ))),
            None => Ok(super::commit::end_without_marker(Index::new(index))),
        }
    }

    /// Refused when the data is not one of the layouts above: a member that
    /// loaded part of it would refuse or fold differently from the others.
    pub(crate) fn decode(data: &[u8]) -> io::Result<Self> {
        if data.is_empty() {
            return Ok(Self::default());
        }
        let magic =
            (data.len() >= 8).then(|| u32::from_be_bytes(data[..4].try_into().expect("4 bytes")));
        if magic == Some(PURGE_MAGIC) {
            return decode_purge(data);
        }
        if magic == Some(OFFSET_MAGIC) || magic == Some(SWITCHED_MAGIC) {
            return decode_with_offset(data, magic == Some(SWITCHED_MAGIC));
        }
        if magic != Some(MAGIC) {
            return Ok(Self {
                forgotten: decode_forgotten(data)?,
                groups: GroupTable::default(),
                purge: None,
                next_offset: None,
                switched: false,
            });
        }
        let crc = u32::from_be_bytes(data[4..8].try_into().expect("4 bytes"));
        let body = &data[8..];
        if crc32fast::hash(body) != crc {
            return Err(damaged());
        }
        let len = body
            .get(..4)
            .map(|len| u32::from_be_bytes(len.try_into().expect("4 bytes")) as usize)
            .ok_or_else(damaged)?;
        let forgotten = body.get(4..4 + len).ok_or_else(damaged)?;
        let forgotten = if forgotten.is_empty() {
            ForgottenProducers::default()
        } else {
            decode_forgotten(forgotten)?
        };
        let groups = GroupTable::decode(&body[4 + len..]).map_err(refused)?;
        // `encode` writes an empty table in the older layout, so one state
        // has one encoding.
        if groups == GroupTable::default() {
            return Err(damaged());
        }
        Ok(Self {
            forgotten,
            groups,
            purge: None,
            next_offset: None,
            switched: false,
        })
    }
}

fn decode_purge(data: &[u8]) -> io::Result<StreamSnapshot> {
    let crc = u32::from_be_bytes(data[4..8].try_into().expect("4 bytes"));
    let mut body = &data[8..];
    if crc32fast::hash(body) != crc {
        return Err(damaged());
    }
    let mut take = |n: usize| -> io::Result<&[u8]> {
        let (head, rest) = body.split_at_checked(n).ok_or_else(damaged)?;
        body = rest;
        Ok(head)
    };
    let u32_of = |b: &[u8]| u32::from_be_bytes(b.try_into().expect("4 bytes")) as usize;
    let u64_of = |b: &[u8]| u64::from_be_bytes(b.try_into().expect("8 bytes"));
    let len = u32_of(take(4)?);
    let forgotten = take(len)?;
    let forgotten = if forgotten.is_empty() {
        ForgottenProducers::default()
    } else {
        decode_forgotten(forgotten)?
    };
    let offset = u64_of(take(8)?);
    let floor = u64_of(take(8)?);
    let len = u32_of(take(4)?);
    let headers = Bytes::copy_from_slice(take(len)?);
    let groups = GroupTable::decode(body).map_err(refused)?;
    Ok(StreamSnapshot {
        forgotten,
        groups,
        purge: Some(CarriedFloor {
            offset,
            floor,
            headers,
        }),
        next_offset: None,
        switched: false,
    })
}

fn decode_with_offset(data: &[u8], switched: bool) -> io::Result<StreamSnapshot> {
    let crc = u32::from_be_bytes(data[4..8].try_into().expect("4 bytes"));
    let mut body = &data[8..];
    if crc32fast::hash(body) != crc {
        return Err(damaged());
    }
    let mut take = |n: usize| -> io::Result<&[u8]> {
        let (head, rest) = body.split_at_checked(n).ok_or_else(damaged)?;
        body = rest;
        Ok(head)
    };
    let u32_of = |b: &[u8]| u32::from_be_bytes(b.try_into().expect("4 bytes")) as usize;
    let u64_of = |b: &[u8]| u64::from_be_bytes(b.try_into().expect("8 bytes"));
    let next_offset = u64_of(take(8)?);
    let purge = match take(1)?[0] {
        0 => None,
        1 => {
            let offset = u64_of(take(8)?);
            let floor = u64_of(take(8)?);
            let len = u32_of(take(4)?);
            let headers = Bytes::copy_from_slice(take(len)?);
            Some(CarriedFloor {
                offset,
                floor,
                headers,
            })
        }
        _ => return Err(damaged()),
    };
    let len = u32_of(take(4)?);
    let forgotten = take(len)?;
    let forgotten = if forgotten.is_empty() {
        ForgottenProducers::default()
    } else {
        decode_forgotten(forgotten)?
    };
    let groups = GroupTable::decode(body).map_err(refused)?;
    Ok(StreamSnapshot {
        forgotten,
        groups,
        purge,
        next_offset: Some(next_offset),
        switched,
    })
}

fn decode_forgotten(data: &[u8]) -> io::Result<ForgottenProducers> {
    ForgottenProducers::decode(data).map_err(|why| {
        invalid(format!(
            "a stream snapshot's forgotten producers are refused: {why}"
        ))
    })
}

fn refused(err: TableRefused) -> io::Error {
    invalid(format!("a stream snapshot's group table is refused: {err}"))
}

fn damaged() -> io::Error {
    invalid("a stream snapshot's group table does not parse".into())
}

#[cfg(test)]
mod tests;

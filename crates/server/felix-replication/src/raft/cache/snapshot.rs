//! A cache group's snapshot data: the projection as of one log id.
//!
//! It holds the log's time, every value unexpired at that time, every
//! counter, and each producer's kept answers. It is a function of the
//! applied entries alone, so two members that snapshot at the same index
//! write the same bytes.

use std::io;

use bytes::{BufMut, Bytes, BytesMut};

use super::layers::{Layers, Tables};
use super::size;
use super::state::{Answer, CacheState, Entry, Producer};
use super::{Fields, invalid, put_key};

/// Version 2 added the mark's end after the log's time. Version 1 is still
/// read, as a snapshot with no live mark.
const VERSION: u8 = 2;
/// Version 3 is version 2 with the offset after the snapshot's last entry
/// right after the version byte, where the snapshot store reads it
/// ([`cache_snapshot_end`]). Written only when that offset is not one past
/// the entry's index, which a log that holds a batch of writes makes so.
const VERSION_WITH_END: u8 = 3;

const WRITTEN: u8 = 0;
const REMOVED: u8 = 1;
const ABSENT: u8 = 2;
const REFUSED: u8 = 3;
const REFUSED_AT: u8 = 4;
const SUM: u8 = 5;
const FORGOTTEN: u8 = 6;
/// Read only by a build that has the bound; an older one refuses the
/// snapshot rather than misread it.
const FULL: u8 = 7;

fn put_answer(buf: &mut BytesMut, answer: Answer) {
    let (tag, value) = match answer {
        Answer::Written { version } => (WRITTEN, version),
        Answer::Removed { version } => (REMOVED, version),
        Answer::Absent => (ABSENT, 0),
        Answer::Refused { version: None } => (REFUSED, 0),
        Answer::Refused {
            version: Some(version),
        } => (REFUSED_AT, version),
        Answer::Sum(sum) => (SUM, sum as u64),
        Answer::Forgotten => (FORGOTTEN, 0),
        Answer::Full => (FULL, 0),
    };
    buf.put_u8(tag);
    buf.put_u64_le(value);
}

fn answer(fields: &mut Fields<'_>) -> io::Result<Answer> {
    let (tag, value) = (fields.u8()?, fields.u64()?);
    Ok(match tag {
        WRITTEN => Answer::Written { version: value },
        REMOVED => Answer::Removed { version: value },
        ABSENT => Answer::Absent,
        REFUSED => Answer::Refused { version: None },
        REFUSED_AT => Answer::Refused {
            version: Some(value),
        },
        SUM => Answer::Sum(value as i64),
        FORGOTTEN => Answer::Forgotten,
        FULL => Answer::Full,
        found => return Err(invalid(format!("a cache snapshot has answer {found}"))),
    })
}

#[cfg(test)]
thread_local! {
    /// Snapshots encoded on this thread, so a test can tell where the
    /// encoding ran.
    pub(crate) static ENCODED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How many times each snapshot's bytes were parsed, by a hash of them.
/// Parses run on the blocking pool, so a thread-local cannot count them.
#[cfg(test)]
static RESTORED: std::sync::LazyLock<parking_lot::Mutex<std::collections::HashMap<u64, usize>>> =
    std::sync::LazyLock::new(Default::default);

#[cfg(test)]
fn digest(data: &[u8]) -> u64 {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    data.hash(&mut hasher);
    hasher.finish()
}

/// How many times these exact bytes were parsed in this process.
#[cfg(test)]
pub(crate) fn restores_of(data: &[u8]) -> usize {
    RESTORED.lock().get(&digest(data)).copied().unwrap_or(0)
}

/// The offset after the last entry of a cache snapshot whose data starts
/// with `data`, if it carries one: the
/// [`felix_storage::raft_log::SnapshotEnd`] of a cache group's store. Data
/// without one predates batches of writes, so one past the entry's index
/// is its end.
pub fn cache_snapshot_end(data: &[u8]) -> Option<felix_storage::raft_log::CarriedEnd> {
    if *data.first()? != VERSION_WITH_END {
        return None;
    }
    Some(felix_storage::raft_log::CarriedEnd {
        end: u64::from_le_bytes(data.get(1..9)?.try_into().ok()?),
        switched: false,
    })
}

/// The bytes of a state with time `time` and maps `maps`, carrying `end`
/// when it is set.
pub(super) fn encode(end: Option<u64>, time: u64, marked_until: u64, maps: Layers<'_>) -> Bytes {
    #[cfg(test)]
    ENCODED.with(|encoded| encoded.set(encoded.get() + 1));
    // An expired value is left out. No write or read can tell: each
    // treats it as absent.
    let live = || maps.entries().filter(|(_, entry)| entry.live(time));
    // The sizes `size` counts, so the bound on the state is a bound on
    // this.
    let (mut count, mut len) = (0u64, size::HEADER);
    for (key, entry) in live() {
        count += 1;
        len += size::entry(key, entry.value.len());
    }
    len += maps
        .counters()
        .map(|(key, _)| size::counter(key))
        .sum::<u64>();
    len += maps
        .producers()
        .map(|(_, known)| size::PRODUCER + known.answers().count() as u64 * size::ANSWER)
        .sum::<u64>();
    if end.is_some() {
        len += 8;
    }
    let len = len as usize;
    // Sized up front: growing a buffer of hundreds of megabytes remaps it,
    // which stalls page faults on every other thread, apply's included.
    let mut buf = BytesMut::with_capacity(len);
    match end {
        Some(end) => {
            buf.put_u8(VERSION_WITH_END);
            buf.put_u64_le(end);
        }
        None => buf.put_u8(VERSION),
    }
    buf.put_u64_le(time);
    buf.put_u64_le(marked_until);
    buf.put_u64_le(count);
    for (key, entry) in live() {
        put_key(&mut buf, key);
        buf.put_u64_le(entry.version);
        buf.put_u64_le(entry.expires_at);
        buf.put_u32_le(entry.value.len() as u32);
        buf.put_slice(&entry.value);
    }
    buf.put_u64_le(maps.counters().count() as u64);
    for (key, sum) in maps.counters() {
        put_key(&mut buf, key);
        buf.put_i64_le(*sum);
    }
    buf.put_u64_le(maps.producers().count() as u64);
    for (producer, known) in maps.producers() {
        buf.put_u64_le(*producer);
        buf.put_u64_le(known.floor);
        buf.put_u64_le(known.answers().count() as u64);
        for (sequence, answer) in known.answers() {
            buf.put_u64_le(*sequence);
            put_answer(&mut buf, *answer);
        }
    }
    debug_assert_eq!(buf.len(), len, "the snapshot's size was miscounted");
    buf.freeze()
}

impl CacheState {
    /// The bytes a snapshot of this state holds. A build encodes a
    /// [`super::Cut`] instead.
    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> Bytes {
        encode(None, self.time, self.marked_until, self.view())
    }

    /// The state a snapshot holds. `applied` says whether the snapshot is
    /// as of some entry. Only one that is not may have no data: every
    /// snapshot a cache group builds has some.
    pub(crate) fn restore(data: &Bytes, applied: bool) -> io::Result<Self> {
        #[cfg(test)]
        {
            *RESTORED.lock().entry(digest(data)).or_default() += 1;
        }
        if data.is_empty() {
            return match applied {
                false => Ok(Self::default()),
                true => Err(invalid(
                    "a cache snapshot as of an entry has no data".to_string(),
                )),
            };
        }
        let mut rest = data.clone();
        let mut fields = Fields {
            what: "a cache snapshot",
            rest: &mut rest,
        };
        let version = fields.u8()?;
        if !matches!(version, 1 | VERSION | VERSION_WITH_END) {
            return Err(invalid(format!("a cache snapshot has version {version}")));
        }
        // Read by the store through `cache_snapshot_end`.
        if version == VERSION_WITH_END {
            fields.u64()?;
        }
        let time = fields.u64()?;
        let marked_until = match version {
            1 => 0,
            _ => fields.u64()?,
        };
        let mut state = Tables::default();
        for _ in 0..fields.u64()? {
            let key = fields.key()?;
            let entry = Entry {
                version: fields.u64()?,
                expires_at: fields.u64()?,
                // A copy: a slice would pin the whole snapshot buffer for
                // as long as one value from it lives.
                value: Bytes::copy_from_slice(&fields.bytes()?),
            };
            if entry.expires_at != 0 {
                state.expiring.insert((entry.expires_at, key.clone()));
            }
            state.entries.insert(key, entry);
        }
        for _ in 0..fields.u64()? {
            let key = fields.key()?;
            state.counters.insert(key, fields.i64()?);
        }
        for _ in 0..fields.u64()? {
            let producer = fields.u64()?;
            let mut known = Producer {
                floor: fields.u64()?,
                ..Producer::default()
            };
            for _ in 0..fields.u64()? {
                let sequence = fields.u64()?;
                known.answers.insert(sequence, answer(&mut fields)?);
            }
            state.producers.insert(producer, known);
        }
        fields.end()?;
        let mut restored = Self::from_tables(time, state);
        restored.marked_until = marked_until;
        Ok(restored)
    }
}

//! What sealing adds to a frame segment's appends and reads. The timed
//! measurements are ignored by default; the allocation bound on a sealed
//! append is not.
//!
//! ```text
//! cargo test -p felix-storage --release --test sealed_frames_cost -- --ignored --nocapture
//! ```
//!
//! Allocation counts do not depend on the machine. Times do, and depend on
//! whether the CPU has AES and carry-less multiply instructions.

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use felix_keys::HybridPrivateKey;
use felix_storage::encryption::{Keyring, OpenKeyring, SegmentSalt};
use felix_storage::log::Index;
use felix_storage::segment::frame::index::FrameIndex;
use felix_storage::segment::frame::reader::FrameReader;
use felix_storage::segment::frame::writer::FrameWriter;
use felix_storage::segment::frame::{
    Frame, FrameBody, FrameKind, FrameRecord, FrameSegmentHeader, SegmentSeal,
};

struct Counting;

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

// SAFETY: every call goes to the system allocator unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn keyring() -> OpenKeyring {
    let tenant = HybridPrivateKey::generate().expect("tenant key");
    Keyring::create(b"cost", tenant.public_key(), 0)
        .expect("keyring")
        .1
}

fn header(keys: Option<&OpenKeyring>) -> FrameSegmentHeader {
    FrameSegmentHeader {
        seal: keys.map(|keys| SegmentSeal {
            key_id: keys.newest().0,
            salt: SegmentSalt::generate().expect("salt"),
        }),
        switched: false,
        base_offset: 0,
        first_index: Index::new(1),
        created_at_micros: 0,
    }
}

/// A data frame of `records` records of `size` bytes each.
fn frame(index: u64, records: u64, size: usize) -> Frame {
    let payload = Bytes::from(vec![7u8; size]);
    Frame {
        switched: false,
        kind: FrameKind::Data { producer: None },
        index: Index::new(index),
        generation: 1,
        base_offset: (index - 1) * records,
        body: FrameBody::Records(
            (0..records)
                .map(|i| FrameRecord {
                    timestamp_micros: i,
                    payload: payload.clone(),
                    headers: None,
                    publisher: None,
                })
                .collect(),
        ),
    }
}

fn writer(dir: &Path, name: &str, keys: Option<&OpenKeyring>) -> FrameWriter {
    let header = header(keys);
    let key = header.segment_key(keys).expect("key");
    FrameWriter::create(
        &dir.join(format!("{name}.log")),
        &dir.join(format!("{name}.index")),
        header,
        key,
        0,
        64 << 10,
    )
    .expect("create")
}

/// Append `batches` batches of `per_batch` frames, then sync once. Returns
/// the time the appends took, without the sync, and the bytes written.
fn append_all(writer: &mut FrameWriter, batches: &[Vec<Frame>]) -> (Duration, u64, u64) {
    let allocations = ALLOCATIONS.load(Ordering::Relaxed);
    let before = writer.size_bytes();
    let started = Instant::now();
    for batch in batches {
        writer.append(batch).expect("append");
    }
    let took = started.elapsed();
    let allocated = ALLOCATIONS.load(Ordering::Relaxed) - allocations;
    writer.sync().expect("sync");
    (took, writer.size_bytes() - before, allocated)
}

fn batches(count: u64, per_batch: u64, records: u64, size: usize) -> Vec<Vec<Frame>> {
    (0..count)
        .map(|batch| {
            (0..per_batch)
                .map(|i| frame(batch * per_batch + i + 1, records, size))
                .collect()
        })
        .collect()
}

/// **Sealing allocates nothing on the append path.** A frame is sealed in
/// place in the writer's staging buffer, so a sealed append allocates as
/// often as a plaintext one.
#[test]
fn a_sealed_append_allocates_no_more_than_a_plaintext_one() {
    let dir = tempfile::tempdir().expect("dir");
    let keys = keyring();
    let input = batches(200, 8, 4, 512);
    // A first append grows each staging buffer to its size.
    let warm = batches(1, 8, 4, 512);
    let mut plain = writer(dir.path(), "plain", None);
    let mut sealed = writer(dir.path(), "sealed", Some(&keys));
    plain.append(&warm[0]).expect("append");
    sealed.append(&warm[0]).expect("append");
    let shifted = |batches: &[Vec<Frame>]| -> Vec<Vec<Frame>> {
        batches
            .iter()
            .map(|batch| {
                batch
                    .iter()
                    .map(|frame| Frame {
                        index: Index::new(frame.index.get() + 8),
                        base_offset: frame.base_offset + 32,
                        ..frame.clone()
                    })
                    .collect()
            })
            .collect()
    };
    let input = shifted(&input);
    let (_, _, plain_allocations) = append_all(&mut plain, &input);
    let (_, _, sealed_allocations) = append_all(&mut sealed, &input);
    assert!(
        sealed_allocations <= plain_allocations,
        "sealed appends allocated {sealed_allocations} times, plaintext {plain_allocations}"
    );
}

fn report(what: &str, bytes: u64, plain: Duration, sealed: Duration) {
    let rate = |took: Duration| bytes as f64 / took.as_secs_f64() / 1e9;
    println!(
        "{what}: plaintext {:.2} GB/s, sealed {:.2} GB/s ({:.0}% of plaintext)",
        rate(plain),
        rate(sealed),
        100.0 * plain.as_secs_f64() / sealed.as_secs_f64(),
    );
}

/// Appends to a segment in the page cache, synced once at the end and not
/// timed, so the figure is the CPU's: encoding, sealing and the write call.
#[test]
#[ignore = "a measurement"]
fn append_plaintext_and_sealed() {
    let keys = keyring();
    for (name, records, size) in [
        ("64 KiB frames, 64 records of 1 KiB", 64, 1024),
        ("4 KiB frames, 4 records of 1 KiB", 4, 1024),
        ("one 256-byte record a frame", 1, 256),
    ] {
        let count = (256u64 << 20) / (records * size as u64 * 8);
        let input = batches(count, 8, records, size);
        let dir = tempfile::tempdir().expect("dir");
        let (plain, bytes, _) = append_all(&mut writer(dir.path(), "plain", None), &input);
        let (sealed, _, _) = append_all(&mut writer(dir.path(), "sealed", Some(&keys)), &input);
        report(&format!("append, {name}"), bytes, plain, sealed);
    }
}

/// Reads of every frame back from a segment in the page cache.
#[test]
#[ignore = "a measurement"]
fn read_plaintext_and_sealed() {
    let keys = keyring();
    let input = batches(512, 8, 64, 1024);
    let dir = tempfile::tempdir().expect("dir");
    let mut took = Vec::new();
    let mut bytes = 0;
    for (name, keys) in [("plain", None), ("sealed", Some(&keys))] {
        let (_, written, _) = append_all(&mut writer(dir.path(), name, keys), &input);
        bytes = written;
        let path = dir.path().join(format!("{name}.log"));
        let reader = FrameReader::open_with(&path, 0, name, keys).expect("open");
        let end = std::fs::metadata(&path).expect("meta").len();
        let index = FrameIndex::load(
            &dir.path().join(format!("{name}.index")),
            reader.header(),
            end,
        )
        .expect("index");
        let started = Instant::now();
        let frames = reader
            .read_index_range(&index, Index::new(1), Index::MAX, end)
            .expect("read");
        took.push(started.elapsed());
        assert_eq!(frames.len(), input.len() * 8);
    }
    report("read, 64 KiB frames", bytes, took[0], took[1]);
}

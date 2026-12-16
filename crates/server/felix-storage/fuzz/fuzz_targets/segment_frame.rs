//! Batch frames against arbitrary bytes.
//!
//! A frame decoder sees bytes from disk and, once Raft logs store frames,
//! from replication peers. It must never panic, never allocate on an
//! unverified length, and accept only bytes it would itself have written.
//! A scan of a frame segment must keep only whole frames. A frame segment
//! header, plaintext or sealed, and a sealed frame face the same bytes.

#![no_main]

use libfuzzer_sys::fuzz_target;

use felix_storage::StorageError;
use felix_storage::segment::TailRepair;
use felix_storage::segment::frame::scan::scan_frames;
use felix_storage::segment::frame::{FRAME_SEGMENT_HEADER_LEN, decode_frame, encode_frame};

fuzz_target!(|data: &[u8]| {
    felix_storage::fuzzing::sealed_frame(data);

    // Property 1: a decoded frame re-encodes to exactly the bytes it used.
    if let Ok((frame, used)) = decode_frame(data) {
        assert!(used as usize <= data.len());
        let mut again = Vec::new();
        encode_frame(&mut again, &frame);
        assert_eq!(again.as_slice(), &data[..used as usize]);
    }

    let Ok(dir) = tempfile::tempdir() else {
        return;
    };
    let path = dir.path().join("00000000000000000000.log");
    if std::fs::write(&path, data).is_err() {
        return;
    }
    let repair = TailRepair {
        checksum_tail: data.first().is_some_and(|byte| byte & 1 == 1),
        unsynced_from: None,
    };
    match scan_frames(&path, 0, "fuzz/shard/0", 128, repair) {
        // Property 2: what a scan keeps fits in the file, ends on a frame
        // boundary, and its index points only at kept frames.
        Ok(scan) => {
            assert!(scan.valid_bytes >= FRAME_SEGMENT_HEADER_LEN);
            assert!(scan.valid_bytes <= data.len() as u64);
            assert!(scan.next_offset >= scan.header.base_offset);
            assert!(scan.next_index >= scan.header.first_index);
            assert_eq!(
                scan.next_index.entries_since(scan.header.first_index),
                scan.frame_count
            );
            if let Some(tail) = &scan.torn_tail {
                assert_eq!(tail.position, scan.valid_bytes);
            }
            for entry in scan.index.entries() {
                assert!(entry.position < scan.valid_bytes);
            }
        }
        // Property 3: failures are typed.
        Err(StorageError::Corruption(_)) | Err(StorageError::Io(_)) => {}
        Err(other) => panic!("unexpected error kind: {other}"),
    }
});

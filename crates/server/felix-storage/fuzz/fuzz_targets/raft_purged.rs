//! The `raft-purged` file at open.
//!
//! Nothing can rebuild it, so one that does not decode fails the open with a
//! typed error. One that decodes re-encodes to the bytes it came from. The
//! input is also read with its crc fixed up, to get past the checksum.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Ok(dir) = tempfile::tempdir() else {
        return;
    };
    felix_storage::fuzzing::raft_purged(dir.path(), data);
});

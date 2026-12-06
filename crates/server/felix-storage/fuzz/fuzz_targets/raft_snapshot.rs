//! The `raft-snapshot` file at open.
//!
//! The header carries two lengths from the file, and neither may size an
//! allocation or an offset before the file's own length agrees with them.
//! A file that does not decode fails the open with a typed error. The input
//! is also read with its crc fixed up, to get past the checksum.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Ok(dir) = tempfile::tempdir() else {
        return;
    };
    felix_storage::fuzzing::raft_snapshot(dir.path(), data);
});

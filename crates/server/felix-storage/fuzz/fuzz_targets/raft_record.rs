//! A segment record read as a Raft log entry.
//!
//! The log's reader gets records the Raft adapter did not necessarily write:
//! a blank entry whose payload names another generation, a membership that
//! does not decode, a record below the log's first index. Each is a typed
//! error. One that decodes is an entry at the record's own offset.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    felix_storage::fuzzing::raft_record(data);
});

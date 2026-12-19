//! A root key file and its public half's file. Decoding never panics, and
//! one that decodes writes back the same bytes.

#![no_main]

use felix_keys::LocalCustody;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(custody) = LocalCustody::from_file_bytes(data) {
        assert_eq!(&custody.file_bytes().expect("a full key")[..], data);
    }
    if let Ok(custody) = LocalCustody::from_public_file_bytes(data) {
        assert_eq!(custody.public_file_bytes(), data);
    }
});

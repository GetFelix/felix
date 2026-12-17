//! A wrapped key as read from a keyring or a metadata entry.
//!
//! Decoding never panics, and a wrapped key that decodes re-encodes to the
//! same bytes. Opening one with a fixed custody never panics and, since the
//! input was not wrapped to it, never succeeds.

#![no_main]

use std::sync::OnceLock;

use felix_keys::{KeyCustody, LocalCustody, WrappedKey};
use libfuzzer_sys::fuzz_target;

fn custody() -> &'static LocalCustody {
    static CUSTODY: OnceLock<LocalCustody> = OnceLock::new();
    CUSTODY.get_or_init(|| LocalCustody::generate().expect("a key pair"))
}

fuzz_target!(|data: &[u8]| {
    if let Ok(wrapped) = WrappedKey::decode(data) {
        assert_eq!(wrapped.encode(), data);
    }
    assert!(custody().unwrap(data, b"fuzz").is_err());
});

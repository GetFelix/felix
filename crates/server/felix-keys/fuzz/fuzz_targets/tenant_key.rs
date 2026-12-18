//! A sealed tenant key, as the metadata store holds it. Decoding never
//! panics, a decoded key re-encodes to its bytes, and nothing opens under a
//! root key it was not sealed to.

#![no_main]

use std::sync::OnceLock;

use felix_keys::{LocalCustody, SealedTenantKey};
use libfuzzer_sys::fuzz_target;

fn custody() -> &'static LocalCustody {
    static CUSTODY: OnceLock<LocalCustody> = OnceLock::new();
    CUSTODY.get_or_init(|| LocalCustody::generate().expect("a root key"))
}

fuzz_target!(|data: &[u8]| {
    if let Ok(sealed) = SealedTenantKey::decode(data) {
        assert_eq!(&sealed.encode()[..], data);
        assert!(sealed.open(custody(), b"fuzz").is_err());
    }
});

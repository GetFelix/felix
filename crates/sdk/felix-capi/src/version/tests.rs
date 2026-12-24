use std::ffi::CStr;

use super::felix_version;

#[test]
fn the_version_is_the_crates_own() {
    // SAFETY: a static, null-terminated string.
    let version = unsafe { CStr::from_ptr(felix_version()) };
    assert_eq!(version.to_str(), Ok(env!("CARGO_PKG_VERSION")));
}

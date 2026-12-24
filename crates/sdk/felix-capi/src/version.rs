//! The library's version, for a binding that ships apart from it.

use std::os::raw::c_char;

const VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), "\0");

/// The library's version, such as `0.9.0`. A binding that is not shipped with
/// the library can compare it with the version it was written for before it
/// makes any other call.
///
/// The string is static: it is never null, never changes and is not freed.
#[unsafe(no_mangle)]
pub extern "C" fn felix_version() -> *const c_char {
    VERSION.as_ptr().cast()
}

#[cfg(test)]
mod tests;

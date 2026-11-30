//! Start-up settings for the broker's global allocator (mimalloc).

/// Index of `mi_option_allow_thp` in mimalloc v3's option enum. The crate
/// exposes no constant for it; the test below checks the number against the
/// library.
#[cfg(feature = "mimalloc")]
const MI_OPTION_ALLOW_THP: libmimalloc_sys::mi_option_t = 43;

/// Turns transparent huge pages off for the process unless the operator set
/// `MIMALLOC_ALLOW_THP`. Call it first thing in `main`.
///
/// With huge pages on, many idle members each spread small long-lived objects
/// across 2 MiB pages and RSS multiplies. See `docs/storage-performance.md`
/// ("Transparent huge pages").
///
/// mimalloc reads the variable itself on the first allocation, which is before
/// `main`. That read also makes the process-wide `prctl` call that stops the
/// kernel's "always" mode, so setting the option here has to repeat it.
#[cfg(feature = "mimalloc")]
pub fn disable_transparent_huge_pages() {
    if std::env::var_os("MIMALLOC_ALLOW_THP").is_some() {
        return;
    }
    // SAFETY: plain option setter, safe to call at any time.
    unsafe { libmimalloc_sys::mi_option_set(MI_OPTION_ALLOW_THP, 0) };
    #[cfg(target_os = "linux")]
    // SAFETY: PR_SET_THP_DISABLE takes only integer arguments.
    unsafe {
        libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0);
    }
}

#[cfg(all(test, feature = "mimalloc"))]
mod tests;

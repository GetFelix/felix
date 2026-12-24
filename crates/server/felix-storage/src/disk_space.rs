//! How much room the filesystem under a directory has left.

use std::io;
use std::path::Path;

/// A volume's size, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskSpace {
    /// What this process may still write. Blocks kept back for root are not
    /// in it.
    pub free: u64,
    pub total: u64,
}

impl DiskSpace {
    /// The volume `dir` is on. Can block on a slow or remote filesystem.
    /// [`io::ErrorKind::Unsupported`] where there is no `statvfs`.
    pub fn of(dir: &Path) -> io::Result<Self> {
        read(dir)
    }
}

#[cfg(unix)]
fn read(dir: &Path) -> io::Result<DiskSpace> {
    use std::os::unix::ffi::OsStrExt;

    let path = std::ffi::CString::new(dir.as_os_str().as_bytes())?;
    let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: `path` is a NUL-terminated string and `stat` is large enough for
    // the call to fill; both outlive it.
    if unsafe { libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the call succeeded, so it filled `stat`.
    let stat = unsafe { stat.assume_init() };
    // The field widths differ between platforms.
    #[allow(clippy::unnecessary_cast)]
    let (block, free, total) = (
        stat.f_frsize as u64,
        stat.f_bavail as u64,
        stat.f_blocks as u64,
    );
    Ok(DiskSpace {
        free: free.saturating_mul(block),
        total: total.saturating_mul(block),
    })
}

#[cfg(not(unix))]
fn read(_dir: &Path) -> io::Result<DiskSpace> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(all(test, unix))]
mod tests;

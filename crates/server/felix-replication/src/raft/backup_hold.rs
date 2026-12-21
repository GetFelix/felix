//! Holding cache snapshots back while a backup copies the logs.
//!
//! A backup point names an offset in each shard's log, and a restore cuts a
//! copy of the log back to it. A cache snapshot past the point holds entries
//! the cut cannot take back, and a busy cache writes one within seconds. So
//! after a point is read, cache members put off their snapshots for a while.
//! The log is purged only below a snapshot, so it is kept too.

use std::time::Duration;

use tokio::time::Instant;

/// One broker's hold, shared by its cache members. Not kept across a
/// restart: the check of the finished copy finds what that let through.
#[derive(Debug)]
pub(crate) struct BackupHold {
    length: Duration,
    window: parking_lot::Mutex<Option<Window>>,
}

/// A stretch of time in which the hold never lapsed.
#[derive(Debug, Clone, Copy)]
struct Window {
    since: Instant,
    until: Instant,
}

/// How long one member has been putting its snapshots off.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PutOff {
    /// The [`Window`] it was in.
    window: Instant,
    since: Instant,
}

impl BackupHold {
    /// A hold that lasts `length` after the last [`Self::extend`].
    pub(crate) fn new(length: Duration) -> Self {
        Self {
            length,
            window: parking_lot::Mutex::new(None),
        }
    }

    /// Hold snapshots back from now on. Call it before the point is read.
    pub(crate) fn extend(&self) {
        let now = Instant::now();
        let mut window = self.window.lock();
        let since = window
            .filter(|window| now < window.until)
            .map_or(now, |window| window.since);
        *window = Some(Window {
            since,
            until: now + self.length,
        });
    }

    /// Whether a member puts off the snapshot it is asked for now.
    ///
    /// The route that extends the hold has no authentication, and something
    /// may poll it. So a member that has put its snapshots off for twice the
    /// hold takes one, and its log stays bounded.
    pub(crate) fn puts_off(&self, member: &mut Option<PutOff>) -> bool {
        let now = Instant::now();
        let Some(window) = self.window.lock().filter(|window| now < window.until) else {
            *member = None;
            return false;
        };
        let put_off = member
            .filter(|put_off| put_off.window == window.since)
            .unwrap_or(PutOff {
                window: window.since,
                since: now,
            });
        if now >= put_off.since + self.length * 2 {
            *member = Some(PutOff {
                since: now,
                ..put_off
            });
            return false;
        }
        *member = Some(put_off);
        true
    }
}

#[cfg(test)]
mod tests;

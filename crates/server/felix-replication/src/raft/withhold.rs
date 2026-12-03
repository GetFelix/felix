//! Test-only: a leader keeps a voter change from chosen members.
//!
//! Off unless `FELIX_RAFT_WITHHOLD_FILE` names a file, and compiled only into
//! debug builds and builds with the `fault-injection` feature. Each line of
//! the file is `<to> <voter>`, two broker names: a leader sends `<to>` no
//! membership entry with `<voter>` among its voters, and no entry after one,
//! until the line is gone. A missing or empty file withholds nothing.
//!
//! This holds a grown voter set written on the leader, and not committed,
//! for as long as a test needs. Slowing a member's fsync cannot: the group
//! then storms on its vote saves and elects no one.

use std::path::PathBuf;
use std::sync::LazyLock;
use std::time::Duration;

use openraft::EntryPayload;
use openraft::type_config::alias::{EntryOf, LogIdOf};
use parking_lot::Mutex;
use tokio::time::Instant;

use super::types::{MemberId, ShardTypes};

const VAR: &str = "FELIX_RAFT_WITHHOLD_FILE";

/// How long a reading of the file is reused.
const REREAD_AFTER: Duration = Duration::from_millis(100);

/// Appends to `to` cut short, or not sent, because they carried a withheld
/// voter change.
pub(crate) const WITHHELD_TOTAL: &str = "felix_broker_raft_fault_withheld_total";
/// Appends to `to` that carried a voter change some line names, sent whole
/// and acknowledged past it: the member now holds the change.
pub(crate) const DELIVERED_TOTAL: &str = "felix_broker_raft_fault_change_delivered_total";

static RULES: LazyLock<Option<Rules>> = LazyLock::new(|| {
    let path = std::env::var_os(VAR).filter(|path| !path.is_empty())?;
    tracing::warn!(
        path = ?path,
        "Raft membership withholding is ENABLED; this is a test-only facility",
    );
    Some(Rules {
        path: PathBuf::from(path),
        cached: Mutex::new(Cached {
            pairs: Vec::new(),
            read_at: None,
        }),
    })
});

struct Rules {
    path: PathBuf,
    cached: Mutex<Cached>,
}

struct Cached {
    /// `(to, voter)` pairs, by broker name.
    pairs: Vec<(String, String)>,
    read_at: Option<Instant>,
}

/// What [`cut`] did to an append.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Cut {
    /// No line touches it.
    Untouched,
    /// It goes whole, carrying a voter change at this log id that a line
    /// names for another member.
    Carries(LogIdOf<ShardTypes>),
    /// Its entries from the first withheld one on were taken out. It may
    /// have none left.
    Withheld,
}

/// Takes out of `entries`, bound for `to`, the first membership entry the
/// file withholds from `to` and every entry after it.
pub(crate) fn cut(to: &MemberId, entries: &mut Vec<EntryOf<ShardTypes>>) -> Cut {
    let Some(rules) = RULES.as_ref() else {
        return Cut::Untouched;
    };
    if entries.is_empty() {
        return Cut::Untouched;
    }
    let pairs = rules.pairs();
    cut_by(&pairs, to, entries)
}

fn cut_by(
    pairs: &[(String, String)],
    to: &MemberId,
    entries: &mut Vec<EntryOf<ShardTypes>>,
) -> Cut {
    let names = |entry: &EntryOf<ShardTypes>, voter: &str| match &entry.payload {
        EntryPayload::Membership(membership) => membership
            .get_joint_config()
            .iter()
            .flatten()
            .any(|member| &*member.broker == voter),
        _ => false,
    };
    let withheld = entries.iter().position(|entry| {
        pairs
            .iter()
            .any(|(from, voter)| **from == *to.broker && names(entry, voter))
    });
    if let Some(at) = withheld {
        entries.truncate(at);
        return Cut::Withheld;
    }
    entries
        .iter()
        .rev()
        .find(|entry| pairs.iter().any(|(_, voter)| names(entry, voter)))
        .map_or(Cut::Untouched, |entry| Cut::Carries(entry.log_id))
}

impl Rules {
    fn pairs(&self) -> Vec<(String, String)> {
        let mut cached = self.cached.lock();
        let stale = cached
            .read_at
            .is_none_or(|read_at| read_at.elapsed() >= REREAD_AFTER);
        if stale {
            cached.pairs = std::fs::read_to_string(&self.path)
                .map(|body| parse(&body))
                .unwrap_or_default();
            cached.read_at = Some(Instant::now());
        }
        cached.pairs.clone()
    }
}

fn parse(body: &str) -> Vec<(String, String)> {
    body.lines()
        .filter_map(|line| {
            let mut words = line.split_whitespace();
            Some((words.next()?.to_string(), words.next()?.to_string()))
        })
        .collect()
}

#[cfg(test)]
mod tests;

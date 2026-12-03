//! The record of upstream `jti` values already accepted, for issuers that ask
//! for single-use tokens.
//!
//! Under Raft the record is part of the replicated metadata state: an
//! exchange proposes a claim through the log and is answered only once it
//! has applied, so the first claim of a `jti` to apply wins on every replica.
//! `docs/auth.md` (`single_use_jti`) walks through why no
//! replica, restart or leader change can accept a token twice.
//!
//! Every input to [`UsedJtis::claim`] comes from the command, never from a
//! clock, so every replica prunes and decides the same way.
use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

/// The most `jti` values held at once for one issuer. Each lives until its
/// token's `exp`, so this is the issuer's exchange rate times its lifetime
/// bound. Past it the issuer's new tokens are refused, not old records
/// dropped, which would let a replay through.
pub(crate) const MAX_TRACKED_JTIS_PER_ISSUER: usize = 10_000;

/// The longest `jti` accepted, in bytes. Each one is replicated and held in
/// memory.
pub(crate) const MAX_JTI_BYTES: usize = 128;

/// The longest token lifetime accepted from an issuer that asks for single
/// use, in seconds.
pub(crate) const MAX_SINGLE_USE_LIFETIME: u64 = 600;

/// What a single-use token must record before it is accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SingleUse {
    pub jti: String,
    /// The last second the token verifies: its `exp` plus the allowed clock
    /// skew.
    pub until: i64,
}

/// The outcome of claiming a `jti`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JtiClaim {
    /// Recorded now. The exchange may go ahead.
    Claimed,
    /// Already recorded. The token was used before.
    Replayed,
    /// The token's last second is before the record's horizon, so the record
    /// may have dropped an earlier use of it.
    Expired,
    /// The issuer's record is full of unexpired entries.
    Full,
}

/// One recorded `jti`, as a snapshot carries it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsedJti {
    pub issuer: String,
    pub jti: String,
    pub until: i64,
}

/// The whole record, as a snapshot carries it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsedJtiState {
    /// Every record whose `until` is before this has been dropped.
    pub horizon: i64,
    /// Ordered by issuer and `jti`.
    pub records: Vec<UsedJti>,
}

impl UsedJtiState {
    pub(crate) fn is_empty(&self) -> bool {
        self.horizon == 0 && self.records.is_empty()
    }
}

/// The record itself.
///
/// The horizon only moves forward, and every entry whose `until` is behind it
/// is dropped. A claim for a token whose `until` is behind it is refused,
/// since an earlier use may have been dropped. So for any token still ahead
/// of the horizon the record is complete, whatever clock moved it.
#[derive(Debug, Default)]
pub(crate) struct UsedJtis {
    until: BTreeMap<(String, String), i64>,
    per_issuer: BTreeMap<String, usize>,
    by_expiry: BTreeSet<(i64, String, String)>,
    horizon: i64,
}

impl UsedJtis {
    /// Record `jti` from `issuer` until `until`, at the proposer's `now`,
    /// holding at most `cap` entries per issuer.
    pub(crate) fn claim(
        &mut self,
        issuer: &str,
        jti: &str,
        until: i64,
        now: i64,
        cap: usize,
    ) -> JtiClaim {
        if now > self.horizon {
            self.horizon = now;
            self.prune();
        }
        if until < self.horizon {
            return JtiClaim::Expired;
        }
        let key = (issuer.to_string(), jti.to_string());
        if self.until.contains_key(&key) {
            return JtiClaim::Replayed;
        }
        let held = self.per_issuer.entry(key.0.clone()).or_default();
        if *held >= cap {
            return JtiClaim::Full;
        }
        *held += 1;
        self.by_expiry.insert((until, key.0.clone(), key.1.clone()));
        self.until.insert(key, until);
        JtiClaim::Claimed
    }

    /// Drop entries whose last valid second is behind the horizon. A token
    /// is still accepted when `exp + skew == now`, so an entry stays through
    /// that second.
    fn prune(&mut self) {
        while let Some(first) = self.by_expiry.first() {
            if first.0 >= self.horizon {
                break;
            }
            let (_, issuer, jti) = self.by_expiry.pop_first().expect("checked above");
            self.until.remove(&(issuer.clone(), jti));
            if let Some(held) = self.per_issuer.get_mut(&issuer) {
                *held -= 1;
                if *held == 0 {
                    self.per_issuer.remove(&issuer);
                }
            }
        }
    }

    pub(crate) fn export(&self) -> UsedJtiState {
        UsedJtiState {
            horizon: self.horizon,
            records: self
                .until
                .iter()
                .map(|((issuer, jti), until)| UsedJti {
                    issuer: issuer.clone(),
                    jti: jti.clone(),
                    until: *until,
                })
                .collect(),
        }
    }

    pub(crate) fn import(state: UsedJtiState) -> Self {
        let mut used = Self {
            horizon: state.horizon,
            ..Self::default()
        };
        for record in state.records {
            *used.per_issuer.entry(record.issuer.clone()).or_default() += 1;
            used.by_expiry
                .insert((record.until, record.issuer.clone(), record.jti.clone()));
            used.until.insert((record.issuer, record.jti), record.until);
        }
        used
    }
}

#[cfg(test)]
mod tests;

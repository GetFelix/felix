//! The terms each broker started its shards at, as the engine told it, and
//! the check that each one was a term Raft elected that broker in, with its
//! blank entry committed. This is the check that a host opens only what Raft
//! elected (`docs/hybrid-retirement.md`, "Gaps", 4).
//!
//! Each member's hook gets a term ready as the service's does: it waits
//! until the ends of the shard's earlier terms have run, then takes a
//! moment (sometimes a long one), then answers `false` if the term ended
//! meanwhile and `true` otherwise. All of it is drawn from the run's seed.
//! A write or group read served at a term before that start answered
//! `true` is a finding: the open gate is the engine's, the same as the
//! service's (`docs/invariants.md`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use felix_replication::ShardKey;
use felix_replication::engine::{HandOver, TermHook, TermStart};
use parking_lot::Mutex;

use super::groups::Leads;
use super::{GroupFence, Sim, key, list, name};

/// One open the engine reported: `member` leads `shard` at `term` and may
/// take writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Open {
    pub(super) member: usize,
    pub(super) shard: u32,
    pub(super) term: u64,
}

/// A term start whose term has not ended: who started it, in which run.
#[derive(Debug, Clone, Copy)]
struct Started {
    member: usize,
    run: u64,
    term: u64,
}

/// Every open of the run, from every start of every member.
#[derive(Default)]
pub(super) struct Opens {
    opens: Mutex<Vec<Open>>,
    /// Opens that too few members held an entry of the term for, when the
    /// engine reported them.
    early: Mutex<Vec<String>>,
    /// What the hooks' draws come from, so a seed repeats.
    seed: u64,
    /// Counts member runs: each start of a member reports as a new run.
    runs: AtomicU64,
    /// Counts the terms started, over every run.
    next_start: AtomicU64,
    /// Per (run, shard, term): the term's last start in that run.
    starts: Mutex<BTreeMap<(u64, u32, u64), u64>>,
    /// Starts the hook answered `true`.
    answered: Mutex<BTreeSet<u64>>,
    /// Starts whose term ended.
    ended: Mutex<BTreeSet<u64>>,
    /// Per (run, shard): ended terms whose end has not finished running.
    ending: Mutex<BTreeMap<(u64, u32), usize>>,
    /// Per shard: the starts whose term has not ended.
    live: Mutex<BTreeMap<u32, BTreeMap<u64, Started>>>,
    /// Starts that waited for an earlier term's end, and starts answered
    /// `false` because their term ended first.
    stalled: AtomicUsize,
    refused: AtomicUsize,
    /// Terms a member served before its hook answered their start.
    unanswered: Mutex<BTreeSet<(usize, u32, u64)>>,
    step_downs: AtomicUsize,
    hand_overs: AtomicUsize,
    flushed: AtomicUsize,
    flush_failed: AtomicUsize,
    /// Set once the run has started. Opens before it are judged only at the
    /// end.
    sim: OnceLock<Weak<Sim>>,
}

impl Opens {
    pub(super) fn new(seed: u64) -> Self {
        Self {
            seed,
            ..Self::default()
        }
    }

    /// A new run of a member, for its hook and its group fence.
    pub(super) fn next_run(&self) -> u64 {
        self.runs.fetch_add(1, Ordering::Relaxed)
    }

    /// Starts that stalled on an earlier term's end, and starts refused.
    pub(super) fn stalls_and_refusals(&self) -> (usize, usize) {
        (
            self.stalled.load(Ordering::Relaxed),
            self.refused.load(Ordering::Relaxed),
        )
    }

    pub(super) fn watch(&self, sim: &Arc<Sim>) {
        let _ = self.sim.set(Arc::downgrade(sim));
    }

    /// At the instant `open` is reported, a majority must have flushed an
    /// entry of its term: committing the blank takes that, and every entry
    /// of a term on any log follows that term's blank. A member flushed
    /// into a later term, or stopped, counts, since neither says the blank
    /// is missing. Read with no await in between, so nothing moves under it.
    fn held_when_opened(&self, open: Open) {
        let Some(sim) = self.sim.get().and_then(Weak::upgrade) else {
            return;
        };
        let key = key(open.shard);
        let count = sim.members.len();
        // The opener applied an entry of the term, which is how it opened.
        let held = 1
            + (0..count)
                .filter(|member| *member != open.member)
                .filter(|member| {
                    let at = sim.at(*member);
                    at.down.is_cancelled()
                        || at
                            .runtime
                            .status(&key)
                            .and_then(|status| status.flushed)
                            .is_some_and(|flushed| flushed.term >= open.term)
                })
                .count();
        if held < count / 2 + 1 {
            self.early.lock().push(format!(
                "{}: {} opened term {} with {held} of {count} members holding an entry of it \
                 flushed, so its blank entry was not committed",
                list(open.shard),
                name(open.member),
                open.term
            ));
        }
    }

    /// A hand-over's flush of leader-held claims ended, written or not.
    pub(super) fn flushed(&self, written: bool) {
        let count = if written {
            &self.flushed
        } else {
            &self.flush_failed
        };
        count.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn group_fence(&self) -> GroupFence {
        GroupFence {
            step_downs: self.step_downs.load(Ordering::Relaxed),
            hand_overs: self.hand_overs.load(Ordering::Relaxed),
            hand_over_flushes: self.flushed.load(Ordering::Relaxed),
            hand_over_flush_failures: self.flush_failed.load(Ordering::Relaxed),
            deposed_polls: 0,
        }
    }

    /// `member`, in its run `run`, serves `key` at `term` for a write or a
    /// group read. The engine serves a term only once the hook answered
    /// that term's start `true`.
    pub(super) fn serving(&self, run: u64, member: usize, key: &ShardKey, term: u64) {
        let shard = shard_of(key);
        let start = self.starts.lock().get(&(run, shard, term)).copied();
        if !start.is_some_and(|start| self.answered.lock().contains(&start)) {
            self.unanswered.lock().insert((member, shard, term));
        }
    }

    /// A draw for `salt` of a term's start, fixed by the seed.
    fn draw(&self, run: u64, shard: u32, term: u64, salt: u64) -> u64 {
        let mut x = self.seed
            ^ run.wrapping_mul(0x9E37_79B9_7F4A_7C15)
            ^ u64::from(shard).wrapping_mul(0xBF58_476D_1CE4_E5B9)
            ^ term.wrapping_mul(0x94D0_49BB_1331_11EB)
            ^ salt;
        x ^= x >> 31;
        x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x ^= x >> 29;
        x
    }

    /// Whether a term of `shard` below `term` has not ended at a member
    /// still running the run that started it.
    fn earlier_live(&self, shard: u32, term: u64) -> bool {
        let Some(sim) = self.sim.get().and_then(Weak::upgrade) else {
            return false;
        };
        let live = self.live.lock();
        live.get(&shard).is_some_and(|starts| {
            starts.values().any(|started| {
                let holder = sim.at(started.member);
                started.term < term && holder.run == started.run && !holder.down.is_cancelled()
            })
        })
    }

    /// The shard's earlier terms in `run` whose end is still running.
    fn ending(&self, run: u64, shard: u32) -> usize {
        self.ending
            .lock()
            .get(&(run, shard))
            .copied()
            .unwrap_or_default()
    }

    pub(super) fn early(&self) -> Vec<String> {
        let unanswered = self.unanswered.lock().clone();
        let unanswered = unanswered.into_iter().map(|(member, shard, term)| {
            format!(
                "{}: {} served term {term} before its hook answered the term's start",
                list(shard),
                name(member)
            )
        });
        self.early
            .lock()
            .iter()
            .cloned()
            .chain(unanswered)
            .collect()
    }

    /// What member `member` reports to, for each of its starts.
    pub(super) fn reporter(
        self: &Arc<Self>,
        member: usize,
        run: u64,
        leads: Option<Arc<Leads>>,
    ) -> Arc<Reporter> {
        Arc::new(Reporter {
            member,
            run,
            leads,
            opens: self.clone(),
        })
    }

    pub(super) fn all(&self) -> Vec<Open> {
        self.opens.lock().clone()
    }

    /// How many opens have been reported so far. The list only grows, so
    /// this marks a point in it.
    pub(super) fn len(&self) -> usize {
        self.opens.lock().len()
    }
}

/// The simulation's index of `key`'s shard, from its stream's name.
fn shard_of(key: &ShardKey) -> u32 {
    key.stream
        .strip_prefix('s')
        .and_then(|n| n.parse().ok())
        .expect("the simulation names its streams s<n>")
}

/// How long a member's hook takes to get a term ready, as the service's
/// takes to bring its stream to the committed tail: a few milliseconds, and
/// one start in four far longer, as a catch-up behind a slow subscriber
/// takes, so a term can end before it is ready.
fn getting_ready(draw: u64) -> Duration {
    match (draw >> 8) % 4 {
        0 => Duration::from_millis(500 + draw % 2_500),
        _ => Duration::from_millis(1 + draw % 20),
    }
}

/// How long the end of a term takes to run, as the service's end of its
/// subscribers does. One end in four takes a while, and the member's next
/// term of the shard waits for it.
fn ending_for(draw: u64) -> Duration {
    match draw % 4 {
        0 => Duration::from_millis(20 + (draw >> 8) % 80),
        _ => Duration::ZERO,
    }
}

/// The longest a start waits for an earlier leader to see its term end.
const OLD_END_PATIENCE: Duration = Duration::from_secs(5);

/// The broker side of one run of a member: its hook for each term, of
/// which the start is checked.
pub(super) struct Reporter {
    member: usize,
    run: u64,
    /// The member's group fence, in a run with groups.
    leads: Option<Arc<Leads>>,
    opens: Arc<Opens>,
}

impl TermHook for Reporter {
    fn term_starting(&self, key: &ShardKey, term: u64) -> TermStart {
        let shard = shard_of(key);
        let open = Open {
            member: self.member,
            shard,
            term,
        };
        self.opens.opens.lock().push(open);
        self.opens.held_when_opened(open);
        let start = self.opens.next_start.fetch_add(1, Ordering::Relaxed);
        self.opens
            .starts
            .lock()
            .insert((self.run, shard, term), start);
        self.opens.live.lock().entry(shard).or_default().insert(
            start,
            Started {
                member: self.member,
                run: self.run,
                term,
            },
        );
        let (opens, run) = (Arc::clone(&self.opens), self.run);
        let ready = getting_ready(opens.draw(run, shard, term, 0));
        // One start in four also waits, for a while at most, until the
        // shard's earlier leader has seen its term end: a slow end there
        // holds this one, as a slow end here holds the service.
        let wait_for_old = opens.draw(run, shard, term, 2) % 4 == 0;
        Box::pin(async move {
            // As the service waits for a deposed term's subscribers to be
            // ended before it serves the next term.
            let give_up = tokio::time::Instant::now() + OLD_END_PATIENCE;
            let mut stalled = false;
            while opens.ending(run, shard) > 0
                || (wait_for_old
                    && tokio::time::Instant::now() < give_up
                    && opens.earlier_live(shard, term))
            {
                stalled = true;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            if stalled {
                opens.stalled.fetch_add(1, Ordering::Relaxed);
            }
            tokio::time::sleep(ready).await;
            // As the service answers a term that ended meanwhile.
            if opens.ended.lock().contains(&start) {
                opens.refused.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            opens.answered.lock().insert(start);
            true
        })
    }

    fn term_ended(&self, key: &ShardKey, term: u64) {
        let shard = shard_of(key);
        let start = self
            .opens
            .starts
            .lock()
            .get(&(self.run, shard, term))
            .copied();
        let served = start.is_some_and(|start| {
            self.opens.ended.lock().insert(start);
            if let Some(live) = self.opens.live.lock().get_mut(&shard) {
                live.remove(&start);
            }
            self.opens.answered.lock().contains(&start)
        });
        // Only a served term had groups to step down, as on the service.
        if served && let Some(leads) = &self.leads {
            leads.step_down(key, term);
            self.opens.step_downs.fetch_add(1, Ordering::Relaxed);
        }
        let ending = ending_for(self.opens.draw(self.run, shard, term, 1));
        if ending.is_zero() {
            return;
        }
        *self
            .opens
            .ending
            .lock()
            .entry((self.run, shard))
            .or_default() += 1;
        let (opens, run) = (Arc::clone(&self.opens), self.run);
        tokio::spawn(async move {
            tokio::time::sleep(ending).await;
            let mut ending = opens.ending.lock();
            if let Some(left) = ending.get_mut(&(run, shard)) {
                *left -= 1;
                if *left == 0 {
                    ending.remove(&(run, shard));
                }
            }
        });
    }

    fn handing_over(&self, key: &ShardKey, term: u64, deadline: std::time::Instant) -> HandOver {
        match &self.leads {
            Some(leads) => {
                self.opens.hand_overs.fetch_add(1, Ordering::Relaxed);
                leads.handing_over(key, term, deadline)
            }
            None => Box::pin(async { Box::new(()) as Box<dyn Send> }),
        }
    }
}

/// What the run saw besides the opens.
pub(super) struct Seen<'a> {
    /// Per (shard, term): the member the watch saw lead it, sampled.
    pub(super) led: &'a BTreeMap<(u32, u64), usize>,
    /// Per shard: the terms of the entries in its final committed log.
    /// A shard with no final read is not here and is not judged on this.
    pub(super) committed: &'a BTreeMap<u32, BTreeSet<u64>>,
    /// Per shard: where that log was read and who else holds what.
    pub(super) read: &'a BTreeMap<u32, Read>,
    /// Per shard: how many of the run's opens, in the order reported, came
    /// before its final log was read. Only those are judged against that
    /// log, since a later open's entry cannot be in it. Absent, every open is.
    pub(super) before_read: &'a BTreeMap<u32, usize>,
}

/// Where a shard's final log was read, kept so a missing term can be told
/// apart: a term some member still holds was read past or cut off, and a
/// term nobody holds is gone from every disk.
#[derive(Debug, Clone, Default)]
pub(super) struct Read {
    /// The member whose log it is, and the term it led then.
    pub(super) from: usize,
    pub(super) term: u64,
    /// Per term: the members whose log holds an entry of it at any offset,
    /// committed or not.
    pub(super) holders: BTreeMap<u64, Vec<usize>>,
    /// Each member's log as read: its last entry's term and offset, and
    /// whether it led the shard then. A hand-over between the opens and
    /// this read shows here.
    pub(super) logs: Vec<MemberLog>,
}

#[derive(Debug, Clone)]
pub(super) struct MemberLog {
    pub(super) member: usize,
    /// Term and offset of the last entry, `None` for an empty log.
    pub(super) last: Option<(u64, u64)>,
    pub(super) leader: bool,
}

impl Read {
    fn missing(&self, term: u64) -> String {
        let holders = self.holders.get(&term).map_or(&[][..], Vec::as_slice);
        let on = if holders.is_empty() {
            "no member's log holds an entry of it".to_string()
        } else {
            let names: Vec<_> = holders.iter().map(|member| name(*member)).collect();
            format!("{} still hold an entry of it", names.join(" "))
        };
        let logs: Vec<_> = self
            .logs
            .iter()
            .map(|log| {
                let last = log.last.map_or("empty".to_string(), |(term, index)| {
                    format!("term {term} last index {index}")
                });
                let role = if log.leader { ", leader" } else { "" };
                format!("{} {last}{role}", name(log.member))
            })
            .collect();
        format!(
            "; the log was read from {} leading term {}, and {on}; judged against {}",
            name(self.from),
            self.term,
            logs.join("; ")
        )
    }
}

/// Every open that was not a term Raft elected its broker in with the blank
/// entry committed. Three things say so:
///
/// - Two brokers opened one term of a shard. Raft elects one per term.
/// - The watch saw another broker lead that term.
/// - The shard's final log holds no entry of that term, for an open before
///   that log was read. The blank is the first entry a leader writes, so if
///   it was committed, the log keeps an entry of the term for good.
pub(super) fn judge(opens: &[Open], seen: &Seen<'_>) -> Vec<String> {
    let mut findings = Vec::new();
    let mut opener: BTreeMap<(u32, u64), usize> = BTreeMap::new();
    for (index, open) in opens.iter().enumerate() {
        let Open {
            member,
            shard,
            term,
        } = *open;
        let first = *opener.entry((shard, term)).or_insert(member);
        if first != member {
            findings.push(format!(
                "{}: {} and {} both opened term {term}",
                list(shard),
                name(first),
                name(member)
            ));
        }
        if let Some(&leader) = seen.led.get(&(shard, term))
            && leader != member
        {
            findings.push(format!(
                "{}: {} opened term {term}, which Raft elected {} in",
                list(shard),
                name(member),
                name(leader)
            ));
        }
        let before_read = seen
            .before_read
            .get(&shard)
            .is_none_or(|&count| index < count);
        if before_read
            && let Some(terms) = seen.committed.get(&shard)
            && !terms.contains(&term)
        {
            let read = seen.read.get(&shard).map(|read| read.missing(term));
            findings.push(format!(
                "{}: {} opened term {term}, and the final log holds no entry of it, so its \
                 blank entry was never committed{}",
                list(shard),
                name(member),
                read.unwrap_or_default()
            ));
        }
    }
    findings
}

#[cfg(test)]
mod tests;

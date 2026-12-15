//! Which term this member serves its shard in: the one answer to "may this
//! broker take writes now, and at which term".
//!
//! One task per member watches openraft's role and vote, and the commit
//! table until the term starts. Once an entry of the member's own term is
//! committed it tells the broker's [`TermHook`] the term is starting, and
//! serves the term only after the hook answers. It tells the hook the term
//! ended when the member stops leading it, after it stopped serving it. A
//! refused lease check is not among its inputs. See
//! `docs/per-shard-raft.md`, "When a leader opens" and "When it closes", and
//! `docs/invariants.md`.

use std::sync::Arc;

use felix_storage::raft_log::FrameStore;
use openraft::metrics::RaftServerMetrics;
use openraft::type_config::alias::WatchReceiverOf;
use openraft::{Raft, ServerState};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::commit::Commits;
use super::machine::Machine;
use super::propose::{Leading, Lost};
use super::types::ShardTypes;
use crate::ShardKey;
use crate::engine::{TermHook, TermStart};

type Server = WatchReceiverOf<ShardTypes, RaftServerMetrics<ShardTypes>>;

/// This member's hold on its shard, as the watcher last saw it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Lead {
    /// The term this member leads, unless a transfer started in it.
    pub(crate) term: Option<u64>,
    /// The term's blank entry is committed and the hook was told it
    /// started, at this count of starts. Its answer opens only this start.
    started: Option<u64>,
    /// Whether the term is served: started, and the hook answered `true`.
    pub(crate) open: bool,
    /// The term a transfer started in. It never opens again.
    void: Option<u64>,
    /// The watcher has ended: the group's core stopped, or the member was
    /// told to stop.
    gone: bool,
}

impl Lead {
    pub(crate) fn gone(&self) -> bool {
        self.gone
    }

    /// The term served, if any: the one writes are taken at.
    pub(crate) fn served(&self) -> Option<u64> {
        self.term.filter(|_| self.open)
    }

    /// The term whose blank entry is committed here, served or still
    /// getting ready. What a read and the engine's own entries need: this
    /// member holds every committed record.
    pub(crate) fn started(&self) -> Option<u64> {
        self.term.filter(|_| self.started.is_some())
    }
}

pub(crate) struct Leadership {
    shard: Arc<ShardKey>,
    hook: Option<Arc<dyn TermHook>>,
    /// Held over a change and the hook call it makes, so the hook hears
    /// them in order from the watcher, a transfer and its own answer.
    changing: parking_lot::Mutex<()>,
    lead: watch::Sender<Lead>,
    /// Counts the terms started, so a late answer opens only its own.
    starts: std::sync::atomic::AtomicU64,
    /// The member's log, told whether it leads: only a leader's append
    /// waits at a segment's ceiling.
    log: Option<FrameStore>,
    /// Looks the watcher has taken.
    #[cfg(test)]
    pub(crate) looks: std::sync::atomic::AtomicU64,
}

/// A term the hook was told is starting, and its answer still to come.
pub(crate) struct Starting {
    start: u64,
    answer: TermStart,
}

/// The term this member leads, as openraft says now.
fn leading_term(server: &Server) -> Option<u64> {
    use openraft::async_runtime::watch::WatchReceiver;
    use openraft::vote::RaftLeaderId;
    let server = server.borrow_watched();
    (server.state == ServerState::Leader).then(|| server.vote.leader_id().term())
}

fn stopped(raft: &Raft<ShardTypes, Machine>) -> bool {
    use openraft::async_runtime::watch::WatchReceiver;
    raft.metrics().borrow_watched().running_state.is_err()
}

impl Leadership {
    pub(crate) fn new(shard: Arc<ShardKey>, hook: Option<Arc<dyn TermHook>>) -> Self {
        Self {
            shard,
            hook,
            changing: parking_lot::Mutex::new(()),
            lead: watch::Sender::default(),
            starts: std::sync::atomic::AtomicU64::new(0),
            log: None,
            #[cfg(test)]
            looks: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Tell `log` whether this member leads, on every change.
    pub(crate) fn telling(mut self, log: FrameStore) -> Self {
        self.log = Some(log);
        self
    }

    pub(crate) fn lead(&self) -> Lead {
        *self.lead.borrow()
    }

    /// Ask the hook to hand over what it holds in memory for `term` before
    /// a planned transfer. `None` without a hook.
    pub(crate) fn handing_over(
        &self,
        term: u64,
        deadline: std::time::Instant,
    ) -> Option<crate::engine::HandOver> {
        let hook = self.hook.as_ref()?;
        Some(hook.handing_over(&self.shard, term, deadline))
    }

    /// Wakes on every change of this member's hold on its shard.
    pub(crate) fn changes(&self) -> watch::Receiver<Lead> {
        self.lead.subscribe()
    }

    /// Whether this member still leads, for a publisher or a commit wait.
    pub(crate) fn watch(&self, raft: &Raft<ShardTypes, Machine>) -> Watched {
        Watched {
            lead: self.lead.subscribe(),
            server: raft.server_metrics(),
        }
    }

    /// openraft says this member leads `leads`, and the last applied entry
    /// has term `committed`. `gone` is the watcher's last look. Returns the
    /// term that started, whose answer the caller waits for.
    fn observe(&self, leads: Option<u64>, committed: Option<u64>, gone: bool) -> Option<Starting> {
        let _changing = self.changing.lock();
        let was = self.lead();
        if let Some(log) = &self.log {
            log.set_leading(leads.is_some());
        }
        let term = leads.filter(|term| was.void != Some(*term));
        let kept = was.term == term;
        let mut now = Lead {
            term,
            started: was.started.filter(|_| kept),
            open: was.open && kept,
            void: was.void,
            gone: was.gone || gone,
        };
        // An entry of this term is committed, so the term's blank entry is,
        // and this member holds every committed record.
        let starts = term.filter(|term| now.started.is_none() && committed == Some(*term));
        if starts.is_some() {
            now.started = Some(
                self.starts
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            );
            // With no hook there is nothing to get ready.
            now.open = self.hook.is_none();
        }
        if now.open && !was.open {
            self.opening(term);
        }
        // Closed before the hook hears the end: a reader that sees the term
        // served has not seen the hook end it.
        self.lead.send_if_modified(|lead| {
            let changed = *lead != now;
            *lead = now;
            changed
        });
        let hook = self.hook.as_ref()?;
        if was.started.is_some()
            && !kept
            && let Some(ended) = was.term
        {
            hook.term_ended(&self.shard, ended);
        }
        // After the last term's end, so the hook hears the two in order.
        let term = starts?;
        Some(Starting {
            start: now.started?,
            answer: hook.term_starting(&self.shard, term),
        })
    }

    /// The hook answered start `start`: serve its term, if it answered
    /// `true` and the term has not ended since.
    fn answered(&self, start: u64, ready: bool) {
        let _changing = self.changing.lock();
        let was = self.lead();
        if !ready || was.open || was.started != Some(start) {
            return;
        }
        self.opening(was.term);
        self.lead.send_replace(Lead { open: true, ..was });
    }

    fn opening(&self, term: Option<u64>) {
        let Some(term) = term else { return };
        // The hybrid driver's line, so the history checker's one leader per
        // generation rule reads Raft terms the same way.
        tracing::info!(
            stream = %self.shard.stream,
            shard = self.shard.shard,
            generation = term,
            "a majority took the fence; opening the shard for writes",
        );
    }

    /// A transfer of leadership away from this member is about to start in
    /// term `leads`, as the group's core says, not its metrics: those can
    /// trail an election, and the term would open mid-transfer. The shard
    /// closes before this returns and stays closed for the rest of that
    /// term, whether or not the transfer goes through. Returns the term
    /// closed.
    pub(crate) fn transfer_starting(&self, leads: Option<u64>) -> Option<u64> {
        let term = leads?;
        {
            let _changing = self.changing.lock();
            self.lead.send_modify(|lead| lead.void = Some(term));
        }
        // Nothing committed is passed, so no term starts here.
        let _ = self.observe(leads, None, false);
        Some(term)
    }
}

/// Keep `leadership` in step with openraft until `stop`, or until the group
/// stops, which closes the shard.
pub(crate) async fn run(
    leadership: Arc<Leadership>,
    raft: Raft<ShardTypes, Machine>,
    mut commits: watch::Receiver<Commits>,
    stop: CancellationToken,
) {
    use openraft::async_runtime::watch::WatchReceiver;
    let mut server = raft.server_metrics();
    loop {
        if stopped(&raft) {
            break;
        }
        #[cfg(test)]
        leadership
            .looks
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let leads = leading_term(&server);
        let committed = commits.borrow_and_update().applied().map(|at| at.term);
        if let Some(Starting { start, answer }) = leadership.observe(leads, committed, false) {
            // On its own task, so the watcher sees a deposal meanwhile, and
            // never dropped early: the hook may be partway through. Weak, so
            // a slow answer does not keep a closed member's log open.
            let leadership = Arc::downgrade(&leadership);
            tokio::spawn(async move {
                let ready = answer.await;
                if let Some(leadership) = leadership.upgrade() {
                    leadership.answered(start, ready);
                }
            });
        }
        // The commit table moves with every write. It is watched only
        // while a term waits to start.
        // A term a transfer started in never opens, so it is not waited on.
        let lead = leadership.lead();
        let opens = lead.term.filter(|_| lead.started.is_none());
        let committed = async {
            match opens {
                Some(term) => commits
                    .wait_for(|commits| commits.applied().is_some_and(|at| at.term == term))
                    .await
                    .is_ok(),
                None => std::future::pending().await,
            }
        };
        let running = tokio::select! {
            biased;
            () = stop.cancelled() => false,
            changed = server.changed() => changed.is_ok(),
            running = committed => running,
        };
        if !running {
            break;
        }
    }
    // One change, so no publisher reads the close without the reason.
    let _ = leadership.observe(None, None, true);
}

/// Returns once a majority's last answer to this leader is newer than it
/// is now, or the group is gone.
pub(crate) async fn quorum_answered(raft: &Raft<ShardTypes, Machine>) {
    use openraft::async_runtime::watch::WatchReceiver;
    let mut metrics = raft.metrics();
    let acked = |metrics: &WatchReceiverOf<ShardTypes, openraft::RaftMetrics<ShardTypes>>| {
        metrics.borrow_watched().last_quorum_acked
    };
    let before = acked(&metrics);
    while acked(&metrics) == before && metrics.changed().await.is_ok() {}
}

/// [`Leading`] read from the watcher, checked against openraft.
pub(crate) struct Watched {
    lead: watch::Receiver<Lead>,
    server: Server,
}

impl Leading for Watched {
    async fn lost(&mut self, term: Option<u64>) -> Lost {
        use openraft::async_runtime::watch::WatchReceiver;
        loop {
            let lead = *self.lead.borrow_and_update();
            let held =
                |leads: Option<u64>| leads.is_some() && term.is_none_or(|term| leads == Some(term));
            // The watcher hears of an election a moment after openraft
            // does, so a new leader is not "lost" on the watcher's word
            // alone. A term closed for a transfer still counts while
            // openraft leads it: what was written in it can still commit,
            // and its waiters are answered by that commit.
            let elected = leading_term(&self.server);
            if !held(lead.term) && !held(elected) {
                return match self.server.borrow_watched().state {
                    _ if lead.gone => Lost::Stopped,
                    ServerState::Shutdown => Lost::Stopped,
                    ServerState::Candidate => Lost::Electing,
                    _ => Lost::Deposed,
                };
            }
            // Either can move without the other: openraft can win and lose
            // a term between two looks of the watcher.
            let moved = tokio::select! {
                moved = self.lead.changed() => moved.is_ok(),
                moved = self.server.changed() => moved.is_ok(),
            };
            // The watcher or the core is gone.
            if !moved {
                return Lost::Stopped;
            }
        }
    }
}

#[cfg(test)]
mod tests;

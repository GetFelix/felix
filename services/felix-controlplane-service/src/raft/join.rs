//! Entering the group at startup: forming it on first boot, or rejoining
//! after this member lost its state.
//!
//! Raft's safety assumes a voter never forgets its vote or its log. A member
//! that starts with no state cannot tell a first boot from a wiped volume by
//! looking at itself, so it neither votes nor stands for election until it
//! has asked its peers:
//!
//! - some peer's log is past the initial membership entry: the group exists.
//!   This member follows it without a vote until it has applied everything
//!   the confirmed leader held when asked, then votes again;
//! - every configured member answers and is empty: first boot, but only if
//!   the operator said so (`InitialClusterState::New`). Every such member
//!   initializes with the same configured group, which openraft documents
//!   as safe. A member that does not answer blocks this: it may be the one
//!   that holds the group's data. Only the operator can say its machine is
//!   gone for good ([`super::waiver`]);
//! - otherwise it asks again.
//!
//! An empty log does not show that nobody has voted: votes are granted
//! before the first leader writes an entry. So forming takes three durable
//! steps, in this order: the member writes its own mark, every member that
//! answered records the member's id, and only then does it vote. A member
//! that a peer has recorded, and that holds no mark, lost a volume that may
//! have voted. It never forms; it waits for a leader and catches up.
//!
//! The mark does not show the log survived: the store keeps the
//! vote in `store/log/` and the mark beside it. So a member also records,
//! before it first votes, that it reached the vote. One that holds that
//! record and finds its log blank lost its log, and catches up too.
//!
//! Peers answer only requests carrying this cluster's id and peer token, so
//! a member of some other group is never counted either way. An empty
//! answer also says which member gave it, and counts only for that member.
//!
//! The withheld vote is persisted, so a crash part-way through catching up
//! does not turn a half-filled log into a voter. The argument is in
//! `docs/metadata-raft-design.md` ("Rejoining after a lost volume").
use openraft::async_runtime::WatchReceiver;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::floor::{Verdict, Waiver};
use super::peer::PeerClients;
use super::{InitialClusterState, NodeId, RaftHandle, waiver};

/// What a member reports to one deciding how to enter the group.
#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Standing {
    pub(super) last_log_index: Option<u64>,
    /// [`super::AppStateMachine::version`]; absent from a build that
    /// predates it, which reads as 0.
    #[serde(default)]
    pub(super) version: u16,
    /// The members this one recorded as having set out to form the group.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) formed: Vec<NodeId>,
    /// Whether the member has a Raft node. Absent from a build that
    /// predates it, where a member that answers always has one.
    #[serde(default = "has_node")]
    pub(super) raft: bool,
    /// The id that node runs under.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) node_id: Option<NodeId>,
    /// The configured id of the member that answered, which need not be
    /// the member the address was configured for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) member: Option<NodeId>,
    /// The member's current term, given only by a member that holds its
    /// vote: a wiped one has forgotten the terms it promised. Absent from a
    /// build that predates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) term: Option<u64>,
    /// The member withholds its vote, so it gives no `term`. It has promised
    /// nothing since it lost its volume, and what it promised before went
    /// with the volume. Absent (false) from a build that predates it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) withheld: bool,
    /// A withheld member's current term: 0, or the term of a leader it
    /// served since its wipe. Not a promise, but a leader in that term
    /// existed, and a peer learning its floor must not serve below it
    /// (#2824). A field of its own, so a build that predates it still
    /// reads the answer as withheld. Absent from such a build.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) withheld_term: Option<u64>,
}

/// No floor learned yet: a withheld member serves no leader.
pub(super) const NO_FLOOR: u64 = u64::MAX;

fn has_node() -> bool {
    true
}

/// What a member that set out to form the group asks every peer to record,
/// before it votes.
#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Forming {
    pub(super) member: NodeId,
    /// The group it is about to initialize.
    pub(super) members: BTreeSet<NodeId>,
}

/// Why a peer did not record a forming member.
#[derive(Debug)]
pub(super) enum NotRecorded {
    /// The request does not fit this member's configuration.
    Refused(String),
    /// The record could not be written.
    Failed(anyhow::Error),
}

/// The leader's answer to a rejoining member: apply up to here, then vote.
#[derive(Debug, Serialize, Deserialize)]
pub(super) struct CatchUpTarget {
    pub(super) index: u64,
}

/// What one peer's answer to `standing` says about forming the group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Answer {
    /// It answered, and its log holds nothing past the initial membership.
    Empty,
    /// Its log holds an entry at index 1 or above. Only a leader writes
    /// one, and a leader takes a formed majority. A vote or the initial
    /// membership at index 0 does not count: every first-boot member has
    /// those before anyone leads.
    Exists,
    /// Its log is empty, and it recorded that this member set out to form
    /// the group.
    NamesMe,
    /// Nothing there: the connection failed or timed out.
    Unreachable(String),
    /// Something is there and its answer cannot be used: a refusal, such as
    /// the 403 another cluster's member gives or a failed TLS handshake, or
    /// a body that is not a [`Standing`], or an empty answer from some
    /// member other than the one asked. Neither empty nor a group.
    Unreadable(String),
}

/// What an empty member's own store says about forming.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Mark {
    /// It set out to form the group from this store.
    pub(super) forming: bool,
    /// It reached the vote from this store. Its log is blank, so the log
    /// was emptied after it may have voted.
    pub(super) reached: bool,
}

/// What an empty member does with its peers' answers.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Decision {
    /// Catch up with the group that exists.
    Exists,
    /// A peer recorded this member, which holds no mark of its own, or this
    /// member recorded that it reached the vote and its log is blank: what
    /// held its vote was lost. Catch up, never form.
    Lost,
    /// Every member is empty, so this is a first boot. These members
    /// answered, and each must record this one before it votes.
    Form(BTreeSet<NodeId>),
    /// Ask again; these are the answers in the way.
    Wait(Vec<String>),
}

/// Decide from the other members' `answers`, for a group of `members`.
///
/// Silence is never read as empty, except from a slot the operator `waived`,
/// and then only while the members that do answer empty, this one included,
/// are a majority. A waiver never excuses an answer that was given.
///
/// `mark` is what this member's own store says about forming. With the
/// mark and without `reached`, a peer naming this member only shows an
/// earlier start got that far and stopped before it voted.
pub(super) fn decide(
    answers: &BTreeMap<NodeId, Answer>,
    waived: &BTreeSet<NodeId>,
    members: usize,
    mark: Mark,
) -> Decision {
    if answers.values().any(|answer| *answer == Answer::Exists) {
        return Decision::Exists;
    }
    if mark.reached {
        return Decision::Lost;
    }
    if !mark.forming && answers.values().any(|answer| *answer == Answer::NamesMe) {
        return Decision::Lost;
    }
    let mut answered = BTreeSet::new();
    let mut waiting = Vec::new();
    for (id, answer) in answers {
        match answer {
            Answer::Empty | Answer::NamesMe => {
                answered.insert(*id);
            }
            Answer::Unreachable(_) if waived.contains(id) => {}
            Answer::Unreachable(why) => waiting.push(format!("member {id} is unreachable: {why}")),
            Answer::Unreadable(why) => waiting.push(format!("member {id}: {why}")),
            Answer::Exists => unreachable!("returned above"),
        }
    }
    let empty = answered.len() + 1; // and this member
    if waiting.is_empty() && empty <= members / 2 {
        waiting.push(format!(
            "only {empty} of {members} members answer empty, which is not a majority; \
             the form-without waiver names too many slots"
        ));
    }
    if waiting.is_empty() {
        Decision::Form(answered)
    } else {
        Decision::Wait(waiting)
    }
}

/// Ask the member configured as `asked` where it stands.
async fn probe(clients: &PeerClients, me: NodeId, asked: NodeId, base: Option<&str>) -> Answer {
    let Some(base) = base else {
        return Answer::Unreachable("no address configured".to_string());
    };
    let client = match clients.to(asked) {
        Ok(client) => client,
        Err(err) => return Answer::Unreadable(format!("no client for it: {err:#}")),
    };
    let response = match client
        .get(format!("{base}{}", super::peer_route("standing")))
        .send()
        .await
    {
        Ok(response) => response,
        // Only a peer that is not there is silent. One that refuses the
        // handshake or drops the request is up, and a waiver must not
        // excuse it.
        Err(err) if !tls_failure(&err) && (err.is_connect() || err.is_timeout()) => {
            return Answer::Unreachable(format!("{err:#}"));
        }
        Err(err) => return Answer::Unreadable(format!("the request failed: {err:#}")),
    };
    let status = response.status();
    if !status.is_success() {
        return Answer::Unreadable(format!("answered {status}"));
    }
    match response.json::<Standing>().await {
        Ok(Standing {
            last_log_index: Some(index),
            ..
        }) if index >= 1 => Answer::Exists,
        // An empty answer speaks for one member only. Two addresses that
        // reach the same member would otherwise count it twice and leave a
        // member unasked, which may be the one that holds the group.
        Ok(Standing { member: None, .. }) => Answer::Unreadable(
            "its answer does not say which member it is: it runs a build that predates that, \
             and a first start needs every member on a build that says it"
                .to_string(),
        ),
        Ok(Standing {
            member: Some(member),
            ..
        }) if member != asked => Answer::Unreadable(format!(
            "its address is answered by member {member}; every address in FELIX_RAFT_PEERS \
             must reach its own member"
        )),
        Ok(standing) if standing.formed.contains(&me) => Answer::NamesMe,
        Ok(_) => Answer::Empty,
        Err(err) => Answer::Unreadable(format!("its answer did not decode: {err}")),
    }
}

/// Ask member `target` at `base` to record `forming`. Anything but a 2xx
/// is no record.
async fn announce(
    clients: &PeerClients,
    target: NodeId,
    base: &str,
    forming: &Forming,
) -> Result<(), String> {
    // The record counts for `target` only, so another member that answers
    // at its address must refuse rather than record.
    let response = clients
        .to(target)
        .map_err(|err| format!("no client for it: {err:#}"))?
        .post(format!("{base}{}", super::peer_route("forming")))
        .header(super::TARGET_HEADER, target.to_string())
        .json(forming)
        .send()
        .await
        .map_err(|err| format!("the request failed: {err:#}"))?;
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    if status == reqwest::StatusCode::NOT_FOUND {
        return Err(format!(
            "answered {status}: it runs a build without the forming route, and a first start \
             needs every member on a build that has it"
        ));
    }
    let why = response.text().await.unwrap_or_default();
    Err(format!("answered {status}: {why}"))
}

/// Whether a request failed in TLS: the peer's certificate was not
/// accepted, or the peer refused this member's.
fn tls_failure(err: &(dyn std::error::Error + 'static)) -> bool {
    if err.is::<rustls::Error>() {
        return true;
    }
    // rustls errors arrive inside `io::Error`s, whose `source` skips the
    // error they wrap.
    let wrapped = err
        .downcast_ref::<std::io::Error>()
        .and_then(std::io::Error::get_ref)
        .map(|inner| inner as &(dyn std::error::Error + 'static));
    wrapped.or_else(|| err.source()).is_some_and(tls_failure)
}

/// What member `asked` reports for the floor ([`RaftHandle::learn_floor`]).
#[derive(Debug, PartialEq, Eq)]
enum Reported {
    /// It holds its vote, in this term.
    Voting(u64),
    /// It withholds its vote, in this term. `None` from a build that does
    /// not give a withheld member's term.
    Withheld(Option<u64>),
}

/// What member `asked` reports for the floor, from its `standing` answer.
async fn term_of(
    clients: &PeerClients,
    asked: NodeId,
    base: Option<&str>,
) -> Result<Reported, String> {
    let base = base.ok_or("no address configured")?;
    let response = clients
        .to(asked)
        .map_err(|err| format!("no client for it: {err:#}"))?
        .get(format!("{base}{}", super::peer_route("standing")))
        .send()
        .await
        .map_err(|err| format!("{err:#}"))?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("answered {status}"));
    }
    let standing = response
        .json::<Standing>()
        .await
        .map_err(|err| format!("undecodable answer: {err:#}"))?;
    match standing {
        Standing {
            member: Some(member),
            ..
        } if member != asked => Err(format!("its address is answered by member {member}")),
        Standing { member: None, .. } => {
            Err("it runs a build that does not say which member it is".to_string())
        }
        Standing {
            term: Some(term),
            withheld: false,
            ..
        } => Ok(Reported::Voting(term)),
        Standing {
            term: None,
            withheld: true,
            withheld_term,
            ..
        } => Ok(Reported::Withheld(withheld_term)),
        Standing { term: Some(_), .. } => {
            Err("it gives a term and says it withholds its vote".to_string())
        }
        Standing { .. } => {
            Err("it gives no term: it runs a build that predates the term".to_string())
        }
    }
}

const RETRY_INTERVAL: Duration = Duration::from_millis(200);
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
/// A target can be a tail a deposed leader never commits; past this, ask
/// again rather than wait for it forever.
const CATCH_UP_WAIT: Duration = Duration::from_secs(30);
/// How often a member that may not form the group says why it is waiting.
const WAITING_LOG_INTERVAL: Duration = Duration::from_secs(10);

impl RaftHandle {
    /// Take this member's place in the group, in the background.
    ///
    /// A member that kept its state has nothing to do. One that starts empty,
    /// or was still catching up when it stopped, withholds its vote and works
    /// out whether to form the group or catch up with it, per the module
    /// docs. It forms a new group only when `initial` is
    /// [`InitialClusterState::New`] and every member in `peers` answers and
    /// is empty. Call before the RPC routes serve, so no vote leaks out
    /// first.
    pub async fn enter_group(
        &self,
        peers: BTreeMap<NodeId, String>,
        initial: InitialClusterState,
        shutdown: CancellationToken,
    ) -> anyhow::Result<()> {
        let _ = self.configured.set(peers.keys().copied().collect());
        let holds_state = self.member.holds_state()?;
        let waived = if holds_state {
            self.drop_waiver("this member holds raft state");
            BTreeSet::new()
        } else {
            self.waived_slots()?
        };
        if self.may_vote.load(Ordering::SeqCst) {
            if holds_state {
                self.keep_incarnation_recorded();
                return Ok(());
            }
            // Before the write: it awaits, and a vote served meanwhile
            // would be granted from an empty log.
            self.may_vote.store(false, Ordering::SeqCst);
            self.member.set_vote_withheld(true).await?;
            self.raft.runtime_config().elect(false);
        }
        let handle = self.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = shutdown.cancelled() => {}
                () = handle.decide_and_join(peers, initial, waived) => {}
            }
        });
        Ok(())
    }

    async fn mark(&self) -> anyhow::Result<Mark> {
        Ok(Mark {
            forming: self.member.forming_mark().await?,
            reached: self.member.reached().await?,
        })
    }

    /// The slots a `form-without` waiver in the data directory names.
    fn waived_slots(&self) -> anyhow::Result<BTreeSet<NodeId>> {
        let Some(slots) = waiver::load(&self.data_dir, &self.security.cluster_id)? else {
            return Ok(BTreeSet::new());
        };
        tracing::warn!(
            ?slots,
            "form-without waiver found: on a first start this member may form the raft group \
             without an answer from these slots"
        );
        Ok(slots)
    }

    /// A waiver is single-use, and a member with nothing to form has no use
    /// for it. Left behind, it would apply to some later empty start.
    fn drop_waiver(&self, why: &str) {
        match waiver::remove(&self.data_dir) {
            Ok(true) => tracing::warn!(why, "form-without waiver removed unused"),
            Ok(false) => {}
            Err(err) => tracing::error!(error = %err, "could not remove the form-without waiver"),
        }
    }

    async fn decide_and_join(
        &self,
        peers: BTreeMap<NodeId, String>,
        initial: InitialClusterState,
        waived: BTreeSet<NodeId>,
    ) {
        let clients = match PeerClients::new(&self.security, PROBE_TIMEOUT) {
            Ok(clients) => clients,
            Err(err) => {
                tracing::error!(error = %err, "cannot build the raft join client");
                return;
            }
        };
        // A member without an address stays in the list: it has not
        // answered, and that blocks forming like any other silence.
        let others: Vec<(NodeId, Option<String>)> = peers
            .iter()
            .filter(|(id, _)| **id != self.id)
            .map(|(id, addr)| (*id, self.peer_url(Some(*id), Some(addr))))
            .collect();
        let mut last_waiting_log: Option<tokio::time::Instant> = None;

        // Holding state while withholding the vote means an earlier catch-up
        // was interrupted; the group exists, so there is nothing to decide.
        let mut why = "the raft group exists";
        let resumed = self.member.holds_state().unwrap_or(true);
        if !resumed {
            let mut mark = match self.mark().await {
                Ok(mark) => mark,
                Err(err) => {
                    tracing::error!(error = %err, "cannot read this member's forming mark");
                    return;
                }
            };
            let forming = Forming {
                member: self.id,
                members: peers.keys().copied().collect(),
            };
            loop {
                let mut answers = BTreeMap::new();
                for (id, base) in &others {
                    let answer = probe(&clients, self.id, *id, base.as_deref()).await;
                    answers.insert(*id, answer);
                }
                let due = last_waiting_log.is_none_or(|at| at.elapsed() >= WAITING_LOG_INTERVAL);
                match decide(&answers, &waived, peers.len(), mark) {
                    Decision::Exists => break,
                    Decision::Lost if mark.reached => {
                        why = "this member recorded that it reached the vote, and its raft \
                               log is blank: the log was lost";
                        break;
                    }
                    Decision::Lost => {
                        why = "a member recorded that this one set out to form the group, and \
                               this one holds no mark of it: its volume was lost";
                        break;
                    }
                    Decision::Form(answered) if initial == InitialClusterState::New => {
                        // Mark, then record, then vote: each on disk before
                        // the next.
                        if !mark.forming {
                            if let Err(err) = self.member.mark_forming().await {
                                tracing::error!(
                                    error = %err,
                                    "could not write the forming mark; not forming"
                                );
                                return;
                            }
                            mark.forming = true;
                        }
                        let mut waiting = Vec::new();
                        for (id, base) in &others {
                            // A waived slot that did not answer is not asked.
                            if let (true, Some(base)) = (answered.contains(id), base)
                                && let Err(why) = announce(&clients, *id, base, &forming).await
                            {
                                waiting.push(format!("member {id} {why}"));
                            }
                        }
                        if waiting.is_empty() {
                            self.form_group(peers).await;
                            return;
                        }
                        if due {
                            tracing::warn!(
                                ?waiting,
                                "not forming the raft group yet: every member that answered \
                                 must record that this member set out to form it, before this \
                                 member votes"
                            );
                            last_waiting_log = Some(tokio::time::Instant::now());
                        }
                    }
                    Decision::Form(_) if due => {
                        tracing::warn!(
                            members = peers.len(),
                            "every raft member is empty and none holds the group; not forming \
                             a new one. If this is the cluster's first start, set \
                             FELIX_RAFT_INITIAL_CLUSTER_STATE=new; if volumes were lost, restore \
                             them or recover from an export"
                        );
                        last_waiting_log = Some(tokio::time::Instant::now());
                    }
                    Decision::Wait(waiting) if due => {
                        tracing::warn!(
                            ?waiting,
                            "not forming the raft group: a first start needs every configured \
                             member to answer and be empty, and no member reports a group to \
                             catch up with"
                        );
                        last_waiting_log = Some(tokio::time::Instant::now());
                    }
                    Decision::Form(_) | Decision::Wait(_) => {}
                }
                tokio::time::sleep(RETRY_INTERVAL).await;
            }
        }
        self.drop_waiver(why);
        self.learn_floor(&clients, &others, resumed).await;
        let others: Vec<(NodeId, String)> = others
            .into_iter()
            .filter_map(|(id, base)| Some((id, base?)))
            .collect();
        self.claim_slot(&others).await;
        tracing::info!(
            why,
            "catching up with a raft leader before this member votes"
        );
        self.catch_up(&clients, &others).await;
    }

    /// The last step of forming: the vote. Call only once every member that
    /// answered has recorded this one.
    async fn form_group(&self, peers: BTreeMap<NodeId, String>) {
        // The waiver goes first, so it can never outlive the start it was
        // written for. A crash after this leaves an empty member with no
        // waiver, and the operator writes it again.
        match waiver::remove(&self.data_dir) {
            Ok(true) => tracing::warn!("forming the raft group under the form-without waiver"),
            Ok(false) => {}
            Err(err) => {
                tracing::error!(error = %err, "could not remove the form-without waiver; not forming");
                return;
            }
        }
        // Cleared before initialize writes anything: a crash in between
        // leaves an empty member, which simply decides again.
        if let Err(err) = self.member.set_vote_withheld(false).await {
            tracing::error!(error = %err, "could not record that this member may vote");
            return;
        }
        #[cfg(test)]
        if let Some(stopped) = self.faults.stop_before_initialize {
            stopped.fetch_add(1, Ordering::SeqCst);
            return;
        }
        // A peer may have initialized first with the same configuration;
        // openraft reports that as an error, and this member resumes.
        if let Err(err) = self.initialize(peers).await {
            tracing::info!(error = %err, "raft group not initialized here (a peer was first)");
        }
        // After initialize, so a crash before it leaves a blank log without
        // the flag and the member forms again: it has not voted. A crash
        // after initialize leaves a log, and the next start writes the flag.
        // Votes are still refused here.
        if let Err(err) = self.member.mark_reached().await {
            tracing::error!(error = %err, "could not record that this member reached the vote");
            return;
        }
        self.allow_votes();
    }

    /// Whether this member answers a leader in `term`. Always, once it may
    /// vote. Before that it has forgotten which terms it promised, so it
    /// answers only a leader at or above the floor [`Self::learn_floor`]
    /// set, and no leader before the floor is known. A leader it did not
    /// answer counts it for nothing.
    ///
    /// It also answers no leader until a leader has committed the membership
    /// that records its new incarnation. Answered sooner, it could help commit
    /// that very entry while a member that missed it still counts the older
    /// process of this id (`FelixRaftPlacementSameIdGhostClaimCounts.cfg`).
    pub(super) fn serves_leader(&self, term: u64) -> bool {
        self.may_vote.load(Ordering::SeqCst)
            || (term >= self.floor.load(Ordering::SeqCst) && self.claimed.load(Ordering::SeqCst))
    }

    /// Ask every other member for its term until each one answers, and set
    /// the floor to the highest. A term this member promised before it lost
    /// its volume is held by the quorum it promised it with, so the floor
    /// is at least that term. A member that withholds its vote too says so:
    /// it promised nothing since its own loss, so it proves nothing, and
    /// waiting on it would leave two empty members stranded on each other.
    /// Its term still raises the floor. It took that term from a leader it
    /// served, and past the tolerance it may be the only member left that
    /// knows the leader existed: without it, a waived member could serve a
    /// deposed leader that then commits over that leader's entries (#2824).
    /// Silence is not an answer: a member that is down may be the only one
    /// that knows a term this member promised.
    ///
    /// Withheld answers prove the floor only within the group's failure
    /// tolerance ([`super::floor`]). Past it the member blocks until enough
    /// members report a term, a withheld member finishing its catch-up
    /// included, or an operator waives the members it waits on. A member
    /// `resumed` from an interrupted catch-up skips the block: everything
    /// it stored since its wipe came from a leader at or above the floor it
    /// learned then, so its stored vote already refuses older leaders, and
    /// blocking it would strand the member it was the proof for.
    async fn learn_floor(
        &self,
        clients: &PeerClients,
        others: &[(NodeId, Option<String>)],
        resumed: bool,
    ) {
        let mut last_waiting_log: Option<tokio::time::Instant> = None;
        loop {
            let mut floor = 0;
            let mut with_terms = 0;
            let mut waiting = Vec::new();
            let mut withheld = BTreeSet::new();
            let mut untold = Vec::new();
            for (id, base) in others {
                match term_of(clients, *id, base.as_deref()).await {
                    Ok(Reported::Voting(term)) => {
                        floor = floor.max(term);
                        with_terms += 1;
                    }
                    Ok(Reported::Withheld(term)) => {
                        withheld.insert(*id);
                        match term {
                            Some(term) => floor = floor.max(term),
                            None => untold.push(*id),
                        }
                    }
                    Err(why) => waiting.push(format!("member {id}: {why}")),
                }
            }
            let members = others.len() + 1;
            // Within the tolerance the reporters prove the floor without a
            // withheld member's term. Past it a waiver may lean on that term,
            // so an older build that does not give it is waited on.
            if !resumed && !super::floor::proven(members, with_terms) {
                waiting.extend(untold.iter().map(|id| {
                    format!(
                        "member {id}: it withholds its vote on a build that does not give its \
                         term, which the floor needs past the failure tolerance"
                    )
                }));
            }
            let due = last_waiting_log.is_none_or(|at| at.elapsed() >= WAITING_LOG_INTERVAL);
            if waiting.is_empty() {
                match self.floor_gate.judge(
                    members,
                    &withheld,
                    with_terms,
                    resumed,
                    self.floor_report_after,
                ) {
                    Verdict::Proven => {
                        self.floor.store(floor, Ordering::SeqCst);
                        tracing::info!(floor, ?withheld, "the raft members proved the floor");
                        return;
                    }
                    Verdict::Waived(waiver) => {
                        self.floor.store(floor, Ordering::SeqCst);
                        tracing::error!(
                            floor,
                            lost = ?waiver.members,
                            reason = waiver.reason,
                            "serving raft leaders past the failure tolerance under an operator \
                             waiver: acknowledged writes held only by the lost members may be lost"
                        );
                        return;
                    }
                    Verdict::Blocked { report: true } => tracing::error!(
                        ?withheld,
                        with_terms,
                        members,
                        "this member and the withheld members lost their raft state, and too few \
                         members report a term to prove which leaders are safe to serve: blocked. \
                         It resolves when a withheld member finishes catching up; if they are \
                         lost for good, waive them on the bootstrap listener (raft/waive-lost)"
                    ),
                    Verdict::Blocked { report: false } if due => {
                        tracing::warn!(
                            ?withheld,
                            with_terms,
                            members,
                            "too few raft members report a term to prove the floor; waiting"
                        );
                        last_waiting_log = Some(tokio::time::Instant::now());
                    }
                    Verdict::Blocked { .. } => {}
                }
            } else if due {
                tracing::warn!(
                    ?waiting,
                    "this member lost its raft state and answers no leader until every other \
                     member reports its term or that it withholds its vote: a member that is down \
                     may hold a term this one promised and forgot"
                );
                last_waiting_log = Some(tokio::time::Instant::now());
            }
            tokio::time::sleep(RETRY_INTERVAL).await;
        }
    }

    /// Accept an operator's waiver for the floor block, if this member is
    /// blocked and `members` names every member the block waits on. The
    /// members must be configured peers other than this one. Called from the
    /// bootstrap listener only: no peer may accept a loss for another.
    pub(crate) fn waive_lost(
        &self,
        members: BTreeSet<NodeId>,
        reason: String,
    ) -> Result<(), String> {
        let waiver = Waiver { members, reason };
        if waiver.members.is_empty() {
            return Err("name at least one lost member".to_string());
        }
        let configured = self.configured.get().cloned().unwrap_or_default();
        if let Some(bad) = waiver
            .members
            .iter()
            .find(|id| **id == self.id || !configured.contains(id))
        {
            return Err(format!("member {bad} is not another configured member"));
        }
        self.floor_gate.waive(waiver.clone())?;
        tracing::warn!(
            lost = ?waiver.members,
            reason = waiver.reason,
            "operator waived the raft floor block"
        );
        Ok(())
    }

    async fn catch_up(&self, clients: &PeerClients, others: &[(NodeId, String)]) {
        loop {
            let mut target = None;
            for (id, base) in others {
                let url = format!("{base}{}", super::peer_route("catch-up-target"));
                let Ok(client) = clients.to(*id) else {
                    continue;
                };
                if let Ok(response) = client.get(url).send().await
                    && response.status().is_success()
                    && let Ok(answer) = response.json::<CatchUpTarget>().await
                {
                    target = Some(answer.index);
                    break;
                }
            }
            let Some(target) = target else {
                tokio::time::sleep(RETRY_INTERVAL).await;
                continue;
            };
            let deadline = tokio::time::Instant::now() + CATCH_UP_WAIT;
            while tokio::time::Instant::now() < deadline {
                let applied = self
                    .raft
                    .metrics()
                    .borrow_watched()
                    .last_applied
                    .map(|log_id| log_id.index)
                    .unwrap_or(0);
                if applied >= target {
                    if let Err(err) = self.member.mark_reached().await {
                        tracing::error!(error = %err, "could not record that this member reached the vote");
                        return;
                    }
                    if let Err(err) = self.member.set_vote_withheld(false).await {
                        tracing::error!(error = %err, "could not record that this member may vote");
                        return;
                    }
                    self.allow_votes();
                    tracing::info!(applied, "caught up with the raft group; voting again");
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }

    fn allow_votes(&self) {
        self.may_vote.store(true, Ordering::SeqCst);
        self.raft.runtime_config().elect(true);
        self.keep_incarnation_recorded();
    }

    fn keep_incarnation_recorded(&self) {
        let handle = self.clone();
        tokio::spawn(async move { handle.record_incarnation().await });
    }

    /// The leader's side of a rejoin: its last log index, but only once a
    /// quorum has confirmed it still leads. A deposed leader's answer could
    /// be short of what the group committed without it.
    pub(super) async fn catch_up_target(&self) -> Option<CatchUpTarget> {
        if !self.confirm_leadership().await {
            return None;
        }
        let index = self.raft.metrics().borrow_watched().last_log_index?;
        Some(CatchUpTarget { index })
    }

    /// Refuse to add member `id` at `addr` when it cannot apply what the
    /// group already depends on ([`super::AppStateMachine::join_floor`]).
    /// Added anyway, it would refuse those entries while the others apply
    /// them, and the two would diverge. Once there is a floor, a member that
    /// does not answer is refused too: nothing says it meets it.
    ///
    /// Read behind a fresh read-index on every join, not the term's cached
    /// barrier, so the floor holds every level the log committed so far,
    /// this term's included.
    pub(super) async fn admit(&self, id: NodeId, addr: &str) -> anyhow::Result<()> {
        if !self.confirm_leadership_within(self.write_timeout).await {
            anyhow::bail!("not the raft leader, or could not confirm it; retry on the leader");
        }
        let floor = self.app.join_floor();
        if floor == 0 {
            return Ok(());
        }
        let base = self
            .peer_url(Some(id), Some(addr))
            .ok_or_else(|| anyhow::anyhow!("no address for raft member {id}"))?;
        match self.probe_version(id, &base).await {
            Some(version) if version >= floor => Ok(()),
            Some(version) => anyhow::bail!(
                "raft member {id} supports metadata version {version}, but the group is at \
                 {floor}; upgrade it to a release at metadata version {floor} or later before \
                 adding it"
            ),
            None => anyhow::bail!(
                "raft member {id} did not report its metadata version, and the group is at \
                 {floor}; start it on a release at metadata version {floor} or later before \
                 adding it"
            ),
        }
    }

    /// What this member's peers are told ([`super::RaftMember::standing`]).
    #[cfg(test)]
    pub(super) async fn standing(&self) -> anyhow::Result<Standing> {
        self.peer().standing().await
    }

    /// A peer's side of forming: record that `forming.member` set out to
    /// form the group, on disk before this returns. Whatever this member's
    /// own state is, it records; the forming member votes on the strength
    /// of it.
    ///
    /// Refused when the group it names is not the one this member is
    /// configured with: members initialized with different groups can
    /// split.
    pub(super) async fn record_forming(&self, forming: &Forming) -> Result<(), NotRecorded> {
        let Forming { member, members } = forming;
        if *member == self.id || !members.contains(member) {
            return Err(NotRecorded::Refused(format!(
                "member {member} is not another member of the group {members:?}"
            )));
        }
        // Before this member knows its own group it cannot tell another
        // group's member from its own, so it records nobody.
        let Some(configured) = self.configured.get() else {
            return Err(NotRecorded::Failed(anyhow::anyhow!(
                "this member has not entered the group yet"
            )));
        };
        if configured != members {
            return Err(NotRecorded::Refused(format!(
                "member {member} would form the group {members:?}, and this member is \
                 configured with {configured:?}; FELIX_RAFT_PEERS must name the same members \
                 everywhere"
            )));
        }
        self.member
            .record_formed(*member)
            .await
            .map_err(NotRecorded::Failed)
    }
}

#[cfg(test)]
mod tests;

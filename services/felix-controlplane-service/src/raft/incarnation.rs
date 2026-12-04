//! Member incarnations: which data directory speaks for a member id.
//!
//! A member id alone cannot tell a member apart from an older process of
//! the same id that is still running after its volume was replaced. Both
//! would vote and acknowledge appends as that member, each from its own
//! history, and a committed write could be lost. So every data directory
//! gets an incarnation when it is created, the membership records the one
//! that speaks for each member ([`super::types::MemberNode`]), and:
//!
//! - every Raft RPC names the incarnation it is meant for, and a process of
//!   another incarnation answers 503, so its vote or acknowledgement never
//!   counts ([`require_incarnation`]);
//! - every Raft RPC names its sender's incarnation, and the receiver
//!   refuses any other than the one its membership records for the sender.
//!   Once its membership records any incarnation it also refuses a Raft RPC
//!   that names none, which only a build before incarnations sends;
//! - a member whose volume was lost claims its slot from a leader at or
//!   above its floor, which writes one membership entry with the same
//!   voters and the new incarnation, retiring the old one. Until the leader
//!   has committed it, the claimant answers no leader, so the entry commits
//!   on the members that kept their volumes.
//!
//! A member whose slot holds no incarnation (a group formed before this, a
//! freshly formed group, a new learner) records its own the same way, while
//! voting. That only fills an empty slot, and waits until every voter runs
//! a build that serves claims: an older one would drop the record when it
//! re-replicates the membership. See `docs/metadata-raft-design.md`,
//! "Member incarnations".
use std::collections::BTreeMap;

use openraft::async_runtime::WatchReceiver;
use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use super::types::MemberNode;
use super::{NodeId, RaftHandle, RaftMember};

/// Carries the sender's `<member id>:<incarnation>:<claims>` on every Raft
/// RPC. `claims` is the slot's claim count when the sender's membership
/// records its incarnation, and 0 otherwise.
pub const INCARNATION_HEADER: &str = "x-felix-raft-incarnation";

/// Carries the incarnation a Raft RPC is meant for, when the sender's
/// membership records one.
pub const TARGET_INCARNATION_HEADER: &str = "x-felix-raft-target-incarnation";

/// The file in the data directory that holds its incarnation.
const FILE: &str = "raft-incarnation";

/// How long one claim waits on a member.
const CLAIM_TIMEOUT: Duration = Duration::from_secs(5);
const CLAIM_RETRY: Duration = Duration::from_millis(200);
/// How often a voting member checks that its slot records its incarnation.
const RECORD_RETRY: Duration = Duration::from_secs(1);

/// This data directory's incarnation, made on its first start and kept.
///
/// A directory without one, new or from a build before incarnations, gets
/// one here. It is on disk before this returns: a member that had its
/// incarnation recorded and then forgot it would refuse every leader.
pub(super) fn load_or_create(dir: &std::path::Path) -> anyhow::Result<String> {
    use anyhow::Context;
    let path = dir.join(FILE);
    match std::fs::read_to_string(&path) {
        Ok(text) => {
            let text = text.trim();
            anyhow::ensure!(
                text.len() == 32 && text.bytes().all(|b| b.is_ascii_hexdigit()),
                "{} does not hold an incarnation",
                path.display()
            );
            return Ok(text.to_string());
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err).with_context(|| format!("read {}", path.display())),
    }
    let incarnation = hex::encode(rand::random::<[u8; 16]>());
    let partial = dir.join(format!("{FILE}.partial"));
    {
        use std::io::Write;
        let mut file = std::fs::File::create(&partial)
            .with_context(|| format!("create {}", partial.display()))?;
        file.write_all(incarnation.as_bytes())?;
        file.sync_all()?;
    }
    std::fs::rename(&partial, &path).with_context(|| format!("write {}", path.display()))?;
    std::fs::File::open(dir)
        .and_then(|dir| dir.sync_all())
        .with_context(|| format!("sync {}", dir.display()))?;
    tracing::info!(
        incarnation,
        "this raft data directory has a new incarnation"
    );
    Ok(incarnation)
}

/// Refuse a Raft RPC meant for another incarnation of this member, or sent
/// by an incarnation other than the one this member's membership records
/// for the sender. Both answer like an unreachable member, so the sender
/// counts nothing from this process.
///
/// A request without a target incarnation is served: the sender's
/// membership records none for this member yet. One without a sender
/// incarnation is served only while this member's membership records none
/// at all, which lasts until every voter runs a build that sends it.
pub(super) async fn require_incarnation(
    State(member): State<RaftMember>,
    request: Request,
    next: Next,
) -> Response {
    let headers = request.headers();
    if let Some(target) = headers.get(TARGET_INCARNATION_HEADER)
        && target.as_bytes() != member.state.incarnation.as_bytes()
    {
        return refused(
            "target",
            format!(
                "this is incarnation {} of raft member {}, not the one the request is for",
                member.state.incarnation, member.id
            ),
        );
    }
    let sender = headers
        .get(INCARNATION_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_sender);
    if let Some(node) = member.node() {
        match sender {
            Some((sender, incarnation, claims)) => {
                if let Some(why) = node.refuses_sender(sender, incarnation, claims) {
                    return refused("sender", why);
                }
            }
            None if is_raft_rpc(request.uri().path()) && node.records_incarnations() => {
                return refused(
                    "unnamed",
                    "the request names no sender incarnation, and this raft group records them"
                        .into(),
                );
            }
            None => {}
        }
    }
    next.run(request).await
}

/// `<member id>:<incarnation>[:<claims>]`. A count left out is 0.
fn parse_sender(value: &str) -> Option<(NodeId, &str, u64)> {
    let (id, rest) = value.split_once(':')?;
    let (incarnation, claims) = match rest.split_once(':') {
        Some((incarnation, claims)) => (incarnation, claims.parse().ok()?),
        None => (rest, 0),
    };
    Some((id.parse().ok()?, incarnation, claims))
}

/// The sender header of this member's Raft RPCs. The claim count follows
/// its membership ([`RaftHandle::advertise_claims`]).
pub(super) struct Sender {
    prefix: String,
    claims: std::sync::atomic::AtomicU64,
}

impl Sender {
    pub(super) fn new(id: NodeId, incarnation: &str) -> Self {
        Self {
            prefix: format!("{id}:{incarnation}"),
            claims: Default::default(),
        }
    }

    pub(super) fn header(&self) -> String {
        format!("{}:{}", self.prefix, self.claims.load(Ordering::SeqCst))
    }
}

/// The routes openraft's network sends, which carry the sender header.
fn is_raft_rpc(path: &str) -> bool {
    ["append-entries", "vote", "install-snapshot"]
        .iter()
        .any(|route| path == super::peer_route(route))
}

fn refused(reason: &'static str, why: String) -> Response {
    metrics::counter!("felix_meta_raft_peer_rejected_total", "reason" => "incarnation")
        .increment(1);
    tracing::warn!(
        reason,
        why,
        "raft peer request for another incarnation refused"
    );
    (StatusCode::SERVICE_UNAVAILABLE, why).into_response()
}

/// A member asks the leader to record `incarnation` in its slot.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct Claim {
    pub(super) member: NodeId,
    pub(super) incarnation: String,
    /// The lowest term the claimant answers. A leader below it may be
    /// deposed without knowing, and its entry cut.
    pub(super) floor: u64,
    /// The claimant lost its volume and may replace the incarnation the
    /// slot records. Otherwise the claim only fills a slot that records
    /// none, so an older process still running cannot take its slot back.
    #[serde(default)]
    pub(super) replaces: bool,
}

/// What a membership records for one member ([`RaftHandle::recorded_incarnation`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedIncarnation {
    /// The incarnation that speaks for the member; `None` until recorded.
    pub current: Option<String>,
    /// The incarnations it replaced, which no member answers.
    pub retired: Vec<String>,
}

/// The leader's answer to a [`Claim`].
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Taken {
    /// A committed membership records the incarnation.
    Done,
    /// Not now: this member does not lead, leads below the floor, or the
    /// entry did not commit. Ask again, of whoever leads.
    Retry(String),
    /// Never: the incarnation was retired, the member is not in the group,
    /// or a leader was asked to replace its own.
    Refused(String),
}

/// The slot a claim writes, and the log id of the membership it was built
/// from.
#[derive(Debug)]
struct PlannedClaim {
    next: MemberNode,
    read_at: Option<super::types::LogId>,
}

/// What sending a claim around the group came to.
#[derive(Debug)]
enum Sent {
    Taken,
    Refused(String),
    Retry,
}

/// Whether the voters run a build that serves claims.
#[derive(Debug, PartialEq, Eq)]
enum Serving {
    All,
    /// A voter answered that it does not: a build before incarnations.
    Older,
    /// A voter did not answer.
    Unknown,
}

impl RaftHandle {
    /// This data directory's incarnation.
    pub fn incarnation(&self) -> &str {
        &self.member.incarnation
    }

    /// What this member's latest membership, committed or not, records for
    /// member `id`. `None` when `id` is not a member.
    pub fn recorded_incarnation(&self, id: NodeId) -> Option<RecordedIncarnation> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let node = metrics.membership_config.membership().get_node(&id)?;
        Some(RecordedIncarnation {
            current: node.incarnation.clone(),
            retired: node.retired.clone(),
        })
    }

    /// Why this member refuses requests from `incarnation` of `member`,
    /// which says its slot had `claims` claims when it was recorded: this
    /// member's latest membership records another incarnation for the slot,
    /// at that count or later. A higher count is a claim this member has
    /// not applied yet, and is served. `None` when served.
    pub(super) fn refuses_sender(
        &self,
        member: NodeId,
        incarnation: &str,
        claims: u64,
    ) -> Option<String> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let node = metrics.membership_config.membership().get_node(&member)?;
        if node.retired.iter().any(|old| old == incarnation) {
            return Some(format!(
                "incarnation {incarnation} of raft member {member} was replaced"
            ));
        }
        match &node.incarnation {
            Some(current) if current != incarnation && claims <= node.claims => Some(format!(
                "raft member {member} is incarnation {current}, not {incarnation}"
            )),
            _ => None,
        }
    }

    /// Whether this member's latest membership records any incarnation.
    pub(super) fn records_incarnations(&self) -> bool {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        metrics
            .membership_config
            .membership()
            .nodes()
            .any(|(_, node)| node.incarnation.is_some())
    }

    /// The leader's side of a claim. A claim for an incarnation the
    /// committed membership already records is answered `Done` again, so a
    /// claimant whose answer was lost, or whose leader was deposed after
    /// the commit, asks again and learns it.
    pub(super) async fn take_claim(&self, claim: &Claim) -> Taken {
        let (term, planned) = match self.plan_claim(claim) {
            Ok(planned) => planned,
            Err(taken) => return taken,
        };
        // Behind the term's barrier, like any membership change.
        if !self.await_own_blank(term, CLAIM_TIMEOUT).await {
            return Taken::Retry("leadership not confirmed".into());
        }
        self.record_claim(claim, planned).await
    }

    /// Check `claim` against this leader's latest membership and build the
    /// slot it would write. `Err` is the answer when there is nothing to
    /// write.
    fn plan_claim(&self, claim: &Claim) -> Result<(u64, PlannedClaim), Taken> {
        let (term, stored) = {
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow_watched();
            if self.is_stopped() || metrics.current_leader != Some(self.id) {
                return Err(Taken::Retry("not the raft leader".into()));
            }
            (metrics.current_term, metrics.membership_config.clone())
        };
        if term < claim.floor {
            return Err(Taken::Retry(format!(
                "this leader's term {term} is below the claimant's floor {}",
                claim.floor
            )));
        }
        let Some(node) = stored.membership().get_node(&claim.member).cloned() else {
            return Err(Taken::Refused(format!(
                "member {} is not in the group",
                claim.member
            )));
        };
        if node.incarnation.as_deref() == Some(claim.incarnation.as_str()) {
            let applied = self.raft.metrics().borrow_watched().last_applied;
            return Err(
                match stored.log_id().is_some() && *stored.log_id() <= applied {
                    true => Taken::Done,
                    false => {
                        Taken::Retry("the membership that records it has not committed".into())
                    }
                },
            );
        }
        if node.retired.contains(&claim.incarnation) {
            return Err(Taken::Refused(format!(
                "incarnation {} of member {} was replaced",
                claim.incarnation, claim.member
            )));
        }
        if claim.member == self.id && node.incarnation.is_some() {
            return Err(Taken::Refused(
                "the leader's own incarnation is not replaced".into(),
            ));
        }
        if let Some(current) = &node.incarnation
            && !claim.replaces
        {
            return Err(Taken::Refused(format!(
                "member {} is incarnation {current}; only a member that lost its volume \
                 replaces it",
                claim.member
            )));
        }
        let mut next = node;
        if let Some(old) = next.incarnation.take() {
            next.retired.push(old);
        }
        next.incarnation = Some(claim.incarnation.clone());
        next.claims += 1;
        Ok((
            term,
            PlannedClaim {
                next,
                read_at: *stored.log_id(),
            },
        ))
    }

    /// Write the slot [`Self::plan_claim`] built, as one entry with the same
    /// voters. It returns once committed.
    async fn record_claim(&self, claim: &Claim, planned: PlannedClaim) -> Taken {
        let retired = planned.next.retired.clone();
        let change =
            openraft::ChangeMembers::SetNodes(BTreeMap::from([(claim.member, planned.next)]));
        // The slot was built from the membership at `read_at`. Any membership
        // entry since, such as another claim for the slot, fails this and the
        // claimant asks again, instead of being overwritten by a stale slot.
        let unchanged = openraft::Precondition::LastMembershipLogId {
            last_membership_log_id: planned.read_at,
        };
        match self
            .raft
            .change_membership_if(change, true, [unchanged])
            .await
        {
            Ok(_) => {
                tracing::info!(
                    member = claim.member,
                    incarnation = claim.incarnation,
                    ?retired,
                    "recorded a raft member's incarnation"
                );
                Taken::Done
            }
            Err(err) => {
                tracing::debug!(error = %err, "could not record a raft member's incarnation yet");
                Taken::Retry(format!("record the incarnation: {err}"))
            }
        }
    }

    /// Send `claim` to whichever member leads: this one, or each other
    /// member in turn, since a member that has not claimed yet answers no
    /// leader and may not know which one leads. `known` adds base URLs for
    /// members its membership does not name, as an empty member's does not.
    async fn send_claim(&self, claim: &Claim, known: &[(NodeId, String)]) -> Sent {
        if self.is_leader() {
            match self.take_claim(claim).await {
                Taken::Done => return Sent::Taken,
                Taken::Refused(why) => return Sent::Refused(why),
                Taken::Retry(_) => {}
            }
        }
        let mut peers: BTreeMap<NodeId, Option<String>> = self
            .peer_addrs
            .keys()
            .map(|id| (*id, self.peer_url(Some(*id), None)))
            .collect();
        {
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow_watched();
            for (id, node) in metrics.membership_config.membership().nodes() {
                peers.insert(*id, self.peer_url(Some(*id), Some(&node.addr)));
            }
        }
        for (id, base) in known {
            peers.entry(*id).or_insert_with(|| Some(base.clone()));
        }
        peers.remove(&self.id);
        for (id, base) in peers {
            let Some(base) = base else {
                continue;
            };
            let Ok(client) = self.forward.to(id) else {
                continue;
            };
            let sent = client
                .post(format!("{base}{}", super::peer_route("claim")))
                .header(super::TARGET_HEADER, id.to_string())
                .timeout(CLAIM_TIMEOUT)
                .json(claim)
                .send()
                .await;
            match sent {
                Ok(answer) if answer.status().is_success() => return Sent::Taken,
                Ok(answer) if answer.status() == reqwest::StatusCode::CONFLICT => {
                    return Sent::Refused(answer.text().await.unwrap_or_default());
                }
                Ok(_) | Err(_) => {}
            }
        }
        Sent::Retry
    }

    /// Ask every other voter, and each member in `known`, whether it serves
    /// claims. A build before incarnations answers 404, and would drop a
    /// recorded incarnation from any membership it re-replicates.
    async fn voters_serve_claims(&self, known: &[(NodeId, String)]) -> Serving {
        let mut voters: BTreeMap<NodeId, Option<String>> = BTreeMap::new();
        {
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow_watched();
            let membership = metrics.membership_config.membership();
            for id in membership.voter_ids() {
                let recorded = membership.get_node(&id).map(|node| node.addr.as_str());
                voters.insert(id, self.peer_url(Some(id), recorded));
            }
        }
        for (id, base) in known {
            voters.entry(*id).or_insert_with(|| Some(base.clone()));
        }
        voters.remove(&self.id);
        let mut serving = Serving::All;
        for (id, base) in voters {
            let (Some(base), Ok(client)) = (base, self.forward.to(id)) else {
                serving = Serving::Unknown;
                continue;
            };
            let answer = client
                .get(format!("{base}{}", super::peer_route("claim")))
                .header(super::TARGET_HEADER, id.to_string())
                .timeout(CLAIM_TIMEOUT)
                .send()
                .await;
            match answer {
                Ok(answer) if answer.status().is_success() => {}
                Ok(answer) if answer.status() == reqwest::StatusCode::NOT_FOUND => {
                    return Serving::Older;
                }
                Ok(_) | Err(_) => serving = Serving::Unknown,
            }
        }
        serving
    }

    /// The rejoin of a member that lost its volume: claim its slot for this
    /// directory's incarnation, from a leader at or above the floor, and
    /// answer leaders from then on. Call after the floor is learned and
    /// before the catch-up, so the catch-up target is past the claim.
    ///
    /// A leader deposed before the entry commits may have it cut, so the
    /// claim goes again, to whoever leads, until a committed membership
    /// records it. While a voter runs a build before incarnations, no claim
    /// is made and the member rejoins by id alone: that voter would drop the
    /// record. A voter that does not answer does not hold the rejoin back.
    pub(super) async fn claim_slot(&self, others: &[(NodeId, String)]) {
        let claim = Claim {
            member: self.id,
            incarnation: self.member.incarnation.to_string(),
            floor: self.floor.load(Ordering::SeqCst),
            replaces: true,
        };
        let mut logged = None::<tokio::time::Instant>;
        loop {
            if self.voters_serve_claims(others).await == Serving::Older {
                tracing::warn!(
                    "a raft voter runs a build without member incarnations; rejoining by member \
                     id alone"
                );
                break;
            }
            match self.send_claim(&claim, others).await {
                Sent::Taken => {
                    tracing::info!(
                        incarnation = claim.incarnation,
                        "the raft group records this member's new incarnation"
                    );
                    break;
                }
                Sent::Refused(why) if logged.is_none_or(|at| at.elapsed() >= RECORD_RETRY * 10) => {
                    tracing::error!(why, "the raft leader refused this member's incarnation");
                    logged = Some(tokio::time::Instant::now());
                }
                Sent::Refused(_) | Sent::Retry => {}
            }
            if self.is_stopped() {
                return;
            }
            tokio::time::sleep(CLAIM_RETRY).await;
        }
        self.claimed.store(true, Ordering::SeqCst);
    }

    /// Keep the sender header's claim count at the one this member's
    /// membership records with its incarnation, or 0 while it records
    /// another or none.
    pub(super) async fn advertise_claims(self) {
        let mut metrics = self.raft.metrics();
        loop {
            if self.is_stopped() {
                return;
            }
            let claims = metrics
                .borrow_and_update()
                .membership_config
                .membership()
                .get_node(&self.id)
                .filter(|node| node.incarnation.as_deref() == Some(&*self.member.incarnation))
                .map_or(0, |node| node.claims);
            self.sender.claims.store(claims, Ordering::SeqCst);
            if metrics.changed().await.is_err() {
                return;
            }
        }
    }

    /// A voting member records its incarnation in a slot that holds none:
    /// a group formed before incarnations, or one just formed or joined.
    /// Runs until the slot records one, and records nothing until every
    /// voter serves claims. A slot that records another
    /// incarnation is not claimed from a voting member: that is either an
    /// older process of a member that came back on a new volume, which must
    /// not take the slot back, or a directory that lost its incarnation
    /// file, which must be wiped and rejoin.
    pub(super) async fn record_incarnation(&self) {
        let mut warned = false;
        loop {
            if self.is_stopped() {
                return;
            }
            let recorded = {
                let metrics = self.raft.metrics();
                let metrics = metrics.borrow_watched();
                metrics
                    .membership_config
                    .membership()
                    .get_node(&self.id)
                    .map(|node: &MemberNode| node.incarnation.clone())
            };
            match recorded {
                Some(Some(recorded)) if *recorded == *self.member.incarnation => return,
                Some(Some(recorded)) => {
                    if !warned {
                        tracing::error!(
                            recorded,
                            own = %self.member.incarnation,
                            "the raft group records another incarnation for this member. Every \
                             member refuses this process: another process holds this member's \
                             slot, or this data directory lost its incarnation file and must be \
                             wiped and rejoin"
                        );
                        warned = true;
                    }
                }
                Some(None) => match self.voters_serve_claims(&[]).await {
                    Serving::All => {
                        let claim = Claim {
                            member: self.id,
                            incarnation: self.member.incarnation.to_string(),
                            floor: 0,
                            replaces: false,
                        };
                        self.send_claim(&claim, &[]).await;
                    }
                    Serving::Older => {
                        tracing::info!(
                            "a raft voter runs a build without member incarnations; recording \
                             this member's once every voter is upgraded"
                        );
                        tokio::time::sleep(RECORD_RETRY * 30).await;
                    }
                    Serving::Unknown => {}
                },
                // Not in the membership (yet): a learner being added.
                None => {}
            }
            tokio::time::sleep(RECORD_RETRY).await;
        }
    }
}

#[cfg(test)]
mod tests;

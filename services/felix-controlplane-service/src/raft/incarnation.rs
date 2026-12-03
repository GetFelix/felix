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
//! - every Raft RPC names its sender's incarnation, and one the receiver's
//!   membership retired is refused;
//! - a member whose volume was lost claims its slot from a leader at or
//!   above its floor, which writes one membership entry with the same
//!   voters and the new incarnation, retiring the old one. Until the leader
//!   has committed it, the claimant answers no leader, so the entry commits
//!   on the members that kept their volumes.
//!
//! A member whose slot holds no incarnation (a group formed before this, a
//! freshly formed group, a new learner) records its own the same way, while
//! voting. See `docs/metadata-raft-design.md`, "Member incarnations".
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

/// Carries the sender's `<member id>:<incarnation>` on every Raft RPC.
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
/// by an incarnation this member's membership retired. Both answer like an
/// unreachable member, so the sender counts nothing from this process.
///
/// A request without the headers is served: its sender predates
/// incarnations, or its membership records none for this member yet.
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
    if let Some((sender, incarnation)) = headers
        .get(INCARNATION_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(':'))
        && let Ok(sender) = sender.parse::<NodeId>()
        && let Some(node) = member.node()
        && node.retired(sender, incarnation)
    {
        return refused(
            "retired",
            format!("incarnation {incarnation} of raft member {sender} was replaced"),
        );
    }
    next.run(request).await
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

/// What sending a claim around the group came to.
#[derive(Debug)]
enum Sent {
    Taken,
    /// Every member answered, and none serves claims: an older build.
    Unsupported,
    Refused(String),
    Retry,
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

    /// Whether `incarnation` of `member` is one this member's membership
    /// retired.
    pub(super) fn retired(&self, member: NodeId, incarnation: &str) -> bool {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        metrics
            .membership_config
            .membership()
            .get_node(&member)
            .is_some_and(|node| node.retired.iter().any(|old| old == incarnation))
    }

    /// The leader's side of a claim. A claim for an incarnation the
    /// committed membership already records is answered `Done` again, so a
    /// claimant whose answer was lost, or whose leader was deposed after
    /// the commit, asks again and learns it.
    pub(super) async fn take_claim(&self, claim: &Claim) -> Taken {
        let (term, stored) = {
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow_watched();
            if self.is_stopped() || metrics.current_leader != Some(self.id) {
                return Taken::Retry("not the raft leader".into());
            }
            (metrics.current_term, metrics.membership_config.clone())
        };
        if term < claim.floor {
            return Taken::Retry(format!(
                "this leader's term {term} is below the claimant's floor {}",
                claim.floor
            ));
        }
        let Some(node) = stored.membership().get_node(&claim.member).cloned() else {
            return Taken::Refused(format!("member {} is not in the group", claim.member));
        };
        if node.incarnation.as_deref() == Some(claim.incarnation.as_str()) {
            let applied = self.raft.metrics().borrow_watched().last_applied;
            return match stored.log_id().is_some() && *stored.log_id() <= applied {
                true => Taken::Done,
                false => Taken::Retry("the membership that records it has not committed".into()),
            };
        }
        if node.retired.contains(&claim.incarnation) {
            return Taken::Refused(format!(
                "incarnation {} of member {} was replaced",
                claim.incarnation, claim.member
            ));
        }
        if claim.member == self.id && node.incarnation.is_some() {
            return Taken::Refused("the leader's own incarnation is not replaced".into());
        }
        // Behind the term's barrier, like any membership change: the
        // membership read above is then one the log committed.
        if !self.await_own_blank(term, CLAIM_TIMEOUT).await {
            return Taken::Retry("leadership not confirmed".into());
        }
        let mut next = node;
        if let Some(old) = next.incarnation.take() {
            next.retired.push(old);
        }
        next.incarnation = Some(claim.incarnation.clone());
        let retired = next.retired.clone();
        // One entry with the same voters. It returns once committed.
        let change = openraft::ChangeMembers::SetNodes(BTreeMap::from([(claim.member, next)]));
        match self.raft.change_membership(change, true).await {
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
        let (mut unsupported, mut others) = (0, 0);
        for (id, base) in peers {
            others += 1;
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
                Ok(answer) if answer.status() == reqwest::StatusCode::NOT_FOUND => unsupported += 1,
                Ok(answer) if answer.status() == reqwest::StatusCode::CONFLICT => {
                    return Sent::Refused(answer.text().await.unwrap_or_default());
                }
                Ok(_) | Err(_) => {}
            }
        }
        if others > 0 && unsupported == others {
            Sent::Unsupported
        } else {
            Sent::Retry
        }
    }

    /// The rejoin of a member that lost its volume: claim its slot for this
    /// directory's incarnation, from a leader at or above the floor, and
    /// answer leaders from then on. Call after the floor is learned and
    /// before the catch-up, so the catch-up target is past the claim.
    ///
    /// A leader deposed before the entry commits may have it cut, so the
    /// claim goes again, to whoever leads, until a committed membership
    /// records it. A group whose every member predates incarnations takes no
    /// claim, and the member rejoins by id alone.
    pub(super) async fn claim_slot(&self, others: &[(NodeId, String)]) {
        let claim = Claim {
            member: self.id,
            incarnation: self.member.incarnation.to_string(),
            floor: self.floor.load(Ordering::SeqCst),
        };
        let mut logged = None::<tokio::time::Instant>;
        loop {
            match self.send_claim(&claim, others).await {
                Sent::Taken => {
                    tracing::info!(
                        incarnation = claim.incarnation,
                        "the raft group records this member's new incarnation"
                    );
                    break;
                }
                Sent::Unsupported => {
                    tracing::warn!(
                        "no raft member records incarnations yet; rejoining by member id alone"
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

    /// A voting member records its incarnation in a slot that holds none:
    /// a group formed before incarnations, or one just formed or joined.
    /// Runs until the slot records one. A slot that records another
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
                Some(None) => {
                    let claim = Claim {
                        member: self.id,
                        incarnation: self.member.incarnation.to_string(),
                        floor: 0,
                    };
                    if let Sent::Unsupported = self.send_claim(&claim, &[]).await {
                        tracing::info!(
                            "no other raft member records incarnations yet; asking again later"
                        );
                        tokio::time::sleep(RECORD_RETRY * 30).await;
                    }
                }
                // Not in the membership (yet): a learner being added.
                None => {}
            }
            tokio::time::sleep(RECORD_RETRY).await;
        }
    }
}

#[cfg(test)]
mod tests;

//! `GET /backup/offsets`: the committed offset of every log of every shard
//! this broker leads, for `felixctl backup-point`.
//!
//! Read-only, like `/replication/halted` beside it, because this listener has
//! no authentication. It says how far each shard is committed and nothing
//! more; the records themselves are copied off the disk by the operator.
//! See `docs-site/src/content/docs/deployment/backup-and-restore.md`.

use std::sync::Arc;

use serde::Serialize;

use crate::shards::ShardKind;
use crate::shards::routing::IngressRouter;

/// What the route reads from.
#[derive(Clone)]
pub(crate) struct BackupOffsets {
    pub(crate) node_id: Option<String>,
    /// `None` on a broker with no cluster: it has no assignments, so it leads
    /// nothing a backup point could name.
    pub(crate) ingress: Option<Arc<IngressRouter>>,
}

impl BackupOffsets {
    /// Every led shard's offsets.
    pub(crate) async fn collect(&self) -> OffsetsResponse {
        let mut response = OffsetsResponse {
            node_id: self.node_id.clone(),
            shards: Vec::new(),
            raft_members: Vec::new(),
        };
        let Some(ingress) = &self.ingress else {
            return response;
        };
        // A Raft shard's point is the end of what its leader acknowledged
        // (the commit index, or a write answered before it), which is also
        // the index a restore cuts the copy to and a re-form plan reads as
        // the base's end. Every member is listed with its term, so the
        // collector can tell a deposed leader that has not heard yet from
        // the current one.
        let mut members = ingress.engine_backup_members();
        members.sort_by(|a, b| a.key.cmp(&b.key));
        for member in &members {
            let key = &member.key;
            response.raft_members.push(RaftMember {
                tenant_id: key.tenant_id.clone(),
                namespace: key.namespace.clone(),
                name: key.stream.clone(),
                shard: key.shard,
                kind: kind_name(key.kind),
                term: member.term,
                member: Voter::of(&member.member),
                voters: member
                    .voter_sets
                    .iter()
                    .map(|set| set.iter().map(Voter::of).collect())
                    .collect(),
                membership_at: member.membership_at.map(|at| [at.term, at.index.get()]),
            });
            if let Some(end) = member.committed_end {
                response.shards.push(ShardOffsets {
                    tenant_id: key.tenant_id.clone(),
                    namespace: key.namespace.clone(),
                    name: key.stream.clone(),
                    shard: key.shard,
                    kind: kind_name(key.kind),
                    generation: member.term,
                    incarnation: member.incarnation,
                    engine: Some("raft"),
                    end_term: member.end_term,
                    logs: LogOffsets {
                        records: end,
                        group_cursors: None,
                        group_dead_letters: None,
                        counters: None,
                    },
                });
            }
        }
        response
    }
}

/// The answer to `GET /backup/offsets`.
#[derive(Debug, Serialize)]
pub(crate) struct OffsetsResponse {
    node_id: Option<String>,
    shards: Vec<ShardOffsets>,
    /// Every Raft member held here, led or not, with its term.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    raft_members: Vec<RaftMember>,
}

#[derive(Debug, Serialize)]
struct RaftMember {
    tenant_id: String,
    namespace: String,
    name: String,
    shard: u32,
    kind: &'static str,
    term: u64,
    /// This member, as its group's membership names it.
    member: Voter,
    /// The voter sets of the last membership in the member's log: one, or
    /// two while a change is joint. Learners are in none.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    voters: Vec<Vec<Voter>>,
    /// `[term, index]` of the entry that membership is from.
    #[serde(skip_serializing_if = "Option::is_none")]
    membership_at: Option<[u64; 2]>,
}

/// A group member: a broker and the copy of the shard it holds.
#[derive(Debug, Serialize)]
struct Voter {
    broker: String,
    copy: u64,
}

impl Voter {
    fn of(member: &felix_replication::raft::MemberId) -> Self {
        Self {
            broker: member.broker.to_string(),
            copy: member.copy,
        }
    }
}

#[derive(Debug, Serialize)]
struct ShardOffsets {
    tenant_id: String,
    namespace: String,
    name: String,
    shard: u32,
    kind: &'static str,
    generation: u64,
    /// Which incarnation of the stream or cache the logs belong to, so a
    /// restore cuts that incarnation's directories. Left out when 0.
    #[serde(skip_serializing_if = "is_zero")]
    incarnation: u64,
    /// `raft` for a shard the Raft engine runs; `generation` is then the
    /// leader's term, and `records` one past the furthest entry it
    /// acknowledged: its commit index, or a write answered before it.
    #[serde(skip_serializing_if = "Option::is_none")]
    engine: Option<&'static str>,
    /// For a Raft shard, the term of the entry below `records`. A restore
    /// refuses a copy whose entry there is of another term.
    #[serde(skip_serializing_if = "Option::is_none")]
    end_term: Option<u64>,
    logs: LogOffsets,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// One past the last committed record of each log.
#[derive(Debug, Serialize)]
struct LogOffsets {
    records: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    group_cursors: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    group_dead_letters: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    counters: Option<u64>,
}

/// `GET /backup/offsets` on `source`.
pub(crate) fn router(source: BackupOffsets) -> axum::Router {
    axum::Router::new().route(
        "/backup/offsets",
        axum::routing::get(move || {
            let source = source.clone();
            async move { axum::Json(source.collect().await) }
        }),
    )
}

fn kind_name(kind: ShardKind) -> &'static str {
    match kind {
        ShardKind::Stream => "stream",
        ShardKind::Cache => "cache",
    }
}

#[cfg(test)]
mod tests;

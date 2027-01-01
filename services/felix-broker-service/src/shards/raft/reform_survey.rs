//! Re-form surveys: the control plane's questions about this broker's Raft
//! copies, polled and answered here because the control plane never calls a
//! broker (`docs/per-shard-raft.md`, "Re-forming a group").
//!
//! A `survey` is read-only: a copy is read from its directory without
//! opening, claiming or stopping it. A `stop`, sent once an operator applies
//! a plan, stops the member unless it leads and answers with a read taken
//! after the stop; a `start` is answered once the copy started the new
//! epoch ("Applying a plan"). Each answer carries the plan id and
//! round it was read for, so the control plane never plans with a read made
//! at older probes. A survey this broker cannot read is left unanswered,
//! which blocks the shard once its round times out.

use std::collections::BTreeSet;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::cluster::credential::NodeCredential;
use felix_replication::controlplane_link::ControlPlaneLink;
use felix_storage::raft_copy::{WireReport, WireStart};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::{RaftShards, ShardKey, ShardKind};

/// How often the control plane is asked for surveys.
pub(crate) const INTERVAL: Duration = Duration::from_secs(2);

/// How long a poll or an answer may take before the tick gives up on it.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// What a survey asks. A kind this build does not know is skipped, never
/// read as a plain survey.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SurveyKind {
    #[default]
    Survey,
    Stop,
    Start,
    #[serde(other)]
    Unknown,
}

/// One survey, as the control plane asks it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(crate) struct Survey {
    pub(crate) plan_id: String,
    #[serde(default)]
    pub(crate) kind: SurveyKind,
    pub(crate) round: u32,
    pub(crate) key: ShardKey,
    pub(crate) incarnation: u64,
    pub(crate) epoch: u64,
    pub(crate) probes: BTreeSet<u64>,
    /// For a `start`, this broker's part of the plan.
    #[serde(default)]
    pub(crate) start: Option<WireStart>,
}

/// This broker's part of an applied plan for one shard, from a `start`
/// survey.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlannedStart {
    pub(crate) incarnation: u64,
    /// The epoch the start begins.
    pub(crate) epoch: u64,
    pub(crate) start: WireStart,
}

#[derive(Debug, Deserialize)]
struct Surveys {
    surveys: Vec<Survey>,
}

#[derive(Debug, Serialize)]
struct Answer<'a> {
    plan_id: &'a str,
    kind: SurveyKind,
    round: u32,
    key: &'a ShardKey,
    report: WireReport,
    /// The fleet features this build reports. The control plane plans
    /// from these rather than this broker's node record, which a refused
    /// registration leaves stale.
    features: &'a BTreeSet<String>,
}

/// Reads this broker's report for a survey; `None` when it cannot speak
/// for the shard. Blocking: run off the async threads.
pub(crate) type Read = Arc<dyn Fn(&Survey) -> Option<WireReport> + Send + Sync>;

/// Stops this broker's copy for a `stop` survey and reads it after; `None`
/// when it cannot speak for the shard.
pub(crate) type Stop =
    Arc<dyn Fn(Survey) -> Pin<Box<dyn Future<Output = Option<WireReport>> + Send>> + Send + Sync>;

/// How often a refused report is logged as a warning.
const REFUSAL_WARN_EVERY: Duration = Duration::from_secs(60);

/// One tick: fetch the surveys owed and post every answer read, in one
/// request each way. Each answer carries `features`. Returns the status the
/// control plane refused the answers with, if it did: none of them counted,
/// so each shard asked about blocks once its round times out.
pub(crate) async fn tick<L: ControlPlaneLink>(
    link: &L,
    node_id: &str,
    bearer: Option<&str>,
    features: &BTreeSet<String>,
    read: Read,
    stop: Stop,
) -> Option<reqwest::StatusCode> {
    let asked =
        match tokio::time::timeout(REQUEST_TIMEOUT, link.reform_surveys(bearer, node_id)).await {
            // A control plane that predates surveys answers 404: nothing to do.
            Ok(Ok(answer)) if answer.status == reqwest::StatusCode::OK => {
                match answer.json::<Surveys>() {
                    Ok(asked) => asked.surveys,
                    Err(err) => {
                        tracing::debug!(error = %err, "unreadable re-form surveys");
                        return None;
                    }
                }
            }
            Ok(Ok(_)) | Ok(Err(_)) | Err(_) => return None,
        };
    let (stops, reads): (Vec<Survey>, Vec<Survey>) = asked
        .into_iter()
        .filter(|survey| survey.kind != SurveyKind::Unknown)
        .partition(|survey| survey.kind == SurveyKind::Stop);
    if stops.is_empty() && reads.is_empty() {
        return None;
    }
    let mut answers = Vec::new();
    // One at a time: each stop closes a member and syncs a marker.
    for survey in stops {
        if let Some(report) = stop(survey.clone()).await {
            answers.push((survey, report));
        }
    }
    if let Ok(read) = tokio::task::spawn_blocking(move || {
        reads
            .into_iter()
            .filter_map(|survey| read(&survey).map(|report| (survey, report)))
            .collect::<Vec<_>>()
    })
    .await
    {
        answers.extend(read);
    }
    if answers.is_empty() {
        return None;
    }
    let reports: Vec<Answer<'_>> = answers
        .iter()
        .map(|(survey, report)| Answer {
            plan_id: &survey.plan_id,
            kind: survey.kind,
            round: survey.round,
            key: &survey.key,
            report: report.clone(),
            features,
        })
        .collect();
    let body = serde_json::json!({ "reports": reports });
    match tokio::time::timeout(REQUEST_TIMEOUT, link.reform_reports(bearer, node_id, &body)).await {
        Ok(Ok(answer)) if answer.status == reqwest::StatusCode::OK => None,
        // The survey is asked again on the next tick while its round lasts.
        Ok(Ok(answer)) => Some(answer.status),
        Ok(Err(err)) => {
            tracing::debug!(error = %err, "could not send the re-form reports");
            None
        }
        Err(_) => {
            tracing::debug!("the re-form report timed out");
            None
        }
    }
}

impl RaftShards {
    /// How this broker answers surveys: its copy of each surveyed stream or
    /// cache shard, read from disk at the survey's probes, and whether its member
    /// leads the group at the surveyed incarnation and epoch.
    pub(crate) fn reform_reader(&self) -> Read {
        let broker = Arc::clone(&self.broker);
        let led: BTreeSet<(ShardKey, u64, u64)> = self
            .led_floors()
            .into_iter()
            .map(|led| (led.key, led.incarnation, led.epoch))
            .collect();
        let starts = Arc::clone(&self.reform_starts);
        let starts_version = Arc::clone(&self.reform_starts_version);
        Arc::new(move |survey: &Survey| {
            if survey.kind == SurveyKind::Start
                && let Some(start) = &survey.start
            {
                starts.lock().insert(
                    survey.key.clone(),
                    PlannedStart {
                        incarnation: survey.incarnation,
                        epoch: survey.epoch,
                        start: start.clone(),
                    },
                );
                starts_version.fetch_add(1, std::sync::atomic::Ordering::Release);
            }
            let dir = reform_dir(&broker, &survey.key, survey.incarnation)?;
            // Answered only once the start finished: the control plane does
            // not ask again after an answer, and the plan is held in memory
            // only, so a start cut after it wrote the epoch is finished by
            // the next survey's plan.
            if survey.kind == SurveyKind::Start
                && !felix_storage::raft_copy::started_in(&dir, survey.epoch).unwrap_or(false)
            {
                return None;
            }
            let leads = led.contains(&(survey.key.clone(), survey.incarnation, survey.epoch));
            read_report(&broker, &dir, survey, leads)
        })
    }

    /// How this broker answers `stop` surveys: [`Self::stop_for_reform`].
    pub(crate) fn reform_stopper(&self) -> Stop {
        let me = self.me.clone();
        Arc::new(move |survey: Survey| {
            let me = me.clone();
            Box::pin(async move { me.upgrade()?.stop_for_reform(&survey).await })
        })
    }

    /// Stop this broker's copy of the surveyed shard in the surveyed epoch,
    /// then answer with a read taken after the stop. A member that leads
    /// the epoch is left running and answers that it leads, which leaves
    /// the group alone. The `open` lock is held throughout, so no feed pass
    /// opens the member between the close and the marker; once the marker
    /// is synced an open is refused ([`OpenError::Stopped`]).
    ///
    /// [`OpenError::Stopped`]: felix_replication::raft::OpenError::Stopped
    pub(crate) async fn stop_for_reform(&self, survey: &Survey) -> Option<WireReport> {
        let key = &survey.key;
        let mut open = self.open.lock().await;
        let dir = reform_dir(&self.broker, key, survey.incarnation)?;
        let epoch = match felix_storage::raft_copy::group_epoch(&dir) {
            Ok(epoch) => epoch.unwrap_or(0),
            Err(err) => {
                tracing::warn!(shard = ?key, error = %err, "could not read the epoch of a Raft copy for a re-form");
                return Some(WireReport::unreadable(sanitize_copy_error(&dir, &err)));
            }
        };
        if epoch != survey.epoch {
            // Not the epoch asked about: stopping it could stop a group a
            // re-form already started.
            return None;
        }
        let member_here = open
            .get(key)
            .is_some_and(|member| member.incarnation == survey.incarnation);
        if member_here {
            // A leader still getting its term ready is a live leader too.
            if self.runtime.started_term(key).is_some() {
                return read_report(&self.broker, &dir, survey, true);
            }
            let member = open.remove(key)?;
            let handoff = self.handoff_for(key, None);
            self.close_with_stream(key, member, Some(handoff)).await;
        }
        let spacing = self.broker.durable_storage()?.config().index_spacing_bytes;
        let stopped = {
            let dir = dir.clone();
            tokio::task::spawn_blocking(move || {
                let read = felix_replication::raft::reform_report(
                    &dir,
                    spacing,
                    &BTreeSet::new(),
                    epoch,
                    false,
                )?;
                // `(term, index)` of the copy's last entry.
                let last = WireReport::from(&read).current.last.map(|(_, index)| index);
                felix_storage::raft_copy::stop(&dir, last)
            })
            .await
        };
        match stopped {
            Ok(Ok(())) => {
                tracing::info!(shard = ?key, epoch, "stopped a Raft copy for a re-form");
                drop(open);
                read_report(&self.broker, &dir, survey, false)
            }
            Ok(Err(err)) => {
                tracing::warn!(shard = ?key, error = %err, "could not stop a Raft copy for a re-form");
                Some(WireReport::unreadable(sanitize_copy_error(&dir, &err)))
            }
            Err(_) => None,
        }
    }
}

/// The directory of `key`'s copy at `incarnation`. A cache shard's copy
/// lives under the cache store's root, as `open_member` claims it.
pub(super) fn reform_dir(
    broker: &felix_broker::Broker,
    key: &ShardKey,
    incarnation: u64,
) -> Option<PathBuf> {
    let (tenant, namespace, name, shard) = (&key.tenant_id, &key.namespace, &key.stream, key.shard);
    match key.kind {
        ShardKind::Stream => broker
            .durable_storage()?
            .raft_dir(tenant, namespace, name, shard, incarnation)
            .ok(),
        ShardKind::Cache => broker
            .cache()
            .as_log_cache()?
            .raft_dir(tenant, namespace, name, shard, incarnation)
            .ok(),
    }
    .flatten()
}

/// Strip host filesystem paths from a copy read or stop error before sending
/// it to the control plane.
fn sanitize_copy_error(dir: &std::path::Path, err: &impl std::fmt::Display) -> String {
    let mut text = err.to_string();
    let dir_str = dir.display().to_string();
    if !dir_str.is_empty() {
        text = text.replace(&dir_str, "<copy>");
    }
    if let Some(parent) = dir.parent() {
        let parent_str = parent.display().to_string();
        if !parent_str.is_empty() && parent_str != "/" {
            text = text.replace(&parent_str, "<data-dir>");
        }
    }
    text
}

/// Read `dir`'s report at the survey's probes.
fn read_report(
    broker: &felix_broker::Broker,
    dir: &std::path::Path,
    survey: &Survey,
    leads: bool,
) -> Option<WireReport> {
    let spacing = broker.durable_storage()?.config().index_spacing_bytes;
    match felix_replication::raft::reform_report(dir, spacing, &survey.probes, survey.epoch, leads)
    {
        Ok(report) => Some(WireReport::from(&report)),
        Err(err) => {
            tracing::warn!(error = %err, shard = ?survey.key, "could not read the copy a re-form survey asks about");
            Some(WireReport::unreadable(sanitize_copy_error(dir, &err)))
        }
    }
}

/// Whether a failed report submission is transient and may succeed on the next
/// tick (for example a control-plane election returning 503 or rate limiting).
fn is_transient_report_failure(status: reqwest::StatusCode) -> bool {
    status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS
}

/// Log message for a failed report submission. Transient failures say the next
/// tick will retry rather than claiming a plan will block.
fn report_refusal_message(status: reqwest::StatusCode) -> &'static str {
    if is_transient_report_failure(status) {
        "the control plane could not record this broker's re-form reports; retrying on the next tick"
    } else {
        "the control plane refused this broker's re-form reports, so a plan that asks it will block"
    }
}

/// Answer the control plane's re-form surveys every [`INTERVAL`] until
/// `stop`.
pub(crate) async fn run<L: ControlPlaneLink>(
    shards: Arc<RaftShards>,
    link: L,
    node_id: String,
    credential: Option<NodeCredential>,
    stop: CancellationToken,
) {
    let features = crate::config::reported_features();
    let mut every = tokio::time::interval(INTERVAL);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut warned = None;
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = every.tick() => {}
        }
        let bearer = credential.as_ref().map(|credential| credential.bearer());
        let answer = tick(
            &link,
            &node_id,
            bearer.as_deref().map(String::as_str),
            &features,
            shards.reform_reader(),
            shards.reform_stopper(),
        );
        let refused = tokio::select! {
            () = stop.cancelled() => return,
            refused = answer => refused,
        };
        let Some(status) = refused else { continue };
        let message = report_refusal_message(status);
        if warned.is_none_or(|at: tokio::time::Instant| at.elapsed() >= REFUSAL_WARN_EVERY) {
            warned = Some(tokio::time::Instant::now());
            tracing::warn!(%status, "{message}");
        } else {
            tracing::debug!(%status, "{message}");
        }
    }
}

#[cfg(test)]
mod tests;

//! Sending the last census to the control plane
//! (`PUT /v1/nodes/{node_id}/tenant-key-census`), which keeps it per node
//! record for tenant key retirement. See "What a broker reports" in
//! `docs/tenant-key-retirement-design.md`.
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::{Behind, CensusReport, TenantKeyStore};
use crate::cluster::credential::NodeCredential;

/// Censuses the control plane refused (409).
const CENSUS_REFUSED_TOTAL: &str = "felix_tenant_keys_census_refused_total";

/// How often the last census is checked for one to send.
const CHECK_EVERY: Duration = Duration::from_secs(10);

/// How long a census the control plane did not take waits before it is
/// sent again unchanged: a control plane below metadata level 66, or one
/// that has not yet answered a `seq` this broker applied, takes it later.
const RESEND_REFUSED_AFTER: Duration = Duration::from_secs(60);

/// Where the census goes and who sends it.
pub(crate) struct Reporter {
    pub(crate) client: reqwest::Client,
    pub(crate) base_url: String,
    pub(crate) credential: Option<NodeCredential>,
    pub(crate) node_id: String,
    /// This process's registration, as (incarnation, `registered_at_millis`).
    pub(crate) registration: Box<dyn Fn() -> Option<(u64, u64)> + Send + Sync>,
    /// The storage id this process registered under.
    pub(crate) storage_id: Option<String>,
    /// Whether this broker offloads segments. The census does not count
    /// offloaded segments by version yet, so such a census is sent as
    /// incomplete: what it cannot see must block a retire.
    pub(crate) offloads: bool,
}

/// The body of a census report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct Body {
    incarnation: u64,
    registered_at_millis: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    storage_id: Option<String>,
    keys_seq: u64,
    complete: bool,
    older: Vec<Version>,
    unsure_tenants: Vec<String>,
    behind: Vec<Behind>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct Version {
    kid: String,
    keyrings: usize,
    offloaded: usize,
}

/// What to send for `report`, taken by the process registered as
/// `registration`. `None` while the census carries no `keys_seq`: one
/// taken before this process applied an answer says nothing the control
/// plane can date.
pub(crate) fn body(
    report: &CensusReport,
    registration: (u64, u64),
    reporter: &Reporter,
) -> Option<Body> {
    let (incarnation, registered_at_millis) = registration;
    Some(Body {
        incarnation,
        registered_at_millis,
        storage_id: reporter.storage_id.clone(),
        keys_seq: report.keys_seq?,
        complete: report.complete && !reporter.offloads,
        older: report
            .older
            .iter()
            .map(|older| Version {
                kid: older.kid.clone(),
                keyrings: older.keyrings,
                offloaded: 0,
            })
            .collect(),
        unsure_tenants: Vec::new(),
        behind: report.behind.clone(),
    })
}

/// Send each new census until `shutdown`: when it changed, after a new
/// registration (which clears the control plane's copy), and again after
/// [`RESEND_REFUSED_AFTER`] while one is not taken.
pub(crate) async fn report_censuses(
    store: Arc<TenantKeyStore>,
    reporter: Reporter,
    shutdown: CancellationToken,
) {
    let mut sent: Option<Body> = None;
    let mut refused_at: Option<tokio::time::Instant> = None;
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(CHECK_EVERY) => {}
        }
        // Stamped at send time, not when the census finished. Within one
        // process that is the same: a registration after the census is
        // this process again on the same disk, since a start on a replaced
        // or restored directory is a new process. A census from before it
        // still counts that disk.
        let Some(registration) = (reporter.registration)() else {
            continue;
        };
        let Some(report) = store.status.report().census else {
            continue;
        };
        let Some(next) = body(&report, registration, &reporter) else {
            continue;
        };
        let retry_due = refused_at.is_none_or(|at| at.elapsed() >= RESEND_REFUSED_AFTER);
        if sent.as_ref() == Some(&next) && (refused_at.is_none() || !retry_due) {
            continue;
        }
        match send(&reporter, &next).await {
            Ok(true) => refused_at = None,
            Ok(false) => {
                metrics::counter!(CENSUS_REFUSED_TOTAL).increment(1);
                refused_at = Some(tokio::time::Instant::now());
            }
            Err(err) => {
                tracing::debug!(error = %err, "tenant key census not sent; tried again later");
                continue;
            }
        }
        sent = Some(next);
    }
}

/// PUT `body`. True when the control plane took it, false when it refused
/// it (409, or 404 before the node's record exists).
async fn send(reporter: &Reporter, body: &Body) -> Result<bool> {
    let url = format!(
        "{}/v1/nodes/{}/tenant-key-census",
        reporter.base_url.trim_end_matches('/'),
        reporter.node_id
    );
    let request = reporter.client.put(url).json(body);
    let request = match &reporter.credential {
        Some(credential) => request.bearer_auth(credential.bearer()),
        None => request,
    };
    let response = request.send().await.context("tenant key census request")?;
    let status = response.status();
    if status.is_success() {
        return Ok(true);
    }
    let text = response.text().await.unwrap_or_default();
    if status == reqwest::StatusCode::CONFLICT || status == reqwest::StatusCode::NOT_FOUND {
        tracing::warn!(%status, body = %text, "the control plane refused the tenant key census");
        return Ok(false);
    }
    anyhow::bail!("tenant key census answered {status}: {text}")
}

#[cfg(test)]
mod tests;

//! A control-plane link that answers from a table, to show each caller needs
//! nothing but the trait.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use felix_replication::controlplane_link::{ControlPlaneLink, LinkResponse};
use reqwest::StatusCode;
use serde::Serialize;

/// Records the name of each call and answers it with the JSON set for that
/// name, or a 503 when none is set.
#[derive(Clone, Default)]
pub(crate) struct FakeLink {
    calls: Arc<Mutex<Vec<&'static str>>>,
    replies: Arc<Mutex<HashMap<&'static str, serde_json::Value>>>,
    statuses: Arc<Mutex<HashMap<&'static str, StatusCode>>>,
    floors: Arc<Mutex<Vec<Vec<felix_replication::controlplane_link::RaftFloor>>>>,
    copy_ids: Arc<Mutex<Vec<felix_replication::controlplane_link::RaftCopyId>>>,
    reform_reports: Arc<Mutex<Vec<serde_json::Value>>>,
    reform_alone: Arc<Mutex<Vec<serde_json::Value>>>,
    storage_usage: Arc<Mutex<Vec<serde_json::Value>>>,
    failing: Arc<Mutex<std::collections::HashSet<&'static str>>>,
    delays: Arc<Mutex<HashMap<&'static str, Duration>>>,
}

impl FakeLink {
    pub(crate) fn reply(self, call: &'static str, body: serde_json::Value) -> Self {
        self.replies.lock().unwrap().insert(call, body);
        self
    }

    /// Answer `call` with an empty body and this status.
    #[allow(dead_code)]
    pub(crate) fn status(self, call: &'static str, status: StatusCode) -> Self {
        self.statuses.lock().unwrap().insert(call, status);
        self
    }

    /// Fail `call` as if the control plane never answered.
    pub(crate) fn fail(self, call: &'static str) -> Self {
        self.failing.lock().unwrap().insert(call);
        self
    }

    /// Answer `call` only after `delay`, as a control plane that is slow to
    /// answer.
    pub(crate) fn delay(self, call: &'static str, delay: Duration) -> Self {
        self.delays.lock().unwrap().insert(call, delay);
        self
    }

    /// Each raft-floors report's entries, in the order they were sent.
    pub(crate) fn floors(&self) -> Vec<Vec<felix_replication::controlplane_link::RaftFloor>> {
        self.floors.lock().unwrap().clone()
    }

    /// Each raft-copy-id report, in the order it was sent.
    pub(crate) fn copy_ids(&self) -> Vec<felix_replication::controlplane_link::RaftCopyId> {
        self.copy_ids.lock().unwrap().clone()
    }

    /// Each reform-reports body, in the order it was sent.
    pub(crate) fn reform_reports(&self) -> Vec<serde_json::Value> {
        self.reform_reports.lock().unwrap().clone()
    }

    /// Answer `call` by its reply again, not by a status set earlier.
    pub(crate) fn clear_status(&self, call: &'static str) {
        self.statuses.lock().unwrap().remove(call);
    }

    pub(crate) fn calls(&self) -> Vec<&'static str> {
        self.calls.lock().unwrap().clone()
    }

    fn answer(&self, call: &'static str) -> Result<LinkResponse> {
        self.calls.lock().unwrap().push(call);
        if self.failing.lock().unwrap().contains(call) {
            anyhow::bail!("{call}: connection refused");
        }
        if let Some(status) = self.statuses.lock().unwrap().get(call) {
            return Ok(LinkResponse {
                status: *status,
                body: Default::default(),
            });
        }
        Ok(match self.replies.lock().unwrap().get(call) {
            Some(body) => LinkResponse {
                status: StatusCode::OK,
                body: serde_json::to_vec(body).unwrap().into(),
            },
            None => LinkResponse {
                status: StatusCode::SERVICE_UNAVAILABLE,
                body: Default::default(),
            },
        })
    }
}

impl ControlPlaneLink for FakeLink {
    fn endpoint(&self) -> String {
        "fake".to_string()
    }

    async fn register(&self, _: &str, _: &(impl Serialize + Sync)) -> Result<LinkResponse> {
        self.answer("register")
    }

    async fn node(&self, _: &str, _: &str) -> Result<LinkResponse> {
        self.answer("node")
    }

    async fn heartbeat(
        &self,
        _: &str,
        _: &str,
        _: &(impl Serialize + Sync),
        _: Duration,
    ) -> Result<LinkResponse> {
        self.answer("heartbeat")
    }

    async fn lifecycle(&self, _: &str, _: &str, _: &str) -> Result<LinkResponse> {
        self.answer("lifecycle")
    }

    async fn node_catalog_page(&self, _: Option<&str>, _: Option<&str>) -> Result<LinkResponse> {
        self.answer("node_catalog_page")
    }

    async fn assignment_snapshot(&self, _: Option<&str>, _: Duration) -> Result<LinkResponse> {
        self.answer("assignment_snapshot")
    }

    async fn assignment_changes(
        &self,
        _: Option<&str>,
        _: u64,
        _: Duration,
        _: Duration,
    ) -> Result<LinkResponse> {
        self.answer("assignment_changes")
    }

    async fn report_raft_floors(
        &self,
        _: Option<&str>,
        _: &str,
        floors: &[felix_replication::controlplane_link::RaftFloor],
    ) -> Result<LinkResponse> {
        self.floors.lock().unwrap().push(floors.to_vec());
        self.answer("report_raft_floors")
    }

    async fn report_raft_copy_id(
        &self,
        _: Option<&str>,
        _: &str,
        report: &felix_replication::controlplane_link::RaftCopyId,
    ) -> Result<LinkResponse> {
        self.copy_ids.lock().unwrap().push(report.clone());
        let delay = self
            .delays
            .lock()
            .unwrap()
            .get("report_raft_copy_id")
            .copied();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        self.answer("report_raft_copy_id")
    }

    async fn reform_surveys(&self, _: Option<&str>, _: &str) -> Result<LinkResponse> {
        self.answer("reform_surveys")
    }

    async fn reform_reports(
        &self,
        _: Option<&str>,
        _: &str,
        body: &serde_json::Value,
    ) -> Result<LinkResponse> {
        self.reform_reports.lock().unwrap().push(body.clone());
        self.answer("reform_reports")
    }

    async fn reform_alone(
        &self,
        _: Option<&str>,
        _: &str,
        body: &serde_json::Value,
    ) -> Result<LinkResponse> {
        self.reform_alone.lock().unwrap().push(body.clone());
        self.answer("reform_alone")
    }

    async fn report_storage_usage(
        &self,
        _: Option<&str>,
        _: &str,
        body: &(impl Serialize + Sync),
        _: Duration,
    ) -> Result<LinkResponse> {
        if let Ok(value) = serde_json::to_value(body) {
            self.storage_usage.lock().unwrap().push(value);
        }
        self.answer("report_storage_usage")
    }
}

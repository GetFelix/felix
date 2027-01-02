//! Unit tests for the broker storage-usage reporter: multi-page answer
//! assembly, lost-answer recovery, and peer low-disk majority enforcement.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use felix_broker::{DiskRoom, StorageGuard};
use felix_replication::ShardKind;
use felix_replication::controlplane_link::{ControlPlaneLink, LinkResponse, RaftCopyId, RaftFloor};
use reqwest::StatusCode;
use serde::Serialize;

use super::*;

#[derive(Default, Clone)]
struct ScriptedLink {
    requests: Arc<Mutex<Vec<ReportRequest>>>,
    responses: Arc<Mutex<VecDeque<Result<LinkResponse>>>>,
}

impl ScriptedLink {
    fn push_json(&self, value: &serde_json::Value) {
        self.responses.lock().unwrap().push_back(Ok(LinkResponse {
            status: StatusCode::OK,
            body: Bytes::from(serde_json::to_vec(value).unwrap()),
        }));
    }

    fn push_error(&self) {
        self.responses
            .lock()
            .unwrap()
            .push_back(Err(anyhow::anyhow!("connection dropped")));
    }

    fn requests(&self) -> Vec<ReportRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl ControlPlaneLink for ScriptedLink {
    fn endpoint(&self) -> String {
        "http://scripted".to_string()
    }
    async fn register(&self, _: &str, _: &(impl Serialize + Sync)) -> Result<LinkResponse> {
        unreachable!()
    }
    async fn node(&self, _: &str, _: &str) -> Result<LinkResponse> {
        unreachable!()
    }
    async fn heartbeat(
        &self,
        _: &str,
        _: &str,
        _: &(impl Serialize + Sync),
        _: Duration,
    ) -> Result<LinkResponse> {
        unreachable!()
    }
    async fn lifecycle(&self, _: &str, _: &str, _: &str) -> Result<LinkResponse> {
        unreachable!()
    }
    async fn node_catalog_page(&self, _: Option<&str>, _: Option<&str>) -> Result<LinkResponse> {
        unreachable!()
    }
    async fn assignment_snapshot(&self, _: Option<&str>, _: Duration) -> Result<LinkResponse> {
        unreachable!()
    }
    async fn assignment_changes(
        &self,
        _: Option<&str>,
        _: u64,
        _: Duration,
        _: Duration,
    ) -> Result<LinkResponse> {
        unreachable!()
    }
    async fn report_raft_floors(
        &self,
        _: Option<&str>,
        _: &str,
        _: &[RaftFloor],
    ) -> Result<LinkResponse> {
        unreachable!()
    }
    async fn report_raft_copy_id(
        &self,
        _: Option<&str>,
        _: &str,
        _: &RaftCopyId,
    ) -> Result<LinkResponse> {
        unreachable!()
    }
    async fn reform_surveys(&self, _: Option<&str>, _: &str) -> Result<LinkResponse> {
        unreachable!()
    }
    async fn reform_reports(
        &self,
        _: Option<&str>,
        _: &str,
        _: &serde_json::Value,
    ) -> Result<LinkResponse> {
        unreachable!()
    }
    async fn reform_alone(
        &self,
        _: Option<&str>,
        _: &str,
        _: &serde_json::Value,
    ) -> Result<LinkResponse> {
        unreachable!()
    }
    async fn report_storage_usage(
        &self,
        _: Option<&str>,
        _: &str,
        body: &(impl Serialize + Sync),
        _: Duration,
    ) -> Result<LinkResponse> {
        let req: ReportRequest =
            serde_json::from_value(serde_json::to_value(body).unwrap()).unwrap();
        self.requests.lock().unwrap().push(req);
        self.responses
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted response")
    }
}

#[tokio::test]
async fn reporter_assembles_paginated_answers_keeps_version_on_loss_and_updates_peer_disk_guard() {
    let link = ScriptedLink::default();
    let guard = StorageGuard::default();
    guard.set_self_node("broker-a".to_string());
    guard.set_shard_members(
        "t1",
        "ns1",
        "orders",
        false,
        0,
        vec![
            "broker-a".to_string(),
            "broker-b".to_string(),
            "broker-c".to_string(),
        ],
    );

    // Round 1: 2-page answer naming both broker-b and broker-c low on disk.
    link.push_json(&serde_json::json!({
        "control_plane_term": 2,
        "answer_version": "2:1",
        "full": true,
        "next_cursor": "2:1:1024",
        "tenants": [{"tenant_id": "t1", "used_bytes": 3145728, "settled": true}],
        "namespaces": [],
        "shards": [],
        "low_disk_nodes": ["broker-b"]
    }));
    link.push_json(&serde_json::json!({
        "control_plane_term": 2,
        "answer_version": "2:1",
        "full": true,
        "next_cursor": null,
        "tenants": [],
        "namespaces": [{"tenant_id": "t1", "namespace": "ns1", "used_bytes": 3145728}],
        "shards": [],
        "low_disk_nodes": ["broker-c"]
    }));

    let mut reporter = Reporter::default();
    let led = vec![ShardSample {
        tenant_id: "t1".into(),
        namespace: "ns1".into(),
        stream: "orders".into(),
        kind: ShardKind::Stream,
        shard: 0,
        incarnation: 1,
        term: 1,
        bytes: felix_storage::raft_log::MIN_SHARD_STORAGE_BYTES,
    }];
    assert!(
        reporter
            .round(
                &link,
                "broker-a",
                None,
                1,
                "0000000000000000000000000000000a",
                &led,
                BTreeMap::new(),
                &guard,
            )
            .await
    );
    assert_eq!(reporter.last_answer_version(), Some("2:1"));
    assert_eq!(reporter.applied().tenants.len(), 1);
    assert_eq!(reporter.applied().namespaces.len(), 1);
    assert_eq!(reporter.applied().low_disk_nodes.len(), 2);

    // 2 of 3 members are low -> leader refuses writes with StorageLimit::Disk.
    assert!(
        guard
            .admit_write_for_shard("t1", "ns1", "orders", false, 0)
            .is_err()
    );

    // Round 2: page 1 succeeds, page 2 is lost on the wire -> answer_version stays "2:1".
    link.push_json(&serde_json::json!({
        "control_plane_term": 2,
        "answer_version": "2:2",
        "full": false,
        "next_cursor": "2:2:1024",
        "tenants": [],
        "namespaces": [],
        "shards": [],
        "low_disk_nodes": []
    }));
    link.push_error();
    assert!(
        !reporter
            .round(
                &link,
                "broker-a",
                None,
                1,
                "0000000000000000000000000000000a",
                &led,
                BTreeMap::new(),
                &guard,
            )
            .await
    );
    assert_eq!(reporter.last_answer_version(), Some("2:1"));

    // Round 3: broker echoes "2:1" again, gets full replacement with only 1 low peer -> admitted!
    link.push_json(&serde_json::json!({
        "control_plane_term": 2,
        "answer_version": "2:3",
        "full": true,
        "next_cursor": null,
        "tenants": [{"tenant_id": "t1", "used_bytes": 3145728, "settled": true}],
        "namespaces": [],
        "shards": [],
        "low_disk_nodes": ["broker-b"]
    }));
    assert!(
        reporter
            .round(
                &link,
                "broker-a",
                None,
                1,
                "0000000000000000000000000000000a",
                &led,
                BTreeMap::new(),
                &guard,
            )
            .await
    );
    let sent = link.requests();
    assert_eq!(sent.last().unwrap().answer_version.as_deref(), Some("2:1"));
    assert_eq!(reporter.last_answer_version(), Some("2:3"));
    assert_eq!(guard.disk_room(), DiskRoom::Enough);
    // Only 1 of 3 members is low -> majority (2 of 3) has room -> write admitted!
    assert!(
        guard
            .admit_write_for_shard("t1", "ns1", "orders", false, 0)
            .is_ok()
    );
}

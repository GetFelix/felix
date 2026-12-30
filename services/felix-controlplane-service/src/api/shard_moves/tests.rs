//! The operator's move controls over HTTP.
use crate::store::MetadataStore;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::api::build_router;
use crate::model::{ShardAssignment, ShardState};

use crate::test_support::{app_state_ready, one_shard_cluster, shard_zero, token};

struct Fixture {
    app: axum::Router,
    store: Arc<MetadataStore>,
    viewer: String,
    operator: String,
}

async fn fixture() -> Fixture {
    let (store, keys) = one_shard_cluster().await;
    let state = app_state_ready(Arc::clone(&store) as _);
    Fixture {
        app: build_router(state),
        store,
        viewer: token(&keys, &["node.view:cluster:*"]),
        operator: token(&keys, &["node.view:cluster:*", "node.manage:cluster:*"]),
    }
}

const CANCEL: &str = "/v1/shard-moves/t1/ns/orders/0";
const ABANDON: &str = "/v1/placement/abandon/t1/ns/orders/0";

impl Fixture {
    async fn call(
        &self,
        method: &str,
        uri: &str,
        bearer: &str,
        body: Value,
    ) -> (StatusCode, Value) {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header("authorization", format!("Bearer {bearer}"))
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .expect("request");
        let response = self.app.clone().oneshot(request).await.expect("response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).expect("json")
        };
        (status, value)
    }

    async fn operator(&self, method: &str, uri: &str, body: Value) -> (StatusCode, Value) {
        self.call(method, uri, &self.operator, body).await
    }

    async fn assign(&self, state: ShardState, successor: Option<&str>) -> ShardAssignment {
        self.store
            .put_shard_assignment(ShardAssignment {
                key: shard_zero(),
                leader: "broker-x".to_string(),
                replicas: successor.iter().map(|s| s.to_string()).collect(),
                generation: 0,
                state,
                successor: successor.map(str::to_string),
                joining: None,
                move_started_at_millis: None,
                move_reason: None,
                incarnation: 0,
                fence_storage_ids: Default::default(),
                member_storage_ids: Default::default(),
                learners: Default::default(),
                pending_set: None,
                previous_generation: None,
                readmitted: Default::default(),
                placed: None,
                switch: None,
                raft: Default::default(),
            })
            .await
            .expect("assign")
    }
}

impl Fixture {
    /// Shard zero led by broker-x alone, switched to Raft.
    async fn switched(&self) {
        const COPY: &str = "000102030405060708090a0b0c0d0e0f";
        let mut active = self.assign(ShardState::Active, None).await;
        active.member_storage_ids =
            std::collections::BTreeMap::from([("broker-x".to_string(), COPY.to_string())]);
        let active = self
            .store
            .put_shard_assignment(active)
            .await
            .expect("copy id");
        let crate::store::AssignmentWrite::Written(order) = self
            .store
            .seal_shard(&active.key, active.generation)
            .await
            .expect("seal")
        else {
            panic!("seal not written");
        };
        let side = crate::model::SealedSideLog {
            start: 0,
            end: 0,
            digest: "cd".repeat(32),
        };
        let report = crate::model::SealReport {
            generation: order.generation,
            offset: 0,
            start: 0,
            digest: "ab".repeat(32),
            dead_letters: side.clone(),
            cursors: side,
            voters: std::collections::BTreeMap::from([("broker-x".to_string(), COPY.to_string())]),
        };
        self.store
            .accept_seal_report(&order.key, report, "broker-x")
            .await
            .expect("report");
    }
}

fn start_body(destination: &str) -> Value {
    json!({
        "tenant_id": "t1",
        "namespace": "ns",
        "stream": "orders",
        "shard": 0,
        "destination": destination,
    })
}

/// Reading moves takes the same permission as reading assignments; changing
/// them takes `node.manage` on the cluster, like a drain.
#[tokio::test]
async fn reading_moves_takes_view_and_changing_them_takes_manage() {
    let fx = fixture().await;
    fx.assign(ShardState::Active, None).await;

    for uri in ["/v1/shard-moves", "/v1/placement/plan"] {
        let (status, _) = fx.call("GET", uri, &fx.viewer, Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{uri}");
        let (status, _) = fx.call("GET", uri, "not-a-token", Value::Null).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}");
    }
    for (method, uri, body) in [
        ("POST", "/v1/shard-moves", start_body("broker-y")),
        ("DELETE", CANCEL, Value::Null),
        ("POST", "/v1/placement/pause", Value::Null),
        ("POST", "/v1/placement/resume", Value::Null),
        ("POST", ABANDON, Value::Null),
    ] {
        let (status, _) = fx.call(method, uri, &fx.viewer, body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {uri}");
    }
    let unchanged = fx
        .store
        .get_shard_assignment(&shard_zero())
        .await
        .expect("get");
    assert_eq!(unchanged.successor, None);
    assert!(!fx.store.moves_paused().await.expect("read"));
}

/// A request placement would refuse is refused with the reason.
#[tokio::test]
async fn a_move_placement_would_not_make_is_refused_with_the_reason() {
    let fx = fixture().await;
    fx.assign(ShardState::Active, None).await;

    let (status, body) = fx
        .operator("POST", "/v1/shard-moves", start_body("broker-z"))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["code"], "unknown_node");

    let (status, body) = fx
        .operator("POST", "/v1/shard-moves", start_body("broker-x"))
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["code"], "already_leader");

    let mut other_shard = start_body("broker-y");
    other_shard["shard"] = json!(7);
    let (status, body) = fx.operator("POST", "/v1/shard-moves", other_shard).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["code"], "unknown_shard");

    let (status, body) = fx
        .operator(
            "DELETE",
            "/v1/shard-moves/t1/ns/orders/0?kind=cache",
            Value::Null,
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["code"], "unknown_shard");
}

/// Pausing is stored, and both the listing and the plan say so.
#[tokio::test]
async fn pausing_and_resuming_are_stored_and_reported() {
    let fx = fixture().await;
    let (status, paused) = fx
        .operator("POST", "/v1/placement/pause", Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(paused, json!({ "paused": true }));
    assert!(fx.store.moves_paused().await.expect("read"));

    let (_, listed) = fx.operator("GET", "/v1/shard-moves", Value::Null).await;
    assert_eq!(listed["paused"], true);
    let (_, plan) = fx.operator("GET", "/v1/placement/plan", Value::Null).await;
    assert_eq!(plan["paused"], true);

    let (status, resumed) = fx
        .operator("POST", "/v1/placement/resume", Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(resumed, json!({ "paused": false }));
    assert!(!fx.store.moves_paused().await.expect("read"));
}

/// The plan says what the next pass would write, and writes nothing.
#[tokio::test]
async fn the_plan_previews_a_pass_without_writing_it() {
    let fx = fixture().await;
    let (status, plan) = fx.operator("GET", "/v1/placement/plan", Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    let items = plan["items"].as_array().expect("items");
    assert_eq!(items.len(), 1, "{plan}");
    assert_eq!(items[0]["action"], "place");
    assert_eq!(items[0]["stream"], "orders");
    assert!(items[0]["assignment"]["leader"].is_string());
    assert!(
        fx.store.get_shard_assignment(&shard_zero()).await.is_err(),
        "the preview wrote an assignment"
    );
}

/// Each shard's copies against its replication factor, readable with view.
/// `orders` asks for two copies; led by broker-x alone it is one short, and
/// with broker-y seated it is whole and drops out of the filtered list.
#[tokio::test]
async fn replication_shows_current_against_desired_copies() {
    let fixture = fixture().await;
    fixture.assign(ShardState::Active, None).await;
    let (status, body) = fixture
        .call(
            "GET",
            "/v1/placement/replication",
            &fixture.viewer,
            Value::Null,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["under_replicated"], 1);
    let item = &body["items"][0];
    assert_eq!(item["stream"], "orders");
    assert_eq!(item["leader"], "broker-x");
    assert_eq!(item["desired_replicas"], 2);
    assert_eq!(item["current_replicas"], 1);
    assert_eq!(item["under_replicated"], true);

    let whole = fixture.assign(ShardState::Active, None).await;
    fixture
        .store
        .put_shard_assignment(ShardAssignment {
            replicas: vec!["broker-y".to_string()],
            ..whole
        })
        .await
        .expect("seat broker-y");
    let (status, body) = fixture
        .call(
            "GET",
            "/v1/placement/replication?under_replicated=true",
            &fixture.viewer,
            Value::Null,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({"under_replicated": 0, "items": []}));
}

/// A switched shard is no longer placed here, so every operator step on it is
/// refused up front rather than failing in the store.
#[tokio::test]
async fn a_switched_shard_refuses_every_operator_step() {
    let fx = fixture().await;
    fx.switched().await;
    let before = fx
        .store
        .get_shard_assignment(&shard_zero())
        .await
        .expect("get");

    let (status, body) = fx
        .operator("POST", "/v1/shard-moves", start_body("broker-y"))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "switched");

    let (status, body) = fx.operator("DELETE", CANCEL, Value::Null).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "switched");

    let after = fx
        .store
        .get_shard_assignment(&shard_zero())
        .await
        .expect("get");
    assert_eq!(after, before);
}

/// **A store conflict from a move is a retryable 409, never a 500 (#3336).**
/// The store refuses a Raft set change its reported voters do not yet keep a
/// majority of; the same request goes through once the reports arrive.
#[test]
fn a_store_conflict_is_a_conflict() {
    let refused = super::operator_error(crate::cluster::placement::OperatorError::Store(
        crate::store::StoreError::Conflict("held".into()),
    ));
    assert_eq!(refused.status, StatusCode::CONFLICT);
    assert_eq!(refused.body.code, "conflict");
    let unexpected = super::operator_error(crate::cluster::placement::OperatorError::Store(
        crate::store::StoreError::Unexpected(anyhow::anyhow!("disk")),
    ));
    assert_eq!(unexpected.status, StatusCode::INTERNAL_SERVER_ERROR);
}

/// **Raft drains, balance moves, replacements, top-ups, and leadership handovers
/// appear in `GET /v1/shard-moves`.** Steady-state Raft shards are not listed.
#[tokio::test]
async fn raft_drains_balance_replacements_top_ups_and_handovers_are_listed() {
    use std::collections::BTreeMap;

    use crate::model::{NodeLifecycle, RaftFloorReport};
    use crate::store::AssignmentWrite;
    use crate::test_support::one_shard_cluster_on;

    let (store, keys) = one_shard_cluster_on("raft").await;
    let state = app_state_ready(Arc::clone(&store) as _);
    let fx = Fixture {
        app: build_router(state),
        store,
        viewer: token(&keys, &["node.view:cluster:*"]),
        operator: token(&keys, &["node.view:cluster:*", "node.manage:cluster:*"]),
    };
    let mut broker_z = fx
        .store
        .get_node("broker-y")
        .await
        .expect("broker-y")
        .clone();
    broker_z.node_id = "broker-z".to_string();
    broker_z.spec.advertise_addr = "10.0.0.5:7101".to_string();
    fx.store.register_node(broker_z).await.expect("register z");

    // Assign shard zero on Raft with RF 2 (broker-x and broker-y) and report
    // both copy ids so the initial target is settled.
    let mut assigned = fx.assign(ShardState::Active, None).await;
    assigned.replicas = vec!["broker-y".to_string()];
    let assigned = fx
        .store
        .put_shard_assignment(assigned)
        .await
        .expect("assign rf2");
    let incarnation = assigned.incarnation;
    for (node, copy_id) in [("broker-x", 1), ("broker-y", 2)] {
        fx.store
            .record_raft_copy_id(
                &shard_zero(),
                node,
                1,
                0,
                copy_id,
                Some(incarnation),
                Some(0),
            )
            .await
            .expect("copy id");
    }
    let report = |from: &str, index: u64, term: u64, members: &[&str]| {
        let store = Arc::clone(&fx.store);
        let from = from.to_string();
        let voters: BTreeMap<String, u64> = members
            .iter()
            .enumerate()
            .map(|(i, n)| ((*n).to_string(), i as u64 + 1))
            .collect();
        async move {
            let moved = store
                .record_raft_floors(
                    &from,
                    vec![RaftFloorReport {
                        key: shard_zero(),
                        incarnation,
                        epoch: 0,
                        index,
                        term,
                        next_offset: Some(index + 1),
                        voters: Some(voters),
                    }],
                )
                .await
                .expect("record floor");
            assert_eq!(moved, 1, "floor report was not recorded");
        }
    };
    let place = |leader: &str, replicas: &[&str]| {
        let store = Arc::clone(&fx.store);
        let leader = leader.to_string();
        let replicas: Vec<String> = replicas.iter().map(|r| (*r).to_string()).collect();
        async move {
            let token = store.placement_token().await.expect("token");
            let current = store
                .get_shard_assignment(&shard_zero())
                .await
                .expect("get");
            let expected = current.generation;
            let next = ShardAssignment {
                leader,
                replicas,
                ..current.renamed()
            };
            let written = store
                .put_shard_assignment_if(next, Some(expected), token)
                .await
                .expect("put_if");
            assert!(
                matches!(written, AssignmentWrite::Written(_)),
                "{written:?}"
            );
        }
    };

    // 1. Raft RF 2 top-up (broker-y placed, only broker-x voting so far):
    //    step restoring.
    report("broker-x", 10, 2, &["broker-x"]).await;
    let (status, listed) = fx.operator("GET", "/v1/shard-moves", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["items"].as_array().unwrap().len(), 1, "{listed}");
    assert_eq!(listed["items"][0]["step"], "restoring");
    assert_eq!(listed["items"][0]["destination"], "broker-y");
    assert_eq!(listed["items"][0]["reason"], "restore");

    // 2. Once broker-y votes, voters match placement and reported leader
    //    matches assigned leader -> steady state, no move listed.
    report("broker-x", 11, 2, &["broker-x", "broker-y"]).await;
    let (status, listed) = fx.operator("GET", "/v1/shard-moves", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(
        listed["items"],
        json!([]),
        "steady state should not be listed"
    );

    // 3. Raft leadership handover during drain: voters match placement, but
    //    reported leader (draining broker-x) has not handed over to broker-y yet.
    fx.store
        .set_node_lifecycle("broker-x", NodeLifecycle::Draining)
        .await
        .expect("drain x");
    place("broker-y", &["broker-x"]).await;
    let (status, listed) = fx.operator("GET", "/v1/shard-moves", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["items"][0]["step"], "leading");
    assert_eq!(listed["items"][0]["leader"], "broker-x");
    assert_eq!(listed["items"][0]["destination"], "broker-y");
    assert_eq!(listed["items"][0]["reason"], "drain");

    // 4. Raft drain replacement: broker-y now leads and broker-z replaces
    //    draining broker-x.
    report("broker-y", 12, 3, &["broker-x", "broker-y"]).await;
    place("broker-y", &["broker-z"]).await;
    let (status, listed) = fx.operator("GET", "/v1/shard-moves", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["items"][0]["step"], "replacing");
    assert_eq!(listed["items"][0]["destination"], "broker-z");
    assert_eq!(listed["items"][0]["replacing"], "broker-x");
    assert_eq!(listed["items"][0]["reason"], "replace");

    // 5. Same replacement while broker-x is live -> reason is balance.
    fx.store
        .set_node_lifecycle("broker-x", NodeLifecycle::Live)
        .await
        .expect("activate x");
    let (status, listed) = fx.operator("GET", "/v1/shard-moves", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["items"][0]["step"], "replacing");
    assert_eq!(listed["items"][0]["destination"], "broker-z");
    assert_eq!(listed["items"][0]["replacing"], "broker-x");
    assert_eq!(listed["items"][0]["reason"], "balance");
}

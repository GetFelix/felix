//! The consistency a create gives, and what naming one, or not, means when
//! the stream or cache is already there.
use axum::http::StatusCode;
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::common::{json_request_as, read_json};
use crate::resource_auth::{Harness, harness, stream_body};

const NS: &str = "/v1/tenants/t1/namespaces/payments";

/// Each shape a create can take, and the level it gets when it names none.
const DEFAULTS: [(&str, &str, &str); 3] = [
    ("streams", "durable", "Quorum"),
    ("streams", "memory", "Leader"),
    ("caches", "cache", "Quorum"),
];

fn body(name: &str, consistency: Option<&str>) -> Value {
    let mut body = if name.starts_with("cache") {
        json!({ "cache": name, "display_name": name })
    } else {
        let mut body = stream_body(name);
        body["durable"] = json!(name.starts_with("durable"));
        body.as_object_mut().expect("object").remove("consistency");
        body
    };
    if let Some(level) = consistency {
        body["consistency"] = json!(level);
    }
    body
}

async fn post(h: &Harness, path: &str, body: Value) -> (StatusCode, Value) {
    let token = h.credentials.tenant_admin("t1");
    let request = json_request_as("POST", &format!("{NS}/{path}"), &token, body);
    let response = h.app.clone().oneshot(request).await.expect("response");
    let status = response.status();
    (status, read_json(response).await)
}

/// The batch endpoint's body for one item.
fn batch(kind: &str, item: Value) -> Value {
    let mut body = json!({});
    body[kind] = json!([item]);
    body
}

#[tokio::test]
async fn a_create_that_names_no_consistency_gets_it_from_durability() {
    let h = harness().await;
    for (kind, name, expected) in DEFAULTS {
        let (status, created) = post(&h, kind, body(name, None)).await;
        assert_eq!(status, StatusCode::CREATED, "{name}: {created}");
        assert_eq!(created["consistency"], expected, "{name}");

        let batched = format!("{name}-batched");
        let item = body(&batched, None);
        let (status, created) = post(&h, "resources", batch(kind, item)).await;
        assert_eq!(status, StatusCode::CREATED, "{batched}: {created}");
        let item = &created[kind][0][kind.trim_end_matches('s')];
        assert_eq!(item["consistency"], expected, "{batched}");
    }
}

#[tokio::test]
async fn a_named_consistency_is_what_the_create_gets() {
    let h = harness().await;
    for (kind, name, _) in DEFAULTS {
        for level in ["Leader", "Quorum"] {
            let name = format!("{name}-{level}");
            let (status, created) = post(&h, kind, body(&name, Some(level))).await;
            assert_eq!(status, StatusCode::CREATED, "{name}: {created}");
            assert_eq!(created["consistency"], level, "{name}");
        }
    }
}

/// **A repeated create that names no consistency finds the stream or cache at
/// whichever level it has**, so one made when the default was another can be
/// created again. A level that is named and differs is a conflict.
#[tokio::test]
async fn a_repeated_create_matches_an_unnamed_consistency_only() {
    let h = harness().await;
    for (kind, name, _) in DEFAULTS {
        for (level, other) in [("Leader", "Quorum"), ("Quorum", "Leader")] {
            let name = format!("{name}-{level}");
            let (status, created) = post(&h, kind, body(&name, Some(level))).await;
            assert_eq!(status, StatusCode::CREATED, "{name}: {created}");

            let (status, again) = post(&h, kind, body(&name, None)).await;
            assert_eq!(status, StatusCode::OK, "{name}: {again}");
            assert_eq!(again["consistency"], level, "{name}");
            let (status, again) = post(&h, "resources", batch(kind, body(&name, None))).await;
            assert_eq!(status, StatusCode::OK, "{name}: {again}");
            assert_eq!(again[kind][0]["status"], "unchanged", "{name}");

            let (status, refused) = post(&h, kind, body(&name, Some(other))).await;
            assert_eq!(status, StatusCode::CONFLICT, "{name}: {refused}");
            let item = body(&name, Some(other));
            let (status, refused) = post(&h, "resources", batch(kind, item)).await;
            assert_eq!(status, StatusCode::CONFLICT, "{name}: {refused}");
        }
    }
}

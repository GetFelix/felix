//! Taking authorization back: removing RBAC rules, revoking a principal's
//! refresh tokens, and rotating a tenant's signing keys.
use axum::body::Body;
use axum::http::{Request, StatusCode};
use felix_controlplane_service::auth::rbac::policy_store::{GroupingRule, PolicyRule};
use felix_controlplane_service::auth::refresh_token::RefreshTokenTake;
use tower::ServiceExt;

use super::admin::{add_auth, setup, setup_with_page, token};
use crate::common::{json_request, read_json};

fn reader_policy(object: &str) -> PolicyRule {
    PolicyRule {
        subject: "role:reader".to_string(),
        object: object.to_string(),
        action: "stream.subscribe".to_string(),
    }
}

fn policy_body(rule: &PolicyRule) -> serde_json::Value {
    serde_json::json!({
        "subject": rule.subject,
        "object": rule.object,
        "action": rule.action,
    })
}

#[tokio::test]
async fn a_policy_can_be_removed_within_scope_only() {
    let (app, store, keys) = setup().await;
    let payments = reader_policy("stream:t1/payments/*");
    let orders = reader_policy("stream:t1/orders/*");
    store.add_rbac_policy("t1", payments.clone()).await.unwrap();
    store.add_rbac_policy("t1", orders.clone()).await.unwrap();
    let narrow = token(&keys, vec!["rbac.policy.manage:namespace:t1/payments"]);

    // Outside the caller's namespace: refused, and the rule stays.
    let response = app
        .clone()
        .oneshot(add_auth(
            json_request(
                "DELETE",
                "/v1/tenants/t1/rbac/policies",
                policy_body(&orders),
            ),
            &narrow,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    let response = app
        .clone()
        .oneshot(add_auth(
            json_request(
                "DELETE",
                "/v1/tenants/t1/rbac/policies",
                policy_body(&payments),
            ),
            &narrow,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let remaining = store.list_rbac_policies("t1").await.unwrap();
    assert!(!remaining.contains(&payments));
    assert!(remaining.contains(&orders));

    // Already gone.
    let response = app
        .oneshot(add_auth(
            json_request(
                "DELETE",
                "/v1/tenants/t1/rbac/policies",
                policy_body(&payments),
            ),
            &narrow,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_grouping_can_be_removed_by_an_assignment_admin() {
    let (app, store, keys) = setup().await;
    store
        .add_rbac_policy("t1", reader_policy("stream:t1/payments/*"))
        .await
        .unwrap();
    let grouping = GroupingRule {
        user: "p:bob".to_string(),
        role: "role:reader".to_string(),
    };
    store
        .add_rbac_grouping("t1", grouping.clone())
        .await
        .unwrap();
    let body = serde_json::json!({"user": "p:bob", "role": "role:reader"});

    // Policy management is not assignment management.
    let wrong_action = token(&keys, vec!["rbac.policy.manage:tenant:t1"]);
    let response = app
        .clone()
        .oneshot(add_auth(
            json_request("DELETE", "/v1/tenants/t1/rbac/groupings", body.clone()),
            &wrong_action,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    // A scope that does not cover the role's policies cannot take it back.
    let elsewhere = token(&keys, vec!["rbac.assignment.manage:namespace:t1/orders"]);
    let response = app
        .clone()
        .oneshot(add_auth(
            json_request("DELETE", "/v1/tenants/t1/rbac/groupings", body.clone()),
            &elsewhere,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    let admin = token(&keys, vec!["rbac.assignment.manage:namespace:t1/payments"]);
    let response = app
        .oneshot(add_auth(
            json_request("DELETE", "/v1/tenants/t1/rbac/groupings", body),
            &admin,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert!(
        !store
            .list_rbac_groupings("t1")
            .await
            .unwrap()
            .contains(&grouping)
    );
}

#[tokio::test]
async fn revoking_a_principal_ends_its_refresh_tokens() {
    let (app, store, keys) = setup().await;
    let now = felix_controlplane_service::auth::refresh::now_secs();
    let ttl = std::time::Duration::from_secs(3600);
    let (bob, _) =
        felix_controlplane_service::auth::refresh::issue("t1", "p:bob", Vec::new(), None, now, ttl);
    let (carol, _) = felix_controlplane_service::auth::refresh::issue(
        "t1",
        "p:carol",
        Vec::new(),
        None,
        now,
        ttl,
    );
    store.insert_refresh_token(bob.clone()).await.unwrap();
    store.insert_refresh_token(carol.clone()).await.unwrap();
    let body = serde_json::json!({"principal_id": "p:bob"});

    let rbac_only = token(&keys, vec!["rbac.assignment.manage:tenant:t1"]);
    let response = app
        .clone()
        .oneshot(add_auth(
            json_request("POST", "/v1/tenants/t1/refresh-tokens/revoke", body.clone()),
            &rbac_only,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    let admin = token(&keys, vec!["tenant.manage:tenant:t1"]);
    let response = app
        .clone()
        .oneshot(add_auth(
            json_request("POST", "/v1/tenants/t1/refresh-tokens/revoke", body),
            &admin,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let answer: serde_json::Value = read_json(response).await;
    assert_eq!(answer["revoked"], 1);

    assert_eq!(
        store
            .take_refresh_token("t1", &bob.token_id, now)
            .await
            .unwrap(),
        RefreshTokenTake::Unusable
    );
    assert!(matches!(
        store
            .take_refresh_token("t1", &carol.token_id, now)
            .await
            .unwrap(),
        RefreshTokenTake::Taken(_)
    ));

    // Its broker tokens go too, and brokers read that from the feed.
    let revoked_at = store
        .principal_revoked_at("t1", "p:bob")
        .await
        .unwrap()
        .expect("bob is revoked");
    assert!(revoked_at >= now);
    assert_eq!(
        store.principal_revoked_at("t1", "p:carol").await.unwrap(),
        None
    );
    let broker = token(&keys, vec!["node.view:cluster:*"]);
    let response = app
        .oneshot(get("/v1/principal-revocations/changes?since=0", &broker))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let feed: serde_json::Value = read_json(response).await;
    assert_eq!(feed["items"][0]["tenant_id"], "t1");
    assert_eq!(feed["items"][0]["principal_id"], "p:bob");
    assert_eq!(feed["items"][0]["revoked_at"], revoked_at);
    assert_eq!(
        feed["next_seq"],
        feed["items"][0]["seq"].as_u64().unwrap() + 1
    );
}

#[tokio::test]
async fn a_tenant_reads_its_own_revocations_with_rbac_view() {
    let (app, store, keys) = setup().await;
    store
        .revoke_principals("t1", vec!["p:bob".into()], 100)
        .await
        .unwrap();
    store
        .revoke_principals("t2", vec!["p:dave".into()], 100)
        .await
        .unwrap();
    let feed = |path: &str, token: &str| {
        let request = get(path, token);
        let app = app.clone();
        async move { app.oneshot(request).await.unwrap() }
    };

    let viewer = token(&keys, vec!["rbac.view:tenant:t1"]);
    let response = feed(
        "/v1/tenants/t1/principal-revocations/changes?since=0",
        &viewer,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let page: serde_json::Value = read_json(response).await;
    let items = page["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{page}");
    assert_eq!(items[0]["tenant_id"], "t1");
    assert_eq!(items[0]["principal_id"], "p:bob");
    // The position is the whole feed's, past t2's row too, so nothing is
    // read twice and nothing is missed.
    let next = page["next_seq"].as_u64().unwrap();
    assert_eq!(next, items[0]["seq"].as_u64().unwrap() + 2, "{page}");
    let response = feed(
        &format!("/v1/tenants/t1/principal-revocations/changes?since={next}"),
        &viewer,
    )
    .await;
    let page: serde_json::Value = read_json(response).await;
    assert!(page["items"].as_array().unwrap().is_empty(), "{page}");

    // Another tenant's rows are refused to a token of this one.
    let response = feed(
        "/v1/tenants/t2/principal-revocations/changes?since=0",
        &viewer,
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    // A row names no namespace, so rbac.view on a part of the tenant reads
    // nothing, and neither does another permission on all of it.
    for perm in [
        "rbac.view:namespace:t1/payments",
        "rbac.view:stream:t1/payments/*",
        "rbac.assignment.manage:tenant:t1",
    ] {
        let response = feed(
            "/v1/tenants/t1/principal-revocations/changes?since=0",
            &token(&keys, vec![perm]),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{perm}");
    }
}

#[tokio::test]
async fn a_page_of_other_tenants_revocations_is_empty_and_moves_on() {
    let (app, store, keys) = setup_with_page(2).await;
    let others = (0..4).map(|n| format!("p:other-{n}")).collect();
    store.revoke_principals("t2", others, 100).await.unwrap();
    store
        .revoke_principals("t1", vec!["p:bob".into()], 100)
        .await
        .unwrap();

    let viewer = token(&keys, vec!["rbac.view:tenant:t1"]);
    let mut since = 0;
    let mut pages = Vec::new();
    loop {
        let path = format!("/v1/tenants/t1/principal-revocations/changes?since={since}");
        let response = app.clone().oneshot(get(&path, &viewer)).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let page: serde_json::Value = read_json(response).await;
        let next = page["next_seq"].as_u64().unwrap();
        if next == since {
            break;
        }
        pages.push(page["items"].as_array().unwrap().len());
        since = next;
    }
    assert_eq!(pages, vec![0, 0, 1], "two pages of t2's rows, then t1's");
}

#[tokio::test]
async fn removing_a_rule_revokes_everyone_it_reached() {
    let (app, store, keys) = setup().await;
    let policy = reader_policy("stream:t1/payments/*");
    store.add_rbac_policy("t1", policy.clone()).await.unwrap();
    for (user, role) in [("p:bob", "role:reader"), ("p:carol", "role:other")] {
        store
            .add_rbac_grouping(
                "t1",
                GroupingRule {
                    user: user.to_string(),
                    role: role.to_string(),
                },
            )
            .await
            .unwrap();
    }
    let admin = token(
        &keys,
        vec![
            "rbac.policy.manage:tenant:t1",
            "rbac.assignment.manage:tenant:t1",
        ],
    );
    let response = app
        .clone()
        .oneshot(add_auth(
            json_request(
                "DELETE",
                "/v1/tenants/t1/rbac/policies",
                policy_body(&policy),
            ),
            &admin,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert!(
        store
            .principal_revoked_at("t1", "p:bob")
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        store.principal_revoked_at("t1", "p:carol").await.unwrap(),
        None
    );

    // Removing one assignment reaches only its user.
    let response = app
        .clone()
        .oneshot(add_auth(
            json_request(
                "DELETE",
                "/v1/tenants/t1/rbac/groupings",
                serde_json::json!({"user": "p:carol", "role": "role:other"}),
            ),
            &admin,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert!(
        store
            .principal_revoked_at("t1", "p:carol")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .principal_revoked_at("t1", "p:dave")
            .await
            .unwrap()
            .is_none()
    );

    // A rule an IdP group holds reaches members only the IdP knows, so the
    // whole tenant goes.
    let group_policy = PolicyRule {
        subject: "role:other".to_string(),
        object: "stream:t1/orders/*".to_string(),
        action: "stream.subscribe".to_string(),
    };
    store
        .add_rbac_policy("t1", group_policy.clone())
        .await
        .unwrap();
    store
        .add_rbac_grouping(
            "t1",
            GroupingRule {
                user: "group:https://idp#ops".to_string(),
                role: "role:other".to_string(),
            },
        )
        .await
        .unwrap();
    let response = app
        .oneshot(add_auth(
            json_request(
                "DELETE",
                "/v1/tenants/t1/rbac/policies",
                policy_body(&group_policy),
            ),
            &admin,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert!(
        store
            .principal_revoked_at("t1", "p:dave")
            .await
            .unwrap()
            .is_some()
    );
}

fn get(uri: &str, token: &str) -> Request<Body> {
    add_auth(
        Request::builder()
            .method("GET")
            .uri(uri)
            .body(Body::empty())
            .unwrap(),
        token,
    )
}

fn empty(method: &str, uri: &str, token: &str) -> Request<Body> {
    add_auth(
        Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::empty())
            .unwrap(),
        token,
    )
}

async fn jwks_kids(app: &axum::routing::RouterIntoService<Body, ()>) -> Vec<String> {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/tenants/t1/.well-known/jwks.json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let jwks: serde_json::Value = read_json(response).await;
    jwks["keys"]
        .as_array()
        .unwrap()
        .iter()
        .map(|key| key["kid"].as_str().unwrap().to_string())
        .collect()
}

/// Stage, activate, retire, seen from outside: the JWKS carries a key before
/// it signs, a token from the replaced key keeps working until that key is
/// retired, and the signing key itself cannot be retired.
#[tokio::test]
async fn a_signing_key_rotation_keeps_old_tokens_working_until_retired() {
    let (app, store, keys) = setup().await;
    let old_kid = keys.current.kid.clone();
    let old_token = token(&keys, vec!["tenant.manage:tenant:t1"]);

    let reader = token(&keys, vec!["rbac.view:tenant:t1"]);
    let response = app
        .clone()
        .oneshot(empty("POST", "/v1/tenants/t1/signing-keys", &reader))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    let response = app
        .clone()
        .oneshot(empty("POST", "/v1/tenants/t1/signing-keys", &old_token))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let staged: serde_json::Value = read_json(response).await;
    assert_eq!(staged["current"], old_kid.as_str(), "staging does not sign");
    let new_kid = staged["verifying"][0].as_str().unwrap().to_string();
    let published = jwks_kids(&app).await;
    assert!(published.contains(&old_kid) && published.contains(&new_kid));

    let response = app
        .clone()
        .oneshot(empty(
            "POST",
            &format!("/v1/tenants/t1/signing-keys/{new_kid}/activate"),
            &old_token,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let rotated = store.get_tenant_signing_keys("t1").await.unwrap();
    assert_eq!(rotated.current.kid, new_kid);

    // The old key no longer signs but still verifies.
    let response = app
        .clone()
        .oneshot(get("/v1/tenants/t1/signing-keys", &old_token))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let new_token = token(&rotated, vec!["tenant.manage:tenant:t1"]);
    let response = app
        .clone()
        .oneshot(empty(
            "DELETE",
            &format!("/v1/tenants/t1/signing-keys/{new_kid}"),
            &new_token,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let response = app
        .clone()
        .oneshot(empty(
            "DELETE",
            &format!("/v1/tenants/t1/signing-keys/{old_kid}"),
            &new_token,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(jwks_kids(&app).await, vec![new_kid]);

    let response = app
        .oneshot(get("/v1/tenants/t1/signing-keys", &old_token))
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::UNAUTHORIZED,
        "a retired key verifies nothing"
    );
}

/// A token for brokers is not a token for the API: a broker holds every
/// client token it is shown, and must not be able to replay one here.
#[tokio::test]
async fn the_api_refuses_a_broker_audience_token() {
    let (app, _store, keys) = setup().await;
    let perms = vec!["tenant.manage:tenant:t1".to_string()];
    let broker = felix_controlplane_service::auth::felix_token::mint_token(
        &keys,
        "t1",
        "p:admin",
        perms.clone(),
        std::time::Duration::from_secs(900),
    )
    .unwrap();
    // The retired migration switch that let one in changes nothing.
    // SAFETY: nothing reads a retired variable; only a regression would.
    unsafe { std::env::set_var("FELIX_CONTROLPLANE_ACCEPT_BROKER_AUDIENCE", "true") };
    let response = app
        .clone()
        .oneshot(get("/v1/tenants/t1/signing-keys", &broker))
        .await
        .unwrap();
    unsafe { std::env::remove_var("FELIX_CONTROLPLANE_ACCEPT_BROKER_AUDIENCE") };
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let api = token(&keys, vec!["tenant.manage:tenant:t1"]);
    let response = app
        .oneshot(get("/v1/tenants/t1/signing-keys", &api))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

use std::sync::Arc;

use anyhow::Result;
use axum::http::HeaderValue;
use axum::http::header::AUTHORIZATION;
use base64::Engine;
use serde_json::json;

use super::*;
use crate::api::AppState;
use crate::auth::idp_registry::IdpIssuerConfig;
use crate::config::{DEFAULT_CHANGE_RETENTION_MAX_ROWS, DEFAULT_CHANGES_LIMIT};
use crate::store::memory::InMemoryStore;
use crate::store::{AuthStore, ControlPlaneStore, StoreConfig};

#[test]
fn filters_by_requested_actions() {
    let perms = vec![
        "stream.publish:stream:t1/payments/*".to_string(),
        "stream.subscribe:stream:t1/payments/*".to_string(),
    ];
    let requested = vec!["stream.publish".to_string()];
    let filtered = filter_permissions(perms, Some(&requested), None, "t1");
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0], "stream.publish:stream:t1/payments/*");
}

fn narrow(perms: &[&str], resources: &[&str]) -> Vec<String> {
    let resources: Vec<String> = resources.iter().map(|value| value.to_string()).collect();
    let mut narrowed = filter_permissions(
        perms.iter().map(|value| value.to_string()).collect(),
        None,
        Some(&resources),
        "t1",
    );
    narrowed.sort();
    narrowed
}

/// Asking for one stream out of a namespace grant yields that stream, not the
/// namespace grant unchanged.
#[test]
fn a_resource_hint_narrows_a_broader_grant() {
    assert_eq!(
        narrow(
            &["stream.publish:stream:t1/payments/*"],
            &["stream:t1/payments/orders"]
        ),
        vec!["stream.publish:stream:t1/payments/orders"]
    );
    assert_eq!(
        narrow(
            &["stream.subscribe:stream:t1/*/*"],
            &["namespace:t1/payments"]
        ),
        vec!["stream.subscribe:stream:t1/payments/*"]
    );
}

#[test]
fn a_broader_hint_keeps_a_narrower_grant_as_is() {
    assert_eq!(
        narrow(
            &["stream.publish:stream:t1/payments/orders"],
            &["namespace:t1/payments"]
        ),
        vec!["stream.publish:stream:t1/payments/orders"]
    );
    assert_eq!(
        narrow(&["tenant.manage:tenant:t1"], &["tenant:t1"]),
        vec!["tenant.manage:tenant:t1"]
    );
}

/// A hint never widens: outside every grant, unparseable, or for another
/// tenant, it yields nothing.
#[test]
fn a_resource_hint_never_widens() {
    assert!(
        narrow(
            &["stream.publish:stream:t1/payments/*"],
            &["stream:t1/orders/x"]
        )
        .is_empty()
    );
    assert!(
        narrow(
            &["stream.publish:stream:t1/payments/*"],
            &["stream:t2/payments/x"]
        )
        .is_empty()
    );
    assert!(narrow(&["stream.publish:stream:t1/payments/*"], &["not an object"]).is_empty());
    // A stream hint does not turn a tenant grant into a stream-shaped one.
    assert!(narrow(&["tenant.manage:tenant:t1"], &["stream:t1/payments/orders"]).is_empty());
}

#[test]
fn adds_group_claim_groupings_with_group_prefix() {
    let mut groupings = Vec::new();
    let principal = "p:user-1";
    let groups = vec!["g1".to_string(), "ops".to_string()];
    add_group_claim_groupings(&mut groupings, principal, &groups);

    assert!(groupings.contains(&GroupingRule {
        user: principal.to_string(),
        role: "group:g1".to_string(),
    }));
    assert!(groupings.contains(&GroupingRule {
        user: principal.to_string(),
        role: "group:ops".to_string(),
    }));
}

/// An IdP group literally named `group:operators` is not the `operators`
/// group. Collapsing them would let whoever can name a group at the IdP, but
/// not take an existing name, borrow that group's grants.
#[test]
fn a_group_named_like_a_subject_stays_distinct() {
    let principal = "p:user-1";
    let mut plain = Vec::new();
    add_group_claim_groupings(&mut plain, principal, &["operators".to_string()]);
    let mut lookalike = Vec::new();
    add_group_claim_groupings(&mut lookalike, principal, &["group:operators".to_string()]);

    assert_eq!(plain[0].role, "group:operators");
    assert_ne!(
        lookalike[0].role, plain[0].role,
        "`group:operators` from the IdP was mapped onto the `operators` group",
    );
}

#[test]
fn dedupes_group_claim_groupings_against_existing_and_duplicates() {
    let principal = "p:user-1";
    let mut groupings = vec![GroupingRule {
        user: principal.to_string(),
        role: "group:g1".to_string(),
    }];
    let groups = vec!["g1".to_string(), "g1".to_string()];

    add_group_claim_groupings(&mut groupings, principal, &groups);

    assert_eq!(
        groupings
            .iter()
            .filter(|grouping| grouping.user == principal && grouping.role == "group:g1")
            .count(),
        1
    );
}

fn test_state(store: Arc<InMemoryStore>) -> AppState {
    crate::test_support::app_state_ready(store)
}

fn store_config() -> StoreConfig {
    StoreConfig {
        changes_limit: DEFAULT_CHANGES_LIMIT,
        change_retention_max_rows: Some(DEFAULT_CHANGE_RETENTION_MAX_ROWS),
    }
}

fn bearer_header(token: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    let value = format!("Bearer {token}");
    headers.insert(
        AUTHORIZATION,
        HeaderValue::from_str(&value).expect("auth header"),
    );
    headers
}

fn unsigned_es256_token(issuer: &str, kid: &str) -> String {
    let header = json!({
        "alg": "ES256",
        "kid": kid,
        "typ": "JWT"
    });
    let payload = json!({
        "iss": issuer
    });
    let header_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(serde_json::to_vec(&header).expect("header json"));
    let payload_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(serde_json::to_vec(&payload).expect("payload json"));
    format!("{header_b64}.{payload_b64}.sig")
}

#[tokio::test]
async fn exchange_token_rejects_missing_bearer() {
    let store = Arc::new(InMemoryStore::new(store_config()));
    let state = test_state(store);
    let headers = HeaderMap::new();
    let err = exchange_token(Path("t1".to_string()), State(state), headers, None, None)
        .await
        .expect_err("missing bearer");
    assert_eq!(err.status, axum::http::StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn exchange_token_rejects_unknown_tenant() {
    let store = Arc::new(InMemoryStore::new(store_config()));
    let state = test_state(store);
    let token = unsigned_es256_token("https://issuer.example", "kid1");
    let headers = bearer_header(&token);
    let err = exchange_token(Path("t1".to_string()), State(state), headers, None, None)
        .await
        .expect_err("unknown tenant");
    assert_eq!(err.status, axum::http::StatusCode::FORBIDDEN);
    assert!(err.body.message.contains("tenant not allowed"));
}

#[tokio::test]
async fn exchange_token_rejects_when_no_issuers_configured() -> Result<()> {
    let store = Arc::new(InMemoryStore::new(store_config()));
    store
        .create_tenant(crate::model::Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant".to_string(),
        })
        .await?;
    let state = test_state(store);
    let token = unsigned_es256_token("https://issuer.example", "kid1");
    let headers = bearer_header(&token);
    let err = exchange_token(Path("t1".to_string()), State(state), headers, None, None)
        .await
        .expect_err("no issuers");
    assert_eq!(err.status, axum::http::StatusCode::FORBIDDEN);
    assert!(err.body.message.contains("no issuers configured"));
    Ok(())
}

#[tokio::test]
async fn exchange_token_rejects_issuer_not_allowed() -> Result<()> {
    let store = Arc::new(InMemoryStore::new(store_config()));
    store
        .create_tenant(crate::model::Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant".to_string(),
        })
        .await?;
    store
        .upsert_idp_issuer(
            "t1",
            IdpIssuerConfig {
                issuer: "https://issuer.allowed".to_string(),
                audiences: vec!["aud".to_string()],
                discovery_url: None,
                jwks_url: None,
                claim_mappings: crate::auth::idp_registry::ClaimMappings::default(),
                ..Default::default()
            },
        )
        .await?;
    let state = test_state(store);
    let token = unsigned_es256_token("https://issuer.denied", "kid1");
    let headers = bearer_header(&token);
    let err = exchange_token(Path("t1".to_string()), State(state), headers, None, None)
        .await
        .expect_err("issuer not allowed");
    assert_eq!(err.status, axum::http::StatusCode::FORBIDDEN);
    assert!(err.body.message.contains("issuer not allowed"));
    Ok(())
}

/// Exchange refusals land in the refused-credentials counter like every other
/// control-plane credential check does.
#[test]
fn exchange_refusals_are_counted() {
    let recorder = crate::test_support::CountingRecorder::default();
    recorder.run(async {
        let store = Arc::new(InMemoryStore::new(store_config()));
        let state = test_state(store.clone());
        let _ = exchange_token(
            Path("t1".to_string()),
            State(state.clone()),
            HeaderMap::new(),
            None,
            None,
        )
        .await;
        let token = unsigned_es256_token("https://issuer.example", "kid1");
        let _ = exchange_token(
            Path("t1".to_string()),
            State(state.clone()),
            bearer_header(&token),
            None,
            None,
        )
        .await;

        store
            .create_tenant(crate::model::Tenant {
                tenant_id: "t1".to_string(),
                display_name: "Tenant".to_string(),
            })
            .await
            .expect("tenant");
        store
            .upsert_idp_issuer(
                "t1",
                IdpIssuerConfig {
                    issuer: "https://issuer.allowed".to_string(),
                    audiences: vec!["aud".to_string()],
                    discovery_url: None,
                    jwks_url: None,
                    claim_mappings: crate::auth::idp_registry::ClaimMappings::default(),
                    ..Default::default()
                },
            )
            .await
            .expect("issuer");
        let err = exchange_token(
            Path("t1".to_string()),
            State(state),
            bearer_header("not-a-jwt"),
            None,
            None,
        )
        .await
        .expect_err("garbage token");
        assert_eq!(err.status, axum::http::StatusCode::UNAUTHORIZED);
    });

    let rejected = |reason: &str| {
        recorder.count(&format!(
            "felix_controlplane_auth_rejected_total{{reason={reason}}}"
        ))
    };
    assert_eq!(rejected("missing_token"), 1);
    assert_eq!(rejected("forbidden"), 1, "unknown tenant");
    assert_eq!(rejected("invalid_token"), 1);
}

/// Two IdPs asserting the same group name are two different groups, and
/// neither is the bare name an older grant was written against.
#[test]
fn group_claims_are_scoped_by_issuer() {
    let corp = scoped_group("https://corp.example", "ops");
    let other = scoped_group("https://tenant-idp.example", "ops");
    assert_ne!(corp, other);

    let mut groupings = Vec::new();
    add_group_claim_groupings(&mut groupings, "p1", &[other]);
    assert_eq!(
        groupings,
        vec![GroupingRule {
            user: "p1".to_string(),
            role: "group:https://tenant-idp.example#ops".to_string(),
        }]
    );
    assert!(!groupings.iter().any(|g| g.role == "group:ops"));
}

#[test]
fn the_requested_audience_defaults_to_brokers_and_is_closed() {
    assert_eq!(token_audience(None).unwrap(), BROKER_AUDIENCE);
    assert_eq!(
        token_audience(Some("felix-controlplane")).unwrap(),
        CONTROLPLANE_AUDIENCE
    );
    assert!(token_audience(Some("anything-else")).is_err());
}

fn pairs(perms: &[&str], pairs: &[&str]) -> Vec<String> {
    let pairs: Vec<String> = pairs.iter().map(|value| value.to_string()).collect();
    let mut narrowed = filter_pairs(
        perms.iter().map(|value| value.to_string()).collect(),
        &pairs,
        "t1",
    );
    narrowed.sort();
    narrowed
}

/// What the cross product of `requested` and `resources` cannot say: read one
/// stream and write another.
#[test]
fn each_pair_is_narrowed_on_its_own() {
    assert_eq!(
        pairs(
            &[
                "stream.subscribe:stream:t1/rooms/*",
                "stream.publish:stream:t1/rooms/*",
            ],
            &[
                "stream.subscribe:stream:t1/rooms/a",
                "stream.publish:stream:t1/rooms/b",
            ],
        ),
        vec![
            "stream.publish:stream:t1/rooms/b",
            "stream.subscribe:stream:t1/rooms/a",
        ]
    );
}

#[test]
fn a_pair_cannot_add_an_action_the_grant_lacks() {
    assert!(
        pairs(
            &["stream.subscribe:stream:t1/rooms/*"],
            &["stream.publish:stream:t1/rooms/a"],
        )
        .is_empty()
    );
    // Exact match: a manage grant does not answer for the actions it implies.
    assert!(
        pairs(
            &["stream.manage:stream:t1/rooms/*"],
            &["stream.publish:stream:t1/rooms/a"],
        )
        .is_empty()
    );
}

#[test]
fn a_broader_pair_keeps_the_grant_as_is() {
    for broader in [
        "stream.subscribe:stream:t1/rooms/*",
        "stream.subscribe:stream:t1/*/*",
        "stream.subscribe:namespace:t1/rooms",
        "stream.subscribe:tenant:t1",
    ] {
        assert_eq!(
            pairs(&["stream.subscribe:stream:t1/rooms/a"], &[broader]),
            vec!["stream.subscribe:stream:t1/rooms/a"],
            "{broader}"
        );
    }
}

/// Pairs do not borrow from one another: holding subscribe on `a` and
/// publish on `b` gives nothing when asking the other way round.
#[test]
fn pairs_do_not_mix_grants_across_resources() {
    let granted = [
        "stream.subscribe:stream:t1/rooms/a",
        "stream.publish:stream:t1/rooms/b",
    ];
    assert!(
        pairs(
            &granted,
            &[
                "stream.publish:stream:t1/rooms/a",
                "stream.subscribe:stream:t1/rooms/b",
            ],
        )
        .is_empty()
    );
    assert_eq!(
        pairs(
            &granted,
            &[
                "stream.subscribe:stream:t1/rooms/a",
                "stream.publish:stream:t1/rooms/a",
            ],
        ),
        vec!["stream.subscribe:stream:t1/rooms/a"]
    );
}

#[test]
fn a_pair_outside_every_grant_yields_nothing() {
    let granted = ["stream.publish:stream:t1/rooms/*"];
    for outside in [
        "stream.publish:stream:t1/other/x",
        "stream.publish:stream:t2/rooms/x",
        "stream.publish:not an object",
        "stream.publish",
        "stream.publish:tenant:t2",
        // A stream pair does not turn a tenant grant stream-shaped either.
        "tenant.manage:stream:t1/rooms/x",
    ] {
        assert!(pairs(&granted, &[outside]).is_empty(), "{outside}");
    }
    assert!(
        pairs(
            &["tenant.manage:tenant:t1"],
            &["tenant.manage:stream:t1/rooms/x"]
        )
        .is_empty()
    );
}

/// Over a grid of grants and pairs, every permission kept is inside a grant
/// with its action and inside a pair with its action.
#[test]
fn no_pair_ever_widens_a_grant() {
    use crate::auth::rbac::authorize::object_within_scope;

    let objects = [
        "tenant:t1",
        "namespace:t1/rooms",
        "namespace:t1/other",
        "stream:t1/*/*",
        "stream:t1/rooms/*",
        "stream:t1/rooms/a",
        "stream:t1/rooms/b",
        "stream:t1/other/a",
        "cache:t1/*/*",
        "cache:t1/rooms/c",
        "group:t1/rooms/a/g",
    ];
    let actions = [
        "stream.publish",
        "stream.subscribe",
        "cache.read",
        "tenant.manage",
    ];
    let all: Vec<String> = actions
        .iter()
        .flat_map(|action| {
            objects
                .iter()
                .map(move |object| format!("{action}:{object}"))
        })
        .collect();
    let within = |kept: &str, set: &[String]| {
        let (action, object) = kept.split_once(':').unwrap();
        let object = parse_object(object, "t1").unwrap();
        set.iter().any(|perm| {
            let (a, o) = perm.split_once(':').unwrap();
            a == action && object_within_scope(&parse_object(o, "t1").unwrap(), &object)
        })
    };
    for (i, first) in all.iter().enumerate() {
        for second in all.iter().skip(i) {
            let granted = vec![first.clone(), second.clone()];
            for asked_first in &all {
                for asked_second in [asked_first, &all[(i * 7) % all.len()]] {
                    let asked = vec![asked_first.clone(), asked_second.clone()];
                    for kept in filter_pairs(granted.clone(), &asked, "t1") {
                        assert!(within(&kept, &granted), "{kept} not granted by {granted:?}");
                        assert!(within(&kept, &asked), "{kept} not asked for in {asked:?}");
                    }
                }
            }
        }
    }
}

fn request(
    requested: Option<&[&str]>,
    resources: Option<&[&str]>,
    permissions: Option<&[&str]>,
) -> TokenExchangeRequest {
    let owned = |values: Option<&[&str]>| {
        values.map(|values| values.iter().map(|value| value.to_string()).collect())
    };
    TokenExchangeRequest {
        requested: owned(requested),
        resources: owned(resources),
        permissions: owned(permissions),
        ..TokenExchangeRequest::default()
    }
}

#[test]
fn permissions_cannot_be_mixed_with_the_older_fields() {
    let pair: &[&str] = &["stream.publish:stream:t1/rooms/a"];
    for refused in [
        // Without `requested: []` an older control plane would mint full rights.
        request(None, None, Some(pair)),
        request(Some(&["stream.publish"]), None, Some(pair)),
        request(Some(&[]), Some(&["stream:t1/rooms/a"]), Some(pair)),
        request(Some(&[]), None, Some(&["stream.publish:stream:t2/rooms/a"])),
        request(
            Some(&[]),
            None,
            Some(&["nonsense.action:stream:t1/rooms/a"]),
        ),
        request(Some(&[]), None, Some(&["stream.publish"])),
    ] {
        let err = narrowing_for(&refused, "t1", BROKER_AUDIENCE).expect_err("refused");
        assert_eq!(err.status, axum::http::StatusCode::BAD_REQUEST);
    }
    for accepted in [
        request(Some(&[]), None, Some(pair)),
        request(Some(&[]), Some(&[]), Some(pair)),
    ] {
        let narrowing = narrowing_for(&accepted, "t1", BROKER_AUDIENCE).expect("accepted");
        assert_eq!(narrowing.requested, Some(Vec::new()));
        assert_eq!(narrowing.resources, None);
        assert_eq!(
            narrowing.permissions,
            Some(vec!["stream.publish:stream:t1/rooms/a".to_string()])
        );
    }
}

/// A request without `permissions` records exactly what it did before, so an
/// older control plane reads the same record.
#[test]
fn the_older_fields_record_as_before() {
    let narrowing = narrowing_for(
        &request(
            Some(&["stream.publish"]),
            Some(&["stream:t1/rooms/a"]),
            None,
        ),
        "t1",
        BROKER_AUDIENCE,
    )
    .expect("accepted");
    assert_eq!(
        serde_json::to_value(&narrowing).unwrap(),
        json!({
            "requested": ["stream.publish"],
            "resources": ["stream:t1/rooms/a"],
            "audience": "felix-broker",
        })
    );
    let perms = vec!["stream.publish:stream:t1/rooms/*".to_string()];
    assert_eq!(
        narrow_permissions(perms.clone(), &narrowing, "t1"),
        filter_permissions(
            perms,
            Some(&["stream.publish".to_string()]),
            Some(&["stream:t1/rooms/a".to_string()]),
            "t1"
        )
    );
}

/// What a control plane that predates `permissions` does with a pair record:
/// it sees only `requested: []` and narrows to nothing.
#[test]
fn an_older_reader_of_a_pair_record_narrows_to_nothing() {
    let narrowing = narrowing_for(
        &request(Some(&[]), None, Some(&["stream.publish:stream:t1/rooms/a"])),
        "t1",
        BROKER_AUDIENCE,
    )
    .expect("accepted");
    let perms = vec!["stream.publish:stream:t1/rooms/*".to_string()];
    let older = Narrowing {
        permissions: None,
        ..narrowing.clone()
    };
    assert!(narrow_permissions(perms.clone(), &older, "t1").is_empty());
    assert_eq!(
        narrow_permissions(perms, &narrowing, "t1"),
        vec!["stream.publish:stream:t1/rooms/a"]
    );
}

fn connection_only() -> TokenExchangeRequest {
    TokenExchangeRequest {
        requested: Some(vec![]),
        permissions: Some(vec![]),
        ..TokenExchangeRequest::default()
    }
}

fn delegate_grant() -> crate::auth::rbac::policy_store::PolicyRule {
    crate::auth::rbac::policy_store::PolicyRule {
        subject: "p:gateway".to_string(),
        object: "tenant:t1".to_string(),
        action: "token.delegate".to_string(),
    }
}

/// A gateway that may delegate gets a broker token with no permissions for
/// its own connections, keeps it across refreshes, and loses it with
/// `token.delegate`.
#[tokio::test]
async fn a_delegating_gateway_gets_a_connection_only_token() {
    let (store, keys) = crate::test_support::one_shard_cluster().await;
    store
        .add_rbac_policy("t1", delegate_grant())
        .await
        .expect("policy");
    let state = crate::test_support::app_state_ready(store.clone());

    let minted = mint_for_principal(
        &state,
        "t1",
        "p:gateway",
        &[],
        &connection_only(),
        BROKER_AUDIENCE,
        None,
    )
    .await
    .expect("connection-only token");
    let claims = crate::auth::felix_token::verify_token(&keys, "t1", &minted.felix_token, 0)
        .expect("verify");
    assert_eq!(claims.sub, "p:gateway");
    assert!(claims.perms.is_empty(), "{:?}", claims.perms);

    let refresh = |token: String| {
        crate::auth::refresh::refresh_token_handler(
            Path("t1".to_string()),
            State(state.clone()),
            None,
            Json(crate::auth::refresh::TokenRefreshRequest {
                refresh_token: token,
                audience: None,
            }),
        )
    };
    let Json(refreshed) = refresh(minted.refresh_token.clone().expect("refresh token"))
        .await
        .expect("refreshed");
    let claims = crate::auth::felix_token::verify_token(&keys, "t1", &refreshed.felix_token, 0)
        .expect("verify");
    assert!(claims.perms.is_empty(), "{:?}", claims.perms);

    store
        .remove_rbac_policy("t1", delegate_grant())
        .await
        .expect("remove");
    let err = refresh(refreshed.refresh_token)
        .await
        .expect_err("refused without token.delegate");
    assert_eq!(err.status, axum::http::StatusCode::FORBIDDEN);
}

/// Without `token.delegate` on the whole tenant, or for the control-plane
/// audience, an empty token is still "no permissions". So is a delegating
/// gateway's ordinary exchange: it has to ask for a connection-only token.
#[tokio::test]
async fn only_a_delegating_gateway_gets_an_empty_token_and_only_when_it_asks() {
    let (store, _keys) = crate::test_support::one_shard_cluster().await;
    store
        .add_rbac_policy(
            "t1",
            crate::auth::rbac::policy_store::PolicyRule {
                subject: "p:user".to_string(),
                object: "stream:t1/ns/feed".to_string(),
                action: "stream.publish".to_string(),
            },
        )
        .await
        .expect("policy");
    store
        .add_rbac_policy("t1", delegate_grant())
        .await
        .expect("policy");
    let state = crate::test_support::app_state_ready(store);

    for (principal, request, audience) in [
        ("p:user", connection_only(), BROKER_AUDIENCE),
        (
            "p:gateway",
            TokenExchangeRequest::default(),
            BROKER_AUDIENCE,
        ),
        ("p:gateway", connection_only(), CONTROLPLANE_AUDIENCE),
    ] {
        let err = mint_for_principal(&state, "t1", principal, &[], &request, audience, None)
            .await
            .err()
            .unwrap_or_else(|| panic!("{principal} {audience} minted an empty token"));
        assert_eq!(err.status, axum::http::StatusCode::FORBIDDEN, "{principal}");
    }
}

/// **A failed fleet-feature read costs the token only `stream.trim`.** It
/// used to fail every exchange, refresh and delegation.
#[test]
fn a_failed_fleet_read_leaves_off_stream_trim_and_mints_the_rest() {
    let perms = vec![
        "stream.trim:stream:t1/payments/ledger".to_string(),
        "stream.publish:stream:t1/payments/ledger".to_string(),
    ];
    let unreadable = Err(crate::api::error::api_internal_message("read failed"));
    let minted = for_fleet(perms, BROKER_AUDIENCE, finalized_or_closed(unreadable));
    assert_eq!(minted, ["stream.publish:stream:t1/payments/ledger"]);
    assert!(finalized_or_closed(Ok(true)));
}

/// Only the control plane checks `stream.create`, and a broker refuses a token
/// naming an action it cannot parse.
#[test]
fn stream_create_stays_off_broker_tokens() {
    let perms = vec![
        "stream.create:stream:t1/payments/*".to_string(),
        "stream.publish:stream:t1/payments/*".to_string(),
    ];
    assert_eq!(
        for_audience(perms.clone(), BROKER_AUDIENCE),
        vec!["stream.publish:stream:t1/payments/*".to_string()]
    );
    assert_eq!(
        for_audience(
            perms.clone(),
            crate::auth::felix_token::CONTROLPLANE_AUDIENCE
        ),
        perms
    );
}

tokio::task_local! {
    /// A revocation, at this cutoff, written between storing an exchange's
    /// refresh token and checking the cutoff again.
    pub(super) static REVOKE_AFTER_STORE: i64;
}

fn reader_grant(principal: &str) -> crate::auth::rbac::policy_store::PolicyRule {
    crate::auth::rbac::policy_store::PolicyRule {
        subject: principal.to_string(),
        object: "stream:t1/ns/feed".to_string(),
        action: "stream.subscribe".to_string(),
    }
}

/// A store with `p:user` granted a read, and a state whose IdP clock skew is
/// `skew_secs`.
async fn revocable(skew_secs: u64) -> (AppState, crate::auth::felix_token::TenantSigningKeys) {
    let (store, keys) = crate::test_support::one_shard_cluster().await;
    store
        .add_rbac_policy("t1", reader_grant("p:user"))
        .await
        .expect("policy");
    let mut state = crate::test_support::app_state_ready(store);
    state.oidc_validator = crate::auth::oidc::UpstreamOidcValidator::new(
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        skew_secs,
    );
    (state, keys)
}

async fn exchange_issued_at(
    state: &AppState,
    issued_at: i64,
) -> Result<TokenExchangeResponse, ApiError> {
    mint_for_assertion(
        state,
        "t1",
        "p:user",
        &[],
        &TokenExchangeRequest::default(),
        BROKER_AUDIENCE,
        None,
        Some(&Assertion {
            issued_at,
            expires_at: crate::auth::refresh::now_secs() + 3600,
            refresh_ttl_cap: None,
        }),
    )
    .await
}

/// How many live refresh tokens `p:user` holds, ending them.
async fn live_chains(state: &AppState) -> u64 {
    state
        .store
        .revoke_refresh_tokens_for_principal("t1", "p:user")
        .await
        .expect("count")
}

/// **An IdP token issued before an explicit revocation of its principal does
/// not exchange.** Neither a token nor a refresh chain comes out of it,
/// however long the IdP token has left.
#[tokio::test]
async fn an_idp_token_issued_before_a_revocation_is_refused() {
    let (state, _keys) = revocable(60).await;
    let revoked_at = crate::auth::refresh::now_secs();
    state
        .store
        .revoke_principals_explicitly("t1", vec!["p:user".into()], revoked_at)
        .await
        .expect("revoke");

    for issued_at in [revoked_at - 1, revoked_at, revoked_at + 60] {
        let err = exchange_issued_at(&state, issued_at)
            .await
            .err()
            .unwrap_or_else(|| panic!("an IdP token issued at {issued_at} exchanged"));
        assert_eq!(err.status, axum::http::StatusCode::UNAUTHORIZED);
    }
    assert_eq!(live_chains(&state).await, 0);

    // An explicit revocation of the whole tenant counts too.
    let (state, _keys) = revocable(60).await;
    state
        .store
        .revoke_principals_explicitly(
            "t1",
            vec![crate::auth::revocation::ALL_PRINCIPALS.into()],
            revoked_at,
        )
        .await
        .expect("revoke");
    let err = exchange_issued_at(&state, revoked_at - 1)
        .await
        .expect_err("refused");
    assert_eq!(err.status, axum::http::StatusCode::UNAUTHORIZED);
}

/// An IdP token issued after the cutoff plus the clock skew exchanges, and
/// one with no revocation behind it exchanges whatever its age.
#[tokio::test]
async fn an_idp_token_issued_past_the_cutoff_and_skew_exchanges() {
    let (state, _keys) = revocable(60).await;
    let now = crate::auth::refresh::now_secs();
    exchange_issued_at(&state, now - 3_600)
        .await
        .expect("no revocation");

    let revoked_at = now - 120;
    state
        .store
        .revoke_principals_explicitly("t1", vec!["p:user".into()], revoked_at)
        .await
        .expect("revoke");
    exchange_issued_at(&state, revoked_at + 61)
        .await
        .expect("issued past the cutoff and the skew");
}

/// **An RBAC edit's cutoff does not refuse the IdP token.** It ends what Felix
/// minted under the old rules; an exchange of an IdP token from before it
/// waits out the second and mints under the current rules.
#[tokio::test]
async fn an_rbac_cutoff_waits_and_mints_from_an_older_idp_token() {
    for principal_id in ["p:user", crate::auth::revocation::ALL_PRINCIPALS] {
        let (state, keys) = revocable(60).await;
        let revoked_at = crate::auth::refresh::now_secs();
        state
            .store
            .revoke_principals("t1", vec![principal_id.into()], revoked_at)
            .await
            .expect("revoke");
        let minted = exchange_issued_at(&state, revoked_at - 600)
            .await
            .unwrap_or_else(|err| panic!("refused under {principal_id}: {}", err.status));
        let claims = crate::auth::felix_token::verify_token(&keys, "t1", &minted.felix_token, 0)
            .expect("verify");
        assert!(
            claims.iat > revoked_at,
            "minted at {} under a cutoff of {revoked_at}",
            claims.iat
        );
    }
}

/// With both kinds on one principal, the explicit one decides: an IdP token
/// from before it is refused, one from between it and a later RBAC edit
/// exchanges.
#[tokio::test]
async fn an_explicit_cutoff_refuses_under_an_rbac_one_too() {
    let (state, _keys) = revocable(60).await;
    let now = crate::auth::refresh::now_secs();
    state
        .store
        .revoke_principals_explicitly("t1", vec!["p:user".into()], now - 200)
        .await
        .expect("explicit");
    state
        .store
        .revoke_principals("t1", vec!["p:user".into()], now)
        .await
        .expect("rbac");
    let err = exchange_issued_at(&state, now - 150)
        .await
        .expect_err("refused");
    assert_eq!(err.status, axum::http::StatusCode::UNAUTHORIZED);
    exchange_issued_at(&state, now - 100)
        .await
        .expect("issued past the explicit cutoff");

    // The other order: an RBAC edit does not lower the explicit cutoff.
    state
        .store
        .revoke_principals_explicitly("t1", vec!["p:user".into()], now)
        .await
        .expect("explicit");
    state
        .store
        .revoke_principals("t1", vec!["p:user".into()], now - 300)
        .await
        .expect("rbac");
    let err = exchange_issued_at(&state, now - 1)
        .await
        .expect_err("refused");
    assert_eq!(err.status, axum::http::StatusCode::UNAUTHORIZED);
}

/// With no skew, an IdP token issued in the second after a revocation made
/// this second exchanges, and the mint waits so the token it hands back is
/// issued after the cutoff.
#[tokio::test]
async fn a_mint_in_the_second_of_a_revocation_waits_it_out() {
    let (state, keys) = revocable(0).await;
    let revoked_at = crate::auth::refresh::now_secs();
    state
        .store
        .revoke_principals_explicitly("t1", vec!["p:user".into()], revoked_at)
        .await
        .expect("revoke");
    let minted = exchange_issued_at(&state, revoked_at + 1)
        .await
        .expect("issued after the cutoff");
    let claims = crate::auth::felix_token::verify_token(&keys, "t1", &minted.felix_token, 0)
        .expect("verify");
    assert!(
        claims.iat > revoked_at,
        "minted at {} under a cutoff of {revoked_at}",
        claims.iat
    );
}

/// **A revocation that lands while an exchange is minting ends the chain it
/// stores.** Revoking ends the principal's chains, so one stored just after
/// that would otherwise live out its TTL.
#[tokio::test]
async fn a_revocation_during_an_exchange_ends_its_chain() {
    let (state, _keys) = revocable(60).await;
    let now = crate::auth::refresh::now_secs();
    let err = REVOKE_AFTER_STORE
        .scope(now, exchange_issued_at(&state, now - 1))
        .await
        .expect_err("refused");
    assert_eq!(err.status, axum::http::StatusCode::UNAUTHORIZED);
    assert_eq!(live_chains(&state).await, 0);
}

/// **`refresh-tokens/revoke` writes the cutoff before it ends chains.** An
/// exchange that lands between the two writes is refused; in the other
/// order it would store a chain after they were ended, see no cutoff yet,
/// and keep it.
#[tokio::test]
async fn an_exchange_between_the_revoke_writes_keeps_no_chain() {
    let (state, _keys) = revocable(60).await;
    let issued_at = crate::auth::refresh::now_secs() - 1;
    let exchanged = Arc::new(std::sync::Mutex::new(None));
    let between: crate::auth::admin::tests::Between = {
        let (state, exchanged) = (state.clone(), exchanged.clone());
        Arc::new(move || {
            let (state, exchanged) = (state.clone(), exchanged.clone());
            Box::pin(async move {
                let status = exchange_issued_at(&state, issued_at)
                    .await
                    .map_or_else(|err| err.status, |_| axum::http::StatusCode::OK);
                *exchanged.lock().expect("lock") = Some(status);
            })
        })
    };
    crate::auth::admin::tests::BETWEEN_CUTOFF_AND_CHAINS
        .scope(between, crate::auth::admin::cut_off(&state, "t1", "p:user"))
        .await
        .expect("cut off");
    assert_eq!(
        *exchanged.lock().expect("lock"),
        Some(axum::http::StatusCode::UNAUTHORIZED)
    );
    assert_eq!(live_chains(&state).await, 0);
}

/// An identity provider whose tokens are single use, with its key held
/// inline so nothing is fetched.
struct SingleUseIdp {
    cfg: IdpIssuerConfig,
    pkcs8: Vec<u8>,
}

impl SingleUseIdp {
    const ISSUER: &str = "https://idp.invalid";

    fn new() -> Self {
        use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair as _};
        let rng = aws_lc_rs::rand::SystemRandom::new();
        let pkcs8 =
            EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).expect("ec key");
        let key = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref())
            .expect("ec pkcs8");
        // Uncompressed point: 0x04 || x || y.
        let point = key.public_key().as_ref();
        let b64 = |bytes: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
        let jwks = json!({"keys": [{
            "kty": "EC", "kid": "k1", "alg": "ES256", "use": "sig", "crv": "P-256",
            "x": b64(&point[1..33]), "y": b64(&point[33..65]),
        }]});
        Self {
            cfg: IdpIssuerConfig {
                issuer: Self::ISSUER.to_string(),
                audiences: vec!["felix".to_string()],
                jwks: Some(serde_json::from_value(jwks).expect("jwks")),
                single_use_jti: true,
                max_token_lifetime_seconds: Some(120),
                ..Default::default()
            },
            pkcs8: pkcs8.as_ref().to_vec(),
        }
    }

    fn token(&self, jti: &str) -> String {
        let now = chrono::Utc::now().timestamp();
        self.sign(&json!({
            "iss": Self::ISSUER, "sub": "machine", "aud": "felix",
            "iat": now, "exp": now + 60, "jti": jti,
        }))
    }

    fn sign(&self, claims: &serde_json::Value) -> String {
        let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::ES256);
        header.kid = Some("k1".to_string());
        jsonwebtoken::encode(
            &header,
            claims,
            &jsonwebtoken::EncodingKey::from_ec_der(&self.pkcs8),
        )
        .expect("token")
    }
}

async fn exchange_with(state: &AppState, token: &str) -> Result<(), axum::http::StatusCode> {
    exchange_token(
        Path("t1".to_string()),
        State(state.clone()),
        bearer_header(token),
        None,
        None,
    )
    .await
    .map(|_| ())
    .map_err(|err| err.status)
}

/// **A single-use token is refused by every replica once one accepted it**
/// (#2844). Each `AppState` stands for a control plane replica with its own
/// validator; they share only the store, which is what Raft replicates. A
/// record held by the validator would let the second replica accept the
/// replay.
#[tokio::test]
async fn a_single_use_token_exchanges_once_across_replicas() {
    let idp = SingleUseIdp::new();
    let (store, _keys) = crate::test_support::one_shard_cluster().await;
    let principal = crate::auth::principal::from_claims(SingleUseIdp::ISSUER, "machine", vec![]);
    store
        .add_rbac_policy("t1", reader_grant(&principal.principal_id))
        .await
        .expect("policy");
    store
        .upsert_idp_issuer("t1", idp.cfg.clone())
        .await
        .expect("issuer");
    let first = crate::test_support::app_state_ready(store.clone());
    let second = crate::test_support::app_state_ready(store);

    let token = idp.token("a");
    exchange_with(&first, &token).await.expect("first use");
    for replica in [&second, &first] {
        assert_eq!(
            exchange_with(replica, &token).await,
            Err(axum::http::StatusCode::UNAUTHORIZED),
            "a replay exchanged"
        );
    }
    exchange_with(&second, &idp.token("b"))
        .await
        .expect("another jti");
}

/// An issuer like [`SingleUseIdp`]'s, without single use, whose refresh
/// setting is `refresh_ttl_seconds`; and a store where its `machine` may read.
async fn lifetime_idp(refresh_ttl_seconds: Option<u64>) -> (SingleUseIdp, AppState) {
    let mut idp = SingleUseIdp::new();
    idp.cfg.single_use_jti = false;
    idp.cfg.max_token_lifetime_seconds = None;
    idp.cfg.refresh_ttl_seconds = refresh_ttl_seconds;
    let (store, _keys) = crate::test_support::one_shard_cluster().await;
    let principal = crate::auth::principal::from_claims(SingleUseIdp::ISSUER, "machine", vec![]);
    store
        .add_rbac_policy("t1", reader_grant(&principal.principal_id))
        .await
        .expect("policy");
    store
        .upsert_idp_issuer("t1", idp.cfg.clone())
        .await
        .expect("issuer");
    (idp, crate::test_support::app_state_ready(store))
}

/// A `machine` token from [`SingleUseIdp::ISSUER`] that expires in `lifetime`
/// seconds, with `extra` claims added.
fn id_token(idp: &SingleUseIdp, lifetime: i64, extra: serde_json::Value) -> (String, i64) {
    let now = chrono::Utc::now().timestamp();
    let mut claims = json!({
        "iss": SingleUseIdp::ISSUER, "sub": "machine", "aud": "felix",
        "iat": now, "exp": now + lifetime,
    });
    for (key, value) in extra.as_object().expect("object") {
        claims[key] = value.clone();
    }
    (idp.sign(&claims), now + lifetime)
}

async fn exchange_full(
    state: &AppState,
    token: &str,
) -> Result<TokenExchangeResponse, axum::http::StatusCode> {
    exchange_token(
        Path("t1".to_string()),
        State(state.clone()),
        bearer_header(token),
        None,
        None,
    )
    .await
    .map(|Json(response)| response)
    .map_err(|err| err.status)
}

/// The `exp` of a minted Felix token, read without checking its signature.
fn felix_exp(token: &str) -> i64 {
    let payload = token.split('.').nth(1).expect("payload");
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .expect("base64");
    let claims: serde_json::Value = serde_json::from_slice(&bytes).expect("claims");
    claims["exp"].as_i64().expect("exp")
}

/// **An exchanged token never outlives the IdP token** (#3600). A 60-second
/// IdP token used to become a 900-second Felix token.
#[tokio::test]
async fn the_access_token_expires_with_the_id_token() {
    let (idp, state) = lifetime_idp(None).await;
    let (token, id_exp) = id_token(&idp, 60, json!({}));
    let minted = exchange_full(&state, &token).await.expect("exchange");
    assert!(felix_exp(&minted.felix_token) <= id_exp);
    assert!(minted.expires_in <= 60, "expires_in {}", minted.expires_in);
}

/// An IdP token that outlives the access TTL leaves it as it was.
#[tokio::test]
async fn a_long_id_token_keeps_the_access_ttl() {
    let (idp, state) = lifetime_idp(None).await;
    let (token, _) = id_token(&idp, 7200, json!({}));
    let minted = exchange_full(&state, &token).await.expect("exchange");
    assert_eq!(minted.expires_in, access_token_ttl().as_secs());
    assert_eq!(
        minted.refresh_expires_in,
        Some(crate::auth::refresh::refresh_ttl().as_secs())
    );
}

/// **An issuer with `refresh_ttl_seconds: 0` gets no refresh token**, and
/// the response leaves both refresh fields out.
#[tokio::test]
async fn an_issuer_refresh_ttl_of_zero_issues_no_refresh_token() {
    let (idp, state) = lifetime_idp(Some(0)).await;
    let (token, _) = id_token(&idp, 60, json!({}));
    let minted = exchange_full(&state, &token).await.expect("exchange");
    assert!(minted.refresh_token.is_none());
    let body = serde_json::to_value(&minted).expect("json");
    assert!(body.get("refresh_token").is_none(), "{body}");
    assert!(body.get("refresh_expires_in").is_none(), "{body}");
    let principal = crate::auth::principal::from_claims(SingleUseIdp::ISSUER, "machine", vec![]);
    let chains = state
        .store
        .revoke_refresh_tokens_for_principal("t1", &principal.principal_id)
        .await
        .expect("count");
    assert_eq!(chains, 0);
}

/// The issuer's setting shortens the chain.
#[tokio::test]
async fn an_issuer_refresh_ttl_shortens_the_chain() {
    let (idp, state) = lifetime_idp(Some(600)).await;
    let (token, _) = id_token(&idp, 60, json!({}));
    let minted = exchange_full(&state, &token).await.expect("exchange");
    assert_eq!(minted.refresh_expires_in, Some(600));
}

/// **The `felix_refresh_ttl` claim shortens the chain and cannot extend
/// it**, past either the issuer's setting or the global default.
#[tokio::test]
async fn the_refresh_claim_only_shortens() {
    let global = crate::auth::refresh::refresh_ttl().as_secs();
    for (setting, claim, expected) in [
        (None, 120, Some(120)),
        (Some(600), 120, Some(120)),
        (Some(600), 6000, Some(600)),
        (None, global + 1000, Some(global)),
        (Some(600), 0, None),
    ] {
        let (idp, state) = lifetime_idp(setting).await;
        let (token, _) = id_token(&idp, 60, json!({ "felix_refresh_ttl": claim }));
        let minted = exchange_full(&state, &token).await.expect("exchange");
        assert_eq!(
            minted.refresh_expires_in, expected,
            "setting {setting:?}, claim {claim}"
        );
        assert_eq!(minted.refresh_token.is_some(), expected.is_some());
    }
}

/// **A malformed `felix_refresh_ttl` is refused**, not ignored: ignoring it
/// would grant the longer default the issuer meant to shorten.
#[tokio::test]
async fn a_malformed_refresh_claim_is_refused() {
    let (idp, state) = lifetime_idp(None).await;
    for claim in [json!(-1), json!("60"), json!(1.5), json!(null), json!(true)] {
        let (token, _) = id_token(&idp, 60, json!({ "felix_refresh_ttl": claim }));
        assert_eq!(
            exchange_full(&state, &token).await.err(),
            Some(axum::http::StatusCode::UNAUTHORIZED),
            "claim {claim}"
        );
    }
}

/// The record behind a refresh token from an exchange answer.
async fn chain_of(
    state: &AppState,
    minted: &TokenExchangeResponse,
) -> crate::auth::refresh_token::RefreshToken {
    let presented = minted.refresh_token.as_deref().expect("refresh token");
    let (token_id, _) = crate::auth::refresh_token::split(presented).expect("token");
    state
        .store
        .peek_refresh_token("t1", token_id)
        .await
        .expect("peek")
        .expect("stored")
}

/// **Only a chain an IdP token started has a fixed end.** A token minted
/// for a principal with no IdP token behind it, as the bootstrap listener
/// does for a node credential, starts a chain that slides as before.
#[tokio::test]
async fn only_an_exchanged_chain_has_a_fixed_end() {
    let (idp, state) = lifetime_idp(None).await;
    let (token, _) = id_token(&idp, 60, json!({}));
    let exchanged = exchange_full(&state, &token).await.expect("exchange");
    let record = chain_of(&state, &exchanged).await;
    assert_eq!(record.chain_expires_at_secs, Some(record.expires_at_secs));

    let principal = crate::auth::principal::from_claims(SingleUseIdp::ISSUER, "machine", vec![]);
    let minted = mint_for_principal(
        &state,
        "t1",
        &principal.principal_id,
        &[],
        &TokenExchangeRequest::default(),
        BROKER_AUDIENCE,
        None,
    )
    .await
    .expect("mint");
    assert_eq!(chain_of(&state, &minted).await.chain_expires_at_secs, None);
}

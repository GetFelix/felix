//! Integration tests for the token exchange endpoint.
//!
//! Validate that upstream IdP tokens are exchanged for Felix EdDSA tokens with
//! correct tenant scoping and RBAC-derived permissions.
//!
//! - Upstream IdP algorithms are controlled by OIDC allowlist config; these tests use RS256 fixtures.
//! - Felix-issued tokens must be EdDSA and include `iss`, `aud`, and `tid`.
//! - Exchange never widens permissions beyond RBAC policies.
//!
//! - The IdP RSA key is generated per test binary.
//! - Private keys and tokens must not be logged in production code.
//!
//! - Tests spawn a local JWKS server on a random port to avoid collisions.
//! - Async ordering is controlled by awaiting server bind before requests.
//!
//! Run with `cargo test -p felix-controlplane-service auth_exchange` to execute these tests.
use std::net::SocketAddr;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ed25519_dalek::SigningKey as Ed25519SigningKey;
use felix_controlplane_service::api::types::{FeatureFlags, Region};
use felix_controlplane_service::api::{AppState, build_router};
use felix_controlplane_service::auth::felix_token::{FelixClaims, SigningKey, TenantSigningKeys};
use felix_controlplane_service::auth::idp_registry::{ClaimMappings, IdpIssuerConfig};
use felix_controlplane_service::auth::oidc::UpstreamOidcValidator;
use felix_controlplane_service::auth::principal::principal_id;
use felix_controlplane_service::auth::rbac::policy_store::{GroupingRule, PolicyRule};
use felix_controlplane_service::model::Tenant;
use felix_controlplane_service::store::{MetadataStore, StoreConfig};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};
use serde_json::json;
use tower::ServiceExt;

use crate::common::read_json;

// The upstream IdP's RSA key is generated per test binary so no private key
// lives in the repo. It must never be used for Felix-issued tokens.
struct IdpKey {
    pem: String,
    n: String,
    e: String,
}

fn idp_key() -> &'static IdpKey {
    static KEY: std::sync::OnceLock<IdpKey> = std::sync::OnceLock::new();
    KEY.get_or_init(|| {
        use aws_lc_rs::encoding::AsDer;
        use aws_lc_rs::rsa::{KeyPair, KeySize, PublicKeyComponents};
        use aws_lc_rs::signature::KeyPair as _;
        use base64::engine::general_purpose::STANDARD;

        let rsa = KeyPair::generate(KeySize::Rsa2048).expect("rsa key");
        let der = rsa.as_der().expect("pkcs8 der");
        let body = STANDARD.encode(der.as_ref());
        let lines: Vec<&str> = body
            .as_bytes()
            .chunks(64)
            .map(|c| std::str::from_utf8(c).expect("base64 is ascii"))
            .collect();
        let public: PublicKeyComponents<Vec<u8>> = (&rsa.public_key().clone()).into();
        IdpKey {
            pem: format!(
                "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
                lines.join("\n")
            ),
            n: URL_SAFE_NO_PAD.encode(&public.n),
            e: URL_SAFE_NO_PAD.encode(&public.e),
        }
    })
}
const FELIX_PRIVATE_KEY: [u8; 32] = [9u8; 32];

// Test helper to verify a Felix token using the provided tenant signing keys.
fn verify_token(
    keys: &TenantSigningKeys,
    tenant_id: &str,
    token: &str,
) -> Result<FelixClaims, jsonwebtoken::errors::Error> {
    let header = jsonwebtoken::decode_header(token)?;
    if header.alg != Algorithm::EdDSA {
        return Err(jsonwebtoken::errors::Error::from(
            jsonwebtoken::errors::ErrorKind::InvalidToken,
        ));
    }
    // Mirrors production: a `kid` that names no tenant key is rejected.
    if let Some(kid) = header.kid.as_deref()
        && !keys.all_keys().any(|key| key.kid == kid)
    {
        return Err(jsonwebtoken::errors::Error::from(
            jsonwebtoken::errors::ErrorKind::InvalidToken,
        ));
    }
    let mut last_err = None;
    for key in keys.all_keys() {
        let _: [u8; 32] = key.public_key.as_slice().try_into().map_err(|_| {
            jsonwebtoken::errors::Error::from(jsonwebtoken::errors::ErrorKind::InvalidToken)
        })?;
        let x = URL_SAFE_NO_PAD.encode(key.public_key);
        let decoding_key = DecodingKey::from_ed_components(&x)?;
        let mut validation = Validation::new(key.alg);
        validation.set_audience(&["felix-broker"]);
        validation.set_issuer(&["felix-auth"]);
        match decode::<FelixClaims>(token, &decoding_key, &validation) {
            Ok(data) => {
                if data.claims.tid != tenant_id {
                    return Err(jsonwebtoken::errors::Error::from(
                        jsonwebtoken::errors::ErrorKind::InvalidToken,
                    ));
                }
                return Ok(data.claims);
            }
            Err(err) => last_err = Some(err),
        }
    }
    Err(last_err.unwrap_or_else(|| {
        jsonwebtoken::errors::Error::from(jsonwebtoken::errors::ErrorKind::InvalidToken)
    }))
}

#[tokio::test]
async fn exchange_returns_tenant_scoped_token() {
    let jwks = jwks_for_key("kid-1");
    let (addr, _handle) = spawn_jwks_server(jwks).await;

    let issuer = format!("http://{addr}");
    let token = mint_upstream_token(&idp_key().pem, &issuer, "aud-1", "kid-1");

    let store = MetadataStore::in_memory(StoreConfig {
        changes_limit: 200,
        change_retention_max_rows: Some(200),
    });
    store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant One".to_string(),
        })
        .await
        .expect("tenant");

    store
        .upsert_idp_issuer(
            "t1",
            IdpIssuerConfig {
                issuer: issuer.clone(),
                audiences: vec!["aud-1".to_string()],
                discovery_url: None,
                jwks_url: Some(format!("{issuer}/jwks")),
                claim_mappings: ClaimMappings::default(),
                ..Default::default()
            },
        )
        .await
        .expect("issuer");

    let principal = principal_id(&issuer, "user-1");
    store
        .add_rbac_policy(
            "t1",
            PolicyRule {
                subject: "role:ns-admin".to_string(),
                object: "namespace:t1/payments".to_string(),
                action: "ns.manage".to_string(),
            },
        )
        .await
        .expect("policy");
    store
        .add_rbac_grouping(
            "t1",
            GroupingRule {
                user: principal.clone(),
                role: "role:ns-admin".to_string(),
            },
        )
        .await
        .expect("grouping");

    store
        .set_tenant_signing_keys(
            "t1",
            TenantSigningKeys {
                current: SigningKey {
                    kid: "k1".to_string(),
                    alg: Algorithm::EdDSA,
                    private_key: FELIX_PRIVATE_KEY,
                    public_key: Ed25519SigningKey::from_bytes(&FELIX_PRIVATE_KEY)
                        .verifying_key()
                        .to_bytes(),
                },
                previous: vec![],
            },
        )
        .await
        .expect("keys");

    let state = AppState {
        region: Region {
            region_id: "local".to_string(),
            display_name: "Local Region".to_string(),
        },
        api_version: "v1".to_string(),
        features: FeatureFlags {
            durable_storage: false,
            tiered_storage: false,
            bridges: false,
        },
        store: Arc::new(store),
        oidc_validator: UpstreamOidcValidator::new_with_allowed_algorithms(
            std::time::Duration::from_secs(3600),
            std::time::Duration::from_secs(3600),
            60,
            vec![Algorithm::ES256, Algorithm::RS256],
        ),
        bootstrap_enabled: false,
        bootstrap_tokens: Vec::new(),
        operator_token_digests: Vec::new(),
        node_liveness: Default::default(),
        readiness: std::sync::Arc::new(felix_controlplane_service::api::readiness::Readiness::new(
            std::sync::Arc::new(felix_controlplane_service::api::readiness::AlwaysReady),
        )),
        in_flight: Default::default(),
        placement_wakes: Default::default(),
        move_policy: Default::default(),
        new_cluster: Default::default(),
        audit: Default::default(),
        encryption_root: None,
        stream_limits: Default::default(),
    };
    let app: axum::routing::RouterIntoService<axum::body::Body, ()> =
        build_router(state.clone()).into_service();

    let req = Request::builder()
        .method("POST")
        .uri("/v1/tenants/t1/token/exchange")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        // Narrowed, so the refresh below has to carry the narrowing forward.
        .body(Body::from(r#"{"requested":["stream.publish"]}"#))
        .expect("request");
    let response = app.oneshot(req).await.expect("exchange");
    assert_eq!(response.status(), StatusCode::OK);

    let payload = read_json(response).await;
    let felix_token = payload["felix_token"].as_str().expect("token");
    let keys = TenantSigningKeys {
        current: SigningKey {
            kid: "k1".to_string(),
            alg: Algorithm::EdDSA,
            private_key: FELIX_PRIVATE_KEY,
            public_key: Ed25519SigningKey::from_bytes(&FELIX_PRIVATE_KEY)
                .verifying_key()
                .to_bytes(),
        },
        previous: vec![],
    };
    let claims = verify_token(&keys, "t1", felix_token).expect("verify");
    assert_eq!(claims.tid, "t1");
    assert!(
        claims
            .perms
            .contains(&"stream.publish:stream:t1/payments/*".to_string())
    );

    // The refresh token, exercised end to end rather than merely present. This
    // is the only place the whole path runs — a real upstream token, a real
    // exchange, then a refresh against what it handed back — so a refresh token
    // that exchange stored wrongly would pass every other test.
    let refresh_token = payload["refresh_token"].as_str().expect("refresh token");
    assert!(payload["refresh_expires_in"].as_u64().unwrap_or(0) > 0);

    let req = crate::common::json_request(
        "POST",
        "/v1/tenants/t1/token/refresh",
        json!({ "refresh_token": refresh_token }),
    );
    let response = build_router(state)
        .into_service::<Body>()
        .oneshot(req)
        .await
        .expect("refresh");
    assert_eq!(response.status(), StatusCode::OK);

    let refreshed = read_json(response).await;
    let refreshed_claims = verify_token(
        &keys,
        "t1",
        refreshed["felix_token"].as_str().expect("token"),
    )
    .expect("verify the refreshed token");
    // The same permissions, re-derived rather than copied — the refresh never
    // saw the first token. Compared as sets: RBAC evaluation does not promise
    // an order, and asserting one would fail on a reshuffle that changed
    // nothing.
    let granted: std::collections::BTreeSet<_> = claims.perms.iter().collect();
    let refreshed_perms: std::collections::BTreeSet<_> = refreshed_claims.perms.iter().collect();
    assert_eq!(refreshed_perms, granted);
    assert_ne!(
        refreshed["refresh_token"].as_str(),
        Some(refresh_token),
        "the refresh handed back the token it was given, so nothing rotated",
    );
}

/// **`stream.trim` reaches a broker token only once the fleet has finalized
/// `head_trim`.** An older broker refuses a whole token naming an action it
/// cannot parse, so until then the grant is left off, and the stream's other
/// grants still arrive.
#[tokio::test]
async fn stream_trim_is_minted_only_once_head_trim_is_finalized() {
    use felix_controlplane_service::model::{
        Node, NodeCapacity, NodeLifecycle, NodeSpec, NodeStatus,
    };

    let (addr, _handle) = spawn_jwks_server(jwks_for_key("kid-1")).await;
    let issuer = format!("http://{addr}");
    let token = mint_upstream_token(&idp_key().pem, &issuer, "aud-1", "kid-1");
    let store = Arc::new(MetadataStore::in_memory(StoreConfig {
        changes_limit: 200,
        change_retention_max_rows: Some(200),
    }));
    store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant One".to_string(),
        })
        .await
        .expect("tenant");
    store
        .upsert_idp_issuer(
            "t1",
            IdpIssuerConfig {
                issuer: issuer.clone(),
                audiences: vec!["aud-1".to_string()],
                discovery_url: None,
                jwks_url: Some(format!("{issuer}/jwks")),
                claim_mappings: ClaimMappings::default(),
                ..Default::default()
            },
        )
        .await
        .expect("issuer");
    for action in ["stream.trim", "stream.publish"] {
        store
            .add_rbac_policy(
                "t1",
                PolicyRule {
                    subject: "role:holder".to_string(),
                    object: "stream:t1/payments/ledger".to_string(),
                    action: action.to_string(),
                },
            )
            .await
            .expect("policy");
    }
    store
        .add_rbac_grouping(
            "t1",
            GroupingRule {
                user: principal_id(&issuer, "user-1"),
                role: "role:holder".to_string(),
            },
        )
        .await
        .expect("grouping");
    let keys = TenantSigningKeys {
        current: SigningKey {
            kid: "k1".to_string(),
            alg: Algorithm::EdDSA,
            private_key: FELIX_PRIVATE_KEY,
            public_key: Ed25519SigningKey::from_bytes(&FELIX_PRIVATE_KEY)
                .verifying_key()
                .to_bytes(),
        },
        previous: vec![],
    };
    store
        .set_tenant_signing_keys("t1", keys.clone())
        .await
        .expect("keys");
    let state = AppState {
        region: Region {
            region_id: "local".to_string(),
            display_name: "Local Region".to_string(),
        },
        api_version: "v1".to_string(),
        features: FeatureFlags {
            durable_storage: false,
            tiered_storage: false,
            bridges: false,
        },
        store: Arc::clone(&store) as _,
        oidc_validator: UpstreamOidcValidator::new_with_allowed_algorithms(
            std::time::Duration::from_secs(3600),
            std::time::Duration::from_secs(3600),
            60,
            vec![Algorithm::ES256, Algorithm::RS256],
        ),
        bootstrap_enabled: false,
        bootstrap_tokens: Vec::new(),
        operator_token_digests: Vec::new(),
        node_liveness: Default::default(),
        readiness: std::sync::Arc::new(felix_controlplane_service::api::readiness::Readiness::new(
            std::sync::Arc::new(felix_controlplane_service::api::readiness::AlwaysReady),
        )),
        in_flight: Default::default(),
        placement_wakes: Default::default(),
        move_policy: Default::default(),
        new_cluster: Default::default(),
        audit: Default::default(),
        encryption_root: None,
        stream_limits: Default::default(),
    };
    let exchange = || async {
        let request = Request::builder()
            .method("POST")
            .uri("/v1/tenants/t1/token/exchange")
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .expect("request");
        let response = build_router(state.clone())
            .into_service::<Body>()
            .oneshot(request)
            .await
            .expect("exchange");
        assert_eq!(response.status(), StatusCode::OK);
        let payload = read_json(response).await;
        verify_token(&keys, "t1", payload["felix_token"].as_str().expect("token"))
            .expect("verify")
            .perms
    };
    let trim = "stream.trim:stream:t1/payments/ledger".to_string();
    let publish = "stream.publish:stream:t1/payments/ledger".to_string();

    let before = exchange().await;
    assert!(before.contains(&publish), "{before:?}");
    assert!(
        !before.contains(&trim),
        "minted before head_trim: {before:?}"
    );

    let feature = felix_common::fleet::HEAD_TRIM.name();
    store
        .register_node(Node {
            node_id: "broker-a".to_string(),
            spec: NodeSpec {
                advertise_addr: "10.0.0.4:7000".to_string(),
                client_addr: None,
                kafka_addr: None,
                region: "local".to_string(),
                zone: None,
                labels: Default::default(),
                capacity: NodeCapacity::default(),
            },
            status: NodeStatus {
                lifecycle: NodeLifecycle::Live,
                last_heartbeat_at_millis: 1,
                registered_at_millis: 1,
                incarnation: 0,
                features: [feature.to_string()].into(),
                storage_id: None,
            },
        })
        .await
        .expect("node");
    store
        .finalize_fleet_feature(feature)
        .await
        .expect("finalize");

    let after = exchange().await;
    assert!(after.contains(&trim), "{after:?}");
    assert!(after.contains(&publish), "{after:?}");
}

#[tokio::test]
async fn exchange_forbidden_without_policies() {
    let jwks = jwks_for_key("kid-1");
    let (addr, _handle) = spawn_jwks_server(jwks).await;

    let issuer = format!("http://{addr}");
    let token = mint_upstream_token(&idp_key().pem, &issuer, "aud-1", "kid-1");

    let store = MetadataStore::in_memory(StoreConfig {
        changes_limit: 200,
        change_retention_max_rows: Some(200),
    });
    store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant One".to_string(),
        })
        .await
        .expect("tenant");
    store
        .upsert_idp_issuer(
            "t1",
            IdpIssuerConfig {
                issuer: issuer.clone(),
                audiences: vec!["aud-1".to_string()],
                discovery_url: None,
                jwks_url: Some(format!("{issuer}/jwks")),
                claim_mappings: ClaimMappings::default(),
                ..Default::default()
            },
        )
        .await
        .expect("issuer");
    store
        .set_tenant_signing_keys(
            "t1",
            TenantSigningKeys {
                current: SigningKey {
                    kid: "k1".to_string(),
                    alg: Algorithm::EdDSA,
                    private_key: FELIX_PRIVATE_KEY,
                    public_key: Ed25519SigningKey::from_bytes(&FELIX_PRIVATE_KEY)
                        .verifying_key()
                        .to_bytes(),
                },
                previous: vec![],
            },
        )
        .await
        .expect("keys");

    let state = AppState {
        region: Region {
            region_id: "local".to_string(),
            display_name: "Local Region".to_string(),
        },
        api_version: "v1".to_string(),
        features: FeatureFlags {
            durable_storage: false,
            tiered_storage: false,
            bridges: false,
        },
        store: Arc::new(store),
        oidc_validator: UpstreamOidcValidator::new_with_allowed_algorithms(
            std::time::Duration::from_secs(3600),
            std::time::Duration::from_secs(3600),
            60,
            vec![Algorithm::ES256, Algorithm::RS256],
        ),
        bootstrap_enabled: false,
        bootstrap_tokens: Vec::new(),
        operator_token_digests: Vec::new(),
        node_liveness: Default::default(),
        readiness: std::sync::Arc::new(felix_controlplane_service::api::readiness::Readiness::new(
            std::sync::Arc::new(felix_controlplane_service::api::readiness::AlwaysReady),
        )),
        in_flight: Default::default(),
        placement_wakes: Default::default(),
        move_policy: Default::default(),
        new_cluster: Default::default(),
        audit: Default::default(),
        encryption_root: None,
        stream_limits: Default::default(),
    };
    let app: axum::routing::RouterIntoService<axum::body::Body, ()> =
        build_router(state).into_service();

    let req = Request::builder()
        .method("POST")
        .uri("/v1/tenants/t1/token/exchange")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .body(Body::from("{}"))
        .expect("request");
    let response = app.oneshot(req).await.expect("exchange");
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn exchange_supports_group_claim_based_rbac() {
    let jwks = jwks_for_key("kid-1");
    let (addr, _handle) = spawn_jwks_server(jwks).await;

    let issuer = format!("http://{addr}");
    let token = mint_upstream_token_with_claims(
        &idp_key().pem,
        &issuer,
        "aud-1",
        "kid-1",
        json!({ "groups": ["g1"] }),
    );

    let store = MetadataStore::in_memory(StoreConfig {
        changes_limit: 200,
        change_retention_max_rows: Some(200),
    });
    store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant One".to_string(),
        })
        .await
        .expect("tenant");

    store
        .upsert_idp_issuer(
            "t1",
            IdpIssuerConfig {
                issuer: issuer.clone(),
                audiences: vec!["aud-1".to_string()],
                discovery_url: None,
                jwks_url: Some(format!("{issuer}/jwks")),
                claim_mappings: ClaimMappings {
                    subject_claim: "sub".to_string(),
                    groups_claim: Some("groups".to_string()),
                },
                ..Default::default()
            },
        )
        .await
        .expect("issuer");

    store
        .add_rbac_policy(
            "t1",
            PolicyRule {
                subject: "role:stream-reader".to_string(),
                object: "stream:t1/payments/*".to_string(),
                action: "stream.subscribe".to_string(),
            },
        )
        .await
        .expect("policy");
    store
        .add_rbac_grouping(
            "t1",
            GroupingRule {
                user: format!("group:{issuer}#g1"),
                role: "role:stream-reader".to_string(),
            },
        )
        .await
        .expect("grouping");

    store
        .set_tenant_signing_keys(
            "t1",
            TenantSigningKeys {
                current: SigningKey {
                    kid: "k1".to_string(),
                    alg: Algorithm::EdDSA,
                    private_key: FELIX_PRIVATE_KEY,
                    public_key: Ed25519SigningKey::from_bytes(&FELIX_PRIVATE_KEY)
                        .verifying_key()
                        .to_bytes(),
                },
                previous: vec![],
            },
        )
        .await
        .expect("keys");

    let state = AppState {
        region: Region {
            region_id: "local".to_string(),
            display_name: "Local Region".to_string(),
        },
        api_version: "v1".to_string(),
        features: FeatureFlags {
            durable_storage: false,
            tiered_storage: false,
            bridges: false,
        },
        store: Arc::new(store),
        oidc_validator: UpstreamOidcValidator::new_with_allowed_algorithms(
            std::time::Duration::from_secs(3600),
            std::time::Duration::from_secs(3600),
            60,
            vec![Algorithm::ES256, Algorithm::RS256],
        ),
        bootstrap_enabled: false,
        bootstrap_tokens: Vec::new(),
        operator_token_digests: Vec::new(),
        node_liveness: Default::default(),
        readiness: std::sync::Arc::new(felix_controlplane_service::api::readiness::Readiness::new(
            std::sync::Arc::new(felix_controlplane_service::api::readiness::AlwaysReady),
        )),
        in_flight: Default::default(),
        placement_wakes: Default::default(),
        move_policy: Default::default(),
        new_cluster: Default::default(),
        audit: Default::default(),
        encryption_root: None,
        stream_limits: Default::default(),
    };
    let app: axum::routing::RouterIntoService<axum::body::Body, ()> =
        build_router(state).into_service();

    let req = Request::builder()
        .method("POST")
        .uri("/v1/tenants/t1/token/exchange")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .body(Body::from("{}"))
        .expect("request");
    let response = app.oneshot(req).await.expect("exchange");
    assert_eq!(response.status(), StatusCode::OK);

    let payload = read_json(response).await;
    let felix_token = payload["felix_token"].as_str().expect("token");
    let keys = TenantSigningKeys {
        current: SigningKey {
            kid: "k1".to_string(),
            alg: Algorithm::EdDSA,
            private_key: FELIX_PRIVATE_KEY,
            public_key: Ed25519SigningKey::from_bytes(&FELIX_PRIVATE_KEY)
                .verifying_key()
                .to_bytes(),
        },
        previous: vec![],
    };
    let claims = verify_token(&keys, "t1", felix_token).expect("verify");
    assert!(
        claims
            .perms
            .contains(&"stream.subscribe:stream:t1/payments/*".to_string())
    );
}

#[tokio::test]
async fn exchange_group_claim_rbac_requires_groups_claim_mapping() {
    let jwks = jwks_for_key("kid-1");
    let (addr, _handle) = spawn_jwks_server(jwks).await;

    let issuer = format!("http://{addr}");
    let token = mint_upstream_token_with_claims(
        &idp_key().pem,
        &issuer,
        "aud-1",
        "kid-1",
        json!({ "groups": ["g1"] }),
    );

    let store = MetadataStore::in_memory(StoreConfig {
        changes_limit: 200,
        change_retention_max_rows: Some(200),
    });
    store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant One".to_string(),
        })
        .await
        .expect("tenant");

    // Intentionally leave groups_claim unset.
    store
        .upsert_idp_issuer(
            "t1",
            IdpIssuerConfig {
                issuer: issuer.clone(),
                audiences: vec!["aud-1".to_string()],
                discovery_url: None,
                jwks_url: Some(format!("{issuer}/jwks")),
                claim_mappings: ClaimMappings::default(),
                ..Default::default()
            },
        )
        .await
        .expect("issuer");

    store
        .add_rbac_policy(
            "t1",
            PolicyRule {
                subject: "role:stream-reader".to_string(),
                object: "stream:t1/payments/*".to_string(),
                action: "stream.subscribe".to_string(),
            },
        )
        .await
        .expect("policy");
    store
        .add_rbac_grouping(
            "t1",
            GroupingRule {
                user: format!("group:{issuer}#g1"),
                role: "role:stream-reader".to_string(),
            },
        )
        .await
        .expect("grouping");
    store
        .set_tenant_signing_keys(
            "t1",
            TenantSigningKeys {
                current: SigningKey {
                    kid: "k1".to_string(),
                    alg: Algorithm::EdDSA,
                    private_key: FELIX_PRIVATE_KEY,
                    public_key: Ed25519SigningKey::from_bytes(&FELIX_PRIVATE_KEY)
                        .verifying_key()
                        .to_bytes(),
                },
                previous: vec![],
            },
        )
        .await
        .expect("keys");

    let state = AppState {
        region: Region {
            region_id: "local".to_string(),
            display_name: "Local Region".to_string(),
        },
        api_version: "v1".to_string(),
        features: FeatureFlags {
            durable_storage: false,
            tiered_storage: false,
            bridges: false,
        },
        store: Arc::new(store),
        oidc_validator: UpstreamOidcValidator::new_with_allowed_algorithms(
            std::time::Duration::from_secs(3600),
            std::time::Duration::from_secs(3600),
            60,
            vec![Algorithm::ES256, Algorithm::RS256],
        ),
        bootstrap_enabled: false,
        bootstrap_tokens: Vec::new(),
        operator_token_digests: Vec::new(),
        node_liveness: Default::default(),
        readiness: std::sync::Arc::new(felix_controlplane_service::api::readiness::Readiness::new(
            std::sync::Arc::new(felix_controlplane_service::api::readiness::AlwaysReady),
        )),
        in_flight: Default::default(),
        placement_wakes: Default::default(),
        move_policy: Default::default(),
        new_cluster: Default::default(),
        audit: Default::default(),
        encryption_root: None,
        stream_limits: Default::default(),
    };
    let app: axum::routing::RouterIntoService<axum::body::Body, ()> =
        build_router(state).into_service();

    let req = Request::builder()
        .method("POST")
        .uri("/v1/tenants/t1/token/exchange")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .body(Body::from("{}"))
        .expect("request");
    let response = app.oneshot(req).await.expect("exchange");
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

/// A group claim value is always a group *name*: `group:g1` from the IdP is
/// the group called `group:g1`, not `g1`, so it does not inherit `g1`'s grants.
#[tokio::test]
async fn exchange_does_not_map_a_prefixed_group_claim_onto_the_bare_group() {
    let jwks = jwks_for_key("kid-1");
    let (addr, _handle) = spawn_jwks_server(jwks).await;

    let issuer = format!("http://{addr}");
    let token = mint_upstream_token_with_claims(
        &idp_key().pem,
        &issuer,
        "aud-1",
        "kid-1",
        json!({ "groups": ["group:g1"] }),
    );

    let store = MetadataStore::in_memory(StoreConfig {
        changes_limit: 200,
        change_retention_max_rows: Some(200),
    });
    store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant One".to_string(),
        })
        .await
        .expect("tenant");
    store
        .upsert_idp_issuer(
            "t1",
            IdpIssuerConfig {
                issuer: issuer.clone(),
                audiences: vec!["aud-1".to_string()],
                discovery_url: None,
                jwks_url: Some(format!("{issuer}/jwks")),
                claim_mappings: ClaimMappings {
                    subject_claim: "sub".to_string(),
                    groups_claim: Some("groups".to_string()),
                },
                ..Default::default()
            },
        )
        .await
        .expect("issuer");
    store
        .add_rbac_policy(
            "t1",
            PolicyRule {
                subject: "role:stream-reader".to_string(),
                object: "stream:t1/payments/*".to_string(),
                action: "stream.subscribe".to_string(),
            },
        )
        .await
        .expect("policy");
    store
        .add_rbac_grouping(
            "t1",
            GroupingRule {
                user: format!("group:{issuer}#g1"),
                role: "role:stream-reader".to_string(),
            },
        )
        .await
        .expect("grouping");
    store
        .set_tenant_signing_keys(
            "t1",
            TenantSigningKeys {
                current: SigningKey {
                    kid: "k1".to_string(),
                    alg: Algorithm::EdDSA,
                    private_key: FELIX_PRIVATE_KEY,
                    public_key: Ed25519SigningKey::from_bytes(&FELIX_PRIVATE_KEY)
                        .verifying_key()
                        .to_bytes(),
                },
                previous: vec![],
            },
        )
        .await
        .expect("keys");

    let state = AppState {
        region: Region {
            region_id: "local".to_string(),
            display_name: "Local Region".to_string(),
        },
        api_version: "v1".to_string(),
        features: FeatureFlags {
            durable_storage: false,
            tiered_storage: false,
            bridges: false,
        },
        store: Arc::new(store),
        oidc_validator: UpstreamOidcValidator::new_with_allowed_algorithms(
            std::time::Duration::from_secs(3600),
            std::time::Duration::from_secs(3600),
            60,
            vec![Algorithm::ES256, Algorithm::RS256],
        ),
        bootstrap_enabled: false,
        bootstrap_tokens: Vec::new(),
        operator_token_digests: Vec::new(),
        node_liveness: Default::default(),
        readiness: std::sync::Arc::new(felix_controlplane_service::api::readiness::Readiness::new(
            std::sync::Arc::new(felix_controlplane_service::api::readiness::AlwaysReady),
        )),
        in_flight: Default::default(),
        placement_wakes: Default::default(),
        move_policy: Default::default(),
        new_cluster: Default::default(),
        audit: Default::default(),
        encryption_root: None,
        stream_limits: Default::default(),
    };
    let app: axum::routing::RouterIntoService<axum::body::Body, ()> =
        build_router(state).into_service();

    let req = Request::builder()
        .method("POST")
        .uri("/v1/tenants/t1/token/exchange")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .body(Body::from("{}"))
        .expect("request");
    let response = app.oneshot(req).await.expect("exchange");
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

/// With certificate binding on, an exchange is bound to the principal it
/// resolves from the IdP token, not to the IdP token's raw `sub`.
#[tokio::test]
async fn a_bound_exchange_binds_the_resolved_principal() {
    use felix_controlplane_service::auth::cert_binding::{PeerCertificates, bind_subjects};

    let (addr, _handle) = spawn_jwks_server(jwks_for_key("kid-1")).await;
    let issuer = format!("http://{addr}");
    let token = mint_upstream_token(&idp_key().pem, &issuer, "aud-1", "kid-1");
    let store = MetadataStore::in_memory(StoreConfig {
        changes_limit: 200,
        change_retention_max_rows: Some(200),
    });
    store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant One".to_string(),
        })
        .await
        .expect("tenant");
    store
        .upsert_idp_issuer(
            "t1",
            IdpIssuerConfig {
                issuer: issuer.clone(),
                audiences: vec!["aud-1".to_string()],
                discovery_url: None,
                jwks_url: Some(format!("{issuer}/jwks")),
                claim_mappings: ClaimMappings::default(),
                ..Default::default()
            },
        )
        .await
        .expect("issuer");
    let principal = principal_id(&issuer, "user-1");
    store
        .add_rbac_policy(
            "t1",
            PolicyRule {
                subject: principal.clone(),
                object: "stream:t1/payments/orders".to_string(),
                action: "stream.publish".to_string(),
            },
        )
        .await
        .expect("policy");
    let private_key = FELIX_PRIVATE_KEY;
    store
        .set_tenant_signing_keys(
            "t1",
            TenantSigningKeys {
                current: SigningKey {
                    kid: "k1".to_string(),
                    alg: Algorithm::EdDSA,
                    private_key,
                    public_key: Ed25519SigningKey::from_bytes(&private_key)
                        .verifying_key()
                        .to_bytes(),
                },
                previous: vec![],
            },
        )
        .await
        .expect("keys");
    let state = AppState {
        region: Region {
            region_id: "local".to_string(),
            display_name: "Local Region".to_string(),
        },
        api_version: "v1".to_string(),
        features: FeatureFlags {
            durable_storage: false,
            tiered_storage: false,
            bridges: false,
        },
        store: Arc::new(store),
        oidc_validator: UpstreamOidcValidator::new_with_allowed_algorithms(
            std::time::Duration::from_secs(3600),
            std::time::Duration::from_secs(3600),
            60,
            vec![Algorithm::RS256],
        ),
        bootstrap_enabled: false,
        bootstrap_tokens: Vec::new(),
        operator_token_digests: Vec::new(),
        node_liveness: Default::default(),
        readiness: Arc::new(felix_controlplane_service::api::readiness::Readiness::new(
            Arc::new(felix_controlplane_service::api::readiness::AlwaysReady),
        )),
        in_flight: Default::default(),
        placement_wakes: Default::default(),
        move_policy: Default::default(),
        new_cluster: Default::default(),
        audit: Default::default(),
        encryption_root: None,
        stream_limits: Default::default(),
    };
    // The certificate the TLS listener would have put on the request.
    let exchange_as = |san: String| {
        let key = rcgen::KeyPair::generate().expect("key");
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("params");
        params.subject_alt_names = vec![rcgen::SanType::URI(san.as_str().try_into().expect("uri"))];
        let cert = params.self_signed(&key).expect("cert");
        let peer = PeerCertificates(Arc::from(vec![cert.der().clone()]));
        let app = bind_subjects(build_router(state.clone())).layer(axum::Extension(peer));
        let req = Request::builder()
            .method("POST")
            .uri("/v1/tenants/t1/token/exchange")
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .expect("request");
        app.oneshot(req)
    };

    let own = exchange_as(format!("felix:principal:{principal}"))
        .await
        .expect("exchange");
    assert_eq!(own.status(), StatusCode::OK);

    // The IdP's raw subject is not a Felix principal, so it binds nothing.
    let raw = exchange_as("felix:principal:user-1".to_string())
        .await
        .expect("exchange");
    assert_eq!(raw.status(), StatusCode::UNAUTHORIZED);
}

async fn spawn_jwks_server(jwks: serde_json::Value) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    // Deterministic local JWKS server to avoid flakiness and external dependencies.
    // Binding to 127.0.0.1:0 lets the OS choose an available port.
    use axum::{Json, Router, routing::get};
    use tokio::net::TcpListener;

    let app = Router::new().route(
        "/jwks",
        get({
            let jwks = jwks.clone();
            move || {
                let jwks = jwks.clone();
                async move { Json(jwks) }
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = axum::serve(listener, app.into_make_service());
    let handle = tokio::spawn(async move {
        let _ = server.await;
    });
    (addr, handle)
}

fn jwks_for_key(kid: &str) -> serde_json::Value {
    // This helper returns an RSA JWKS fixture for upstream IdP validation only.
    json!({
        "keys": [{
            "kty": "RSA",
            "kid": kid,
            "alg": "RS256",
            "use": "sig",
            "n": idp_key().n,
            "e": idp_key().e
        }]
    })
}

fn mint_upstream_token(pem: &str, issuer: &str, audience: &str, kid: &str) -> String {
    mint_upstream_token_with_claims(pem, issuer, audience, kid, serde_json::Value::Null)
}

fn mint_upstream_token_with_claims(
    pem: &str,
    issuer: &str,
    audience: &str,
    kid: &str,
    extra_claims: serde_json::Value,
) -> String {
    // Test-only RS256 token minting to simulate an external IdP.
    // Felix tokens must always be EdDSA.
    let mut header = jsonwebtoken::Header::new(Algorithm::RS256);
    header.kid = Some(kid.to_string());
    let now = chrono::Utc::now().timestamp();
    let mut claims = json!({
        "iss": issuer,
        "sub": "user-1",
        "aud": audience,
        "iat": now,
        "exp": now + 300
    });
    if let (Some(target), Some(extra)) = (claims.as_object_mut(), extra_claims.as_object()) {
        target.extend(extra.clone());
    }
    jsonwebtoken::encode(
        &header,
        &claims,
        &jsonwebtoken::EncodingKey::from_rsa_pem(pem.as_bytes()).expect("enc"),
    )
    .expect("token")
}

/// A tenant trusting `issuer`, with `user-1` granted a read, behind a
/// validator allowing 60 s of clock skew.
async fn revocable_app(issuer: &str) -> (axum::Router, Arc<MetadataStore>, String) {
    let store = Arc::new(MetadataStore::in_memory(StoreConfig {
        changes_limit: 200,
        change_retention_max_rows: Some(200),
    }));
    store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant One".to_string(),
        })
        .await
        .expect("tenant");
    store
        .upsert_idp_issuer(
            "t1",
            IdpIssuerConfig {
                issuer: issuer.to_string(),
                audiences: vec!["aud-1".to_string()],
                jwks_url: Some(format!("{issuer}/jwks")),
                ..Default::default()
            },
        )
        .await
        .expect("issuer");
    let principal = principal_id(issuer, "user-1");
    store
        .add_rbac_policy(
            "t1",
            PolicyRule {
                subject: principal.clone(),
                object: "stream:t1/payments/*".to_string(),
                action: "stream.subscribe".to_string(),
            },
        )
        .await
        .expect("policy");
    store
        .set_tenant_signing_keys(
            "t1",
            TenantSigningKeys {
                current: SigningKey {
                    kid: "k1".to_string(),
                    alg: Algorithm::EdDSA,
                    private_key: FELIX_PRIVATE_KEY,
                    public_key: Ed25519SigningKey::from_bytes(&FELIX_PRIVATE_KEY)
                        .verifying_key()
                        .to_bytes(),
                },
                previous: vec![],
            },
        )
        .await
        .expect("keys");
    let state = AppState {
        region: Region {
            region_id: "local".to_string(),
            display_name: "Local Region".to_string(),
        },
        api_version: "v1".to_string(),
        features: FeatureFlags {
            durable_storage: false,
            tiered_storage: false,
            bridges: false,
        },
        store: store.clone(),
        oidc_validator: UpstreamOidcValidator::new_with_allowed_algorithms(
            std::time::Duration::from_secs(3600),
            std::time::Duration::from_secs(3600),
            60,
            vec![Algorithm::RS256],
        ),
        bootstrap_enabled: false,
        bootstrap_tokens: Vec::new(),
        operator_token_digests: Vec::new(),
        node_liveness: Default::default(),
        readiness: std::sync::Arc::new(felix_controlplane_service::api::readiness::Readiness::new(
            std::sync::Arc::new(felix_controlplane_service::api::readiness::AlwaysReady),
        )),
        in_flight: Default::default(),
        placement_wakes: Default::default(),
        move_policy: Default::default(),
        new_cluster: Default::default(),
        audit: Default::default(),
        encryption_root: None,
        stream_limits: Default::default(),
    };
    (build_router(state), store, principal)
}

async fn exchange_status(app: &axum::Router, token: &str) -> StatusCode {
    exchange(app, token).await.0
}

/// The status and, on success, the Felix token's claims.
async fn exchange(app: &axum::Router, token: &str) -> (StatusCode, Option<FelixClaims>) {
    let req = Request::builder()
        .method("POST")
        .uri("/v1/tenants/t1/token/exchange")
        .header("authorization", format!("Bearer {token}"))
        .body(Body::empty())
        .expect("request");
    let response = app
        .clone()
        .into_service::<Body>()
        .oneshot(req)
        .await
        .expect("exchange");
    let status = response.status();
    if status != StatusCode::OK {
        return (status, None);
    }
    let payload = read_json(response).await;
    let claims = verify_token(
        &felix_keys(),
        "t1",
        payload["felix_token"].as_str().expect("token"),
    )
    .expect("verify");
    (status, Some(claims))
}

fn felix_keys() -> TenantSigningKeys {
    TenantSigningKeys {
        current: SigningKey {
            kid: "k1".to_string(),
            alg: Algorithm::EdDSA,
            private_key: FELIX_PRIVATE_KEY,
            public_key: Ed25519SigningKey::from_bytes(&FELIX_PRIVATE_KEY)
                .verifying_key()
                .to_bytes(),
        },
        previous: vec![],
    }
}

/// An admin call on `app`, as a tenant admin of `t1`.
async fn admin(app: &axum::Router, method: &str, uri: &str, body: serde_json::Value) -> StatusCode {
    let admin = felix_controlplane_service::auth::felix_token::mint_token_for(
        &felix_keys(),
        "t1",
        "p:admin",
        vec![
            "tenant.manage:tenant:t1".to_string(),
            "rbac.policy.manage:tenant:t1".to_string(),
            "rbac.assignment.manage:tenant:t1".to_string(),
        ],
        std::time::Duration::from_secs(900),
        felix_controlplane_service::auth::felix_token::CONTROLPLANE_AUDIENCE,
    )
    .expect("admin token");
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {admin}"))
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .expect("request");
    app.clone()
        .into_service::<Body>()
        .oneshot(req)
        .await
        .expect("admin call")
        .status()
}

async fn revoke_explicitly(app: &axum::Router, principal: &str) {
    assert_eq!(
        admin(
            app,
            "POST",
            "/v1/tenants/t1/refresh-tokens/revoke",
            json!({ "principal_id": principal }),
        )
        .await,
        StatusCode::OK
    );
}

fn issued_at(issuer: &str, iat: i64) -> String {
    mint_upstream_token_with_claims(
        &idp_key().pem,
        issuer,
        "aud-1",
        "kid-1",
        json!({ "iat": iat }),
    )
}

/// **An explicit revocation ends what the IdP issued before it.** An IdP
/// token minted one second before `refresh-tokens/revoke`, still unexpired, is
/// refused with 401 rather than exchanged for a new token and refresh chain.
#[tokio::test]
async fn an_idp_token_from_before_a_revocation_does_not_exchange() {
    let (addr, _handle) = spawn_jwks_server(jwks_for_key("kid-1")).await;
    let issuer = format!("http://{addr}");
    let (app, store, principal) = revocable_app(&issuer).await;
    let before = issued_at(&issuer, chrono::Utc::now().timestamp() - 1);
    assert_eq!(exchange_status(&app, &before).await, StatusCode::OK);

    revoke_explicitly(&app, &principal).await;
    assert_eq!(
        exchange_status(&app, &before).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        store
            .revoke_refresh_tokens_for_principal("t1", &principal)
            .await
            .expect("count"),
        0,
        "a chain outlived the revocation",
    );
}

/// The 60 s of clock skew counts against the IdP token: one issued within it
/// of the cutoff is refused, one issued after it exchanges.
#[tokio::test]
async fn an_idp_token_from_past_the_cutoff_and_skew_exchanges() {
    let (addr, _handle) = spawn_jwks_server(jwks_for_key("kid-1")).await;
    let issuer = format!("http://{addr}");
    let (app, store, principal) = revocable_app(&issuer).await;
    let now = chrono::Utc::now().timestamp();
    store
        .revoke_principals_explicitly("t1", vec![principal], now - 120)
        .await
        .expect("revoke");
    assert_eq!(
        exchange_status(&app, &issued_at(&issuer, now - 60)).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        exchange_status(&app, &issued_at(&issuer, now - 58)).await,
        StatusCode::OK
    );
}

/// **An RBAC edit takes back what Felix minted, not the IdP identity.** After
/// a grouping is removed (a cutoff for the principal) or a policy that an IdP
/// group reaches (a cutoff for the whole tenant), an IdP token from before
/// the edit still exchanges, for a token with the current permissions and
/// issued after the cutoff.
#[tokio::test]
async fn an_rbac_edit_does_not_refuse_an_older_idp_token() {
    let (addr, _handle) = spawn_jwks_server(jwks_for_key("kid-1")).await;
    let issuer = format!("http://{addr}");
    let writer = PolicyRule {
        subject: "role:writer".to_string(),
        object: "stream:t1/payments/*".to_string(),
        action: "stream.publish".to_string(),
    };
    let publish = "stream.publish:stream:t1/payments/*".to_string();
    for tenant_wide in [false, true] {
        let (app, store, principal) = revocable_app(&issuer).await;
        store
            .add_rbac_policy("t1", writer.clone())
            .await
            .expect("policy");
        store
            .add_rbac_grouping(
                "t1",
                GroupingRule {
                    user: principal.clone(),
                    role: "role:writer".to_string(),
                },
            )
            .await
            .expect("grouping");
        store
            .add_rbac_grouping(
                "t1",
                GroupingRule {
                    user: "group:elsewhere".to_string(),
                    role: "role:writer".to_string(),
                },
            )
            .await
            .expect("group grouping");
        let older = issued_at(&issuer, chrono::Utc::now().timestamp() - 600);
        let (_, claims) = exchange(&app, &older).await;
        assert!(claims.expect("exchanged").perms.contains(&publish));

        let status = if tenant_wide {
            admin(
                &app,
                "DELETE",
                "/v1/tenants/t1/rbac/policies",
                json!({ "subject": writer.subject, "object": writer.object, "action": writer.action }),
            )
            .await
        } else {
            admin(
                &app,
                "DELETE",
                "/v1/tenants/t1/rbac/groupings",
                json!({ "user": principal, "role": "role:writer" }),
            )
            .await
        };
        assert_eq!(status, StatusCode::NO_CONTENT);
        let cutoffs = store
            .principal_cutoffs("t1", &principal)
            .await
            .expect("cutoffs");
        let revoked_at = cutoffs.tokens.expect("the edit recorded a cutoff");
        assert_eq!(cutoffs.assertions, None);
        if tenant_wide {
            assert!(
                store
                    .principal_cutoffs("t1", "anyone-else")
                    .await
                    .expect("cutoffs")
                    .tokens
                    .is_some(),
                "a policy an IdP group reaches revokes the whole tenant"
            );
        }

        let (status, claims) = exchange(&app, &older).await;
        assert_eq!(status, StatusCode::OK, "tenant-wide: {tenant_wide}");
        let claims = claims.expect("claims");
        assert!(!claims.perms.contains(&publish), "{:?}", claims.perms);
        assert!(
            claims
                .perms
                .contains(&"stream.subscribe:stream:t1/payments/*".to_string())
        );
        assert!(claims.iat > revoked_at, "{} <= {revoked_at}", claims.iat);
    }
}

/// An explicit revocation refuses an older IdP token even with an RBAC
/// edit's cutoff on the same principal.
#[tokio::test]
async fn both_kinds_of_revocation_refuse_an_older_idp_token() {
    let (addr, _handle) = spawn_jwks_server(jwks_for_key("kid-1")).await;
    let issuer = format!("http://{addr}");
    let (app, store, principal) = revocable_app(&issuer).await;
    store
        .add_rbac_grouping(
            "t1",
            GroupingRule {
                user: principal.clone(),
                role: "role:other".to_string(),
            },
        )
        .await
        .expect("grouping");
    let older = issued_at(&issuer, chrono::Utc::now().timestamp() - 5);
    revoke_explicitly(&app, &principal).await;
    assert_eq!(
        admin(
            &app,
            "DELETE",
            "/v1/tenants/t1/rbac/groupings",
            json!({ "user": principal, "role": "role:other" }),
        )
        .await,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        exchange_status(&app, &older).await,
        StatusCode::UNAUTHORIZED
    );
}

/// An IdP token with no `iat`, or one that is not a number, never exchanges,
/// under a cutoff or not.
#[tokio::test]
async fn an_idp_token_without_an_iat_does_not_exchange() {
    let (addr, _handle) = spawn_jwks_server(jwks_for_key("kid-1")).await;
    let issuer = format!("http://{addr}");
    let (app, store, principal) = revocable_app(&issuer).await;
    let now = chrono::Utc::now().timestamp();
    let mut header = jsonwebtoken::Header::new(Algorithm::RS256);
    header.kid = Some("kid-1".to_string());
    let key = jsonwebtoken::EncodingKey::from_rsa_pem(idp_key().pem.as_bytes()).expect("enc");
    let without = jsonwebtoken::encode(
        &header,
        &json!({ "iss": issuer, "sub": "user-1", "aud": "aud-1", "exp": now + 300 }),
        &key,
    )
    .expect("token");
    let unparsable = mint_upstream_token_with_claims(
        &idp_key().pem,
        &issuer,
        "aud-1",
        "kid-1",
        json!({ "iat": "yesterday" }),
    );
    for revoked in [false, true] {
        if revoked {
            store
                .revoke_principals_explicitly("t1", vec![principal.clone()], now - 600)
                .await
                .expect("revoke");
        }
        for token in [&without, &unparsable] {
            assert_eq!(exchange_status(&app, token).await, StatusCode::UNAUTHORIZED);
        }
    }
}

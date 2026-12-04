//! What a minted refresh token looks like before it reaches a store.
use super::*;

#[test]
fn a_new_chain_gets_its_own_family() {
    let (first, _) = issue("acme", "p", vec![], None, 1_000, Duration::from_secs(60));
    let (second, _) = issue("acme", "p", vec![], None, 1_000, Duration::from_secs(60));

    assert_ne!(
        first.family_id, second.family_id,
        "two exchanges shared a rotation chain, so a replay on one would revoke \
         the other's tokens",
    );
    assert_ne!(first.token_id, second.token_id);
}

#[test]
fn a_rotation_stays_in_its_family() {
    let (first, _) = issue("acme", "p", vec![], None, 1_000, Duration::from_secs(60));
    let (next, _) = issue(
        "acme",
        "p",
        vec![],
        Some(first.family_id.clone()),
        1_100,
        Duration::from_secs(60),
    );

    // The chain is what makes a replay actionable: presenting any spent token
    // in it must be able to revoke every other.
    assert_eq!(next.family_id, first.family_id);
    assert_ne!(next.token_id, first.token_id);
}

#[test]
fn the_record_never_carries_the_secret() {
    let (record, presented) = issue("acme", "p", vec![], None, 1_000, Duration::from_secs(60));
    let (token_id, secret) = refresh_token::split(&presented).expect("a well-formed token");

    assert_eq!(token_id, record.token_id);
    assert_eq!(record.secret_hash, refresh_token::hash_secret(secret));
    // A database read must not yield anything presentable.
    assert!(!presented.contains(&record.secret_hash));
    assert_ne!(record.secret_hash, secret);
}

#[test]
fn every_token_is_distinct() {
    // Both halves come from the OS. A repeat in either would mean one caller's
    // token opening another's chain.
    let mut seen = std::collections::HashSet::new();
    for _ in 0..64 {
        let (_, presented) = issue("acme", "p", vec![], None, 0, Duration::from_secs(60));
        assert!(seen.insert(presented), "a refresh token repeated");
    }
}

#[test]
fn the_ttl_lands_on_the_record() {
    let (record, _) = issue("acme", "p", vec![], None, 1_000, Duration::from_secs(900));
    assert_eq!(record.issued_at_secs, 1_000);
    assert_eq!(record.expires_at_secs, 1_900);
    assert!(record.is_live(1_899));
    assert!(!record.is_live(1_900));
}

#[test]
fn the_claims_to_re_evaluate_are_kept() {
    let groups = vec!["eng".to_string(), "oncall".to_string()];
    let (record, _) = issue(
        "acme",
        "p",
        groups.clone(),
        None,
        0,
        Duration::from_secs(60),
    );
    // Claims, not permissions. Storing the granted permissions would freeze
    // them, which is the thing re-evaluation exists to avoid.
    assert_eq!(record.groups, groups);
}

/// Every refresh refusal is a refused credential, and the two an operator
/// alerts on -- a replay and a wrong secret -- are also counted on their own.
#[test]
fn refresh_refusals_are_counted() {
    use std::sync::Arc;

    use axum::extract::{Path, State};

    use crate::store::memory::InMemoryStore;
    use crate::store::{AuthStore, StoreConfig};

    let recorder = crate::test_support::CountingRecorder::default();
    recorder.run(async {
        let store = Arc::new(InMemoryStore::new(StoreConfig {
            changes_limit: crate::config::DEFAULT_CHANGES_LIMIT,
            change_retention_max_rows: Some(crate::config::DEFAULT_CHANGE_RETENTION_MAX_ROWS),
        }));
        store
            .set_tenant_signing_keys(
                "t1",
                crate::auth::keys::generate_signing_keys().expect("keys"),
            )
            .await
            .expect("keys");
        let state = crate::test_support::app_state_ready(store.clone());
        let refresh = |token: String| {
            let state = state.clone();
            async move {
                refresh_token_handler(
                    Path("t1".to_string()),
                    State(state),
                    None,
                    Json(TokenRefreshRequest {
                        refresh_token: token,
                        audience: None,
                    }),
                )
                .await
                .expect_err("refused")
            }
        };

        let now = now_secs();
        let (wrong_secret, _) = issue("t1", "p", vec![], None, now, Duration::from_secs(60));
        let wrong_secret_id = wrong_secret.token_id.clone();
        store
            .insert_refresh_token(wrong_secret)
            .await
            .expect("insert");
        let (mut spent, spent_presented) =
            issue("t1", "p", vec![], None, now, Duration::from_secs(60));
        spent.used = true;
        store.insert_refresh_token(spent).await.expect("insert");

        refresh("not a refresh token".to_string()).await;
        refresh(refresh_token::join(&wrong_secret_id, "not-the-secret")).await;
        refresh(spent_presented).await;
    });

    assert_eq!(
        recorder.count("felix_controlplane_auth_rejected_total{reason=refresh_refused}"),
        3
    );
    assert_eq!(recorder.count("felix_refresh_token_bad_secret_total"), 1);
    assert_eq!(recorder.count("felix_refresh_token_replays_total"), 1);
}

#[test]
fn debug_never_shows_a_token() {
    let request = TokenRefreshRequest {
        refresh_token: "refresh-secret".to_string(),
        audience: None,
    };
    let response = TokenRefreshResponse {
        felix_token: "access-secret".to_string(),
        expires_in: 900,
        token_type: "Bearer".to_string(),
        refresh_token: "refresh-secret".to_string(),
        refresh_expires_in: 60,
    };
    for rendered in [format!("{request:?}"), format!("{response:?}")] {
        assert!(!rendered.contains("secret"), "{rendered}");
    }
}

fn issuer(url: &str) -> crate::auth::idp_registry::IdpIssuerConfig {
    crate::auth::idp_registry::IdpIssuerConfig {
        issuer: url.to_string(),
        audiences: vec!["felix".to_string()],
        discovery_url: None,
        jwks_url: None,
        claim_mappings: Default::default(),
        ..Default::default()
    }
}

/// A refresh honours only groups from issuers the tenant still trusts, and
/// never a bare name.
#[test]
fn a_refresh_honours_only_groups_from_trusted_issuers() {
    let recorded = vec![
        "https://corp.example#ops".to_string(),
        "https://removed.example#ops".to_string(),
        // A prefix of a trusted issuer is not that issuer.
        "https://corp.example.evil#ops".to_string(),
        "ops".to_string(),
    ];
    let issuers = [issuer("https://corp.example")];
    assert_eq!(
        refreshable_groups(&recorded, &issuers),
        vec!["https://corp.example#ops".to_string()]
    );
}

/// A state where `p:user` may read, holding one 100-second refresh chain
/// for it, with a fixed end or not. Returns the token to present.
async fn chain(fixed_end: bool) -> (AppState, String, i64) {
    use crate::store::AuthStore;
    let (store, _keys) = crate::test_support::one_shard_cluster().await;
    store
        .add_rbac_policy(
            "t1",
            crate::auth::rbac::policy_store::PolicyRule {
                subject: "p:user".to_string(),
                object: "stream:t1/ns/feed".to_string(),
                action: "stream.subscribe".to_string(),
            },
        )
        .await
        .expect("policy");
    let state = crate::test_support::app_state_ready(store);
    let (mut first, presented) = issue(
        "t1",
        "p:user",
        vec![],
        None,
        now_secs(),
        Duration::from_secs(100),
    );
    let first_expiry = first.expires_at_secs;
    if fixed_end {
        first.chain_expires_at_secs = Some(first_expiry);
    }
    state
        .store
        .insert_refresh_token(first)
        .await
        .expect("insert");
    (state, presented, first_expiry)
}

async fn refresh_once(state: &AppState, presented: String) -> (TokenRefreshResponse, RefreshToken) {
    let Json(refreshed) = refresh_token_handler(
        Path("t1".to_string()),
        State(state.clone()),
        None,
        Json(TokenRefreshRequest {
            refresh_token: presented,
            audience: None,
        }),
    )
    .await
    .expect("refresh");
    let (token_id, _) = refresh_token::split(&refreshed.refresh_token).expect("token");
    let next = state
        .store
        .peek_refresh_token("t1", token_id)
        .await
        .expect("peek")
        .expect("stored");
    (refreshed, next)
}

/// **Rotation never moves the end of a chain an IdP token started**
/// (#3600). Each refresh used to start the replacement with a full TTL, so a
/// chain that kept refreshing never ended. The access tokens it mints end
/// with it too.
#[tokio::test]
async fn rotation_never_extends_an_exchanged_chain() {
    let (state, mut presented, deadline) = chain(true).await;
    for _ in 0..3 {
        let (refreshed, next) = refresh_once(&state, presented).await;
        assert!(
            refreshed.refresh_expires_in <= 100,
            "{}",
            refreshed.refresh_expires_in
        );
        assert!(refreshed.expires_in <= 100, "{}", refreshed.expires_in);
        assert!(felix_exp(&refreshed.felix_token) <= deadline);
        assert_eq!(next.expires_at_secs, deadline);
        assert_eq!(next.chain_expires_at_secs, Some(deadline));
        presented = refreshed.refresh_token;
    }
}

/// **A chain with no IdP token behind it still slides**, so a node
/// credential renews for as long as the broker keeps refreshing: each
/// replacement gets a full refresh TTL.
#[tokio::test]
async fn a_node_chain_slides_past_its_first_expiry() {
    let (state, mut presented, first_expiry) = chain(false).await;
    for _ in 0..2 {
        let (refreshed, next) = refresh_once(&state, presented).await;
        assert!(next.expires_at_secs > first_expiry);
        assert_eq!(next.chain_expires_at_secs, None);
        assert_eq!(refreshed.refresh_expires_in, refresh_ttl().as_secs());
        assert_eq!(
            refreshed.expires_in,
            crate::auth::exchange::access_token_ttl().as_secs()
        );
        presented = refreshed.refresh_token;
    }
}

/// The `exp` of a minted Felix token, read without checking its signature.
fn felix_exp(token: &str) -> i64 {
    use base64::Engine;
    let payload = token.split('.').nth(1).expect("payload");
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .expect("base64");
    let claims: serde_json::Value = serde_json::from_slice(&bytes).expect("claims");
    claims["exp"].as_i64().expect("exp")
}

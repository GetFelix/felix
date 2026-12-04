//! Token exchange: `POST /v1/tenants/{tenant_id}/token/exchange`.
//!
//! This is the boundary between external IdP identity and Felix authorization.
//! An upstream OIDC token is validated against the tenant's configured
//! issuers, RBAC decides the effective permissions, and the result is a Felix
//! EdDSA token for the broker. The request body can narrow those permissions
//! but can never widen them.
use felix_common::random::HashSet;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::api::AppState;
use crate::api::error::{
    ApiError, api_conflict, api_internal, api_internal_message, api_validation_error,
};
use crate::auth::bearer::{Refusal, extract_bearer, refused};
use crate::auth::cert_binding::ExchangeBinding;
use crate::auth::delegate::{JWT_TOKEN_TYPE, holds_token_delegate, verified_actor};
use crate::auth::felix_token::{
    BROKER_AUDIENCE, CONTROLPLANE_AUDIENCE, Validity, mint_token_valid,
};
use crate::auth::jti::{JtiClaim, SingleUse};
use crate::auth::oidc::OidcError;
use crate::auth::principal;
use crate::auth::rbac::authorize::{
    ACTION_STREAM_CREATE, ACTION_STREAM_TRIM, ACTION_TOKEN_DELEGATE, ParsedObject, format_object,
    narrow_object, parse_object, parse_permission,
};
use crate::auth::rbac::enforcer::build_enforcer;
use crate::auth::rbac::permissions::effective_permissions;
use crate::auth::rbac::policy_store::GroupingRule;
use crate::auth::refresh_token::Narrowing;
use crate::store::StoreError;

/// Optional narrowing filter: keep only these actions and/or resources out of
/// what RBAC already granted. Never widens scope.
#[derive(Deserialize, ToSchema, Clone, Default)]
pub struct TokenExchangeRequest {
    /// Keep only these actions, on every resource the token keeps.
    pub requested: Option<Vec<String>>,
    /// Keep only these resources, for every action the token keeps.
    pub resources: Option<Vec<String>>,
    /// Keep only these `action:object` pairs, each narrowed separately, so a
    /// token can read one resource and write another. Requires `requested`
    /// to be sent as `[]` and `resources` to be absent or empty: an older
    /// control plane ignores `permissions`, and an empty `requested` makes it
    /// refuse instead of minting full rights. Sent empty by a holder of
    /// `token.delegate` for a connection-only broker token, with no
    /// permissions, for a gateway's own connections.
    #[serde(default)]
    pub permissions: Option<Vec<String>>,
    /// Who the token is for: `felix-broker` (the default) to connect to
    /// brokers, or `felix-controlplane` for this API. A token is accepted by
    /// one of the two, never both.
    #[serde(default)]
    pub audience: Option<String>,
    /// RFC 8693 `actor_token`: the `felix-controlplane` token of the gateway
    /// that will delegate this token, holding `token.delegate` on the tenant.
    /// The broker token is minted with `may_act` naming it, and only that
    /// principal can have it delegated. Broker audience only.
    #[serde(default)]
    pub actor_token: Option<String>,
    /// `urn:ietf:params:oauth:token-type:jwt` when sent.
    #[serde(default)]
    pub actor_token_type: Option<String>,
}

impl std::fmt::Debug for TokenExchangeRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenExchangeRequest")
            .field("requested", &self.requested)
            .field("resources", &self.resources)
            .field("permissions", &self.permissions)
            .field("audience", &self.audience)
            .field(
                "actor_token",
                &self.actor_token.as_ref().map(|_| "<redacted>"),
            )
            .field("actor_token_type", &self.actor_token_type)
            .finish()
    }
}

/// The minted Felix bearer token plus expiry. Treat `felix_token` as a secret.
#[derive(Serialize, ToSchema, Clone)]
pub struct TokenExchangeResponse {
    pub felix_token: String,
    pub expires_in: u64,
    pub token_type: String,
    /// Presented to `/token/refresh` for a new access token, without another
    /// IdP round trip. Single-use: refreshing mints its replacement. Absent
    /// when the issuer's `refresh_ttl_seconds`, or the IdP token's
    /// `felix_refresh_ttl` claim, is 0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    /// Seconds until the refresh chain ends. Rotation never moves it later.
    /// Absent with `refresh_token`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_expires_in: Option<u64>,
}

impl std::fmt::Debug for TokenExchangeResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenExchangeResponse")
            .field("felix_token", &"<redacted>")
            .field("expires_in", &self.expires_in)
            .field("token_type", &self.token_type)
            .field("refresh_token", &"<redacted>")
            .field("refresh_expires_in", &self.refresh_expires_in)
            .finish()
    }
}

/// Exchange an upstream IdP token for a Felix EdDSA token.
///
/// # Errors
/// `400` for a malformed narrowing, `401` for a missing or invalid bearer
/// token, `403` when the issuer is not allowed or no permissions remain, `403`
/// with code `actor_refused` for an `actor_token` that is refused, `409` for
/// `permissions`, or a single-use issuer's token, before every Raft member
/// supports it, `500` for store failures, including a single-use token whose
/// record did not commit.
#[utoipa::path(
    post,
    path = "/v1/tenants/{tenant_id}/token/exchange",
    tag = "auth",
    params(("tenant_id" = String, Path, description = "Tenant identifier")),
    request_body = TokenExchangeRequest,
    responses(
        (status = 200, description = "Exchange token", body = TokenExchangeResponse),
        (status = 400, description = "Invalid narrowing"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden; code `actor_refused` when the actor_token is refused"),
        (status = 409, description = "Pair narrowing, or a token from a single-use issuer, needs every control-plane member upgraded")
    )
)]
pub async fn exchange_token(
    Path(tenant_id): Path<String>,
    State(state): State<AppState>,
    headers: HeaderMap,
    binding: Option<Extension<ExchangeBinding>>,
    body: Option<Json<TokenExchangeRequest>>,
) -> Result<Json<TokenExchangeResponse>, ApiError> {
    let bearer = extract_bearer(&headers)?;
    let request = body.map(|Json(value)| value).unwrap_or_default();
    let audience = token_audience(request.audience.as_deref())?;

    // Forbidden (not 404) for unknown tenants, so callers can't probe which
    // tenants exist.
    let tenant_exists = state
        .store
        .tenant_exists(&tenant_id)
        .await
        .map_err(|err| api_internal("failed to check tenant", &err))?;
    if !tenant_exists {
        return Err(refused(Refusal::Forbidden, "tenant not allowed"));
    }

    let issuers = state
        .store
        .list_idp_issuers(&tenant_id)
        .await
        .map_err(|err| api_internal("failed to load issuers", &err))?;
    if issuers.is_empty() {
        // Same ambiguity as a missing signing key on the bearer path: a tenant
        // with no issuers and a tenant this instance has not learned about yet
        // look identical from here. "No issuers configured" sends an operator
        // to the tenant's IdP settings, which are fine (#601).
        return Err(match state.readiness.check().await {
            Ok(()) => refused(Refusal::Forbidden, "no issuers configured"),
            Err(reason) => crate::auth::bearer::cannot_verify(&reason.to_string()),
        });
    }

    let validated = match state.oidc_validator.validate(bearer, &issuers).await {
        Ok(token) => token,
        Err(OidcError::IssuerNotAllowed) => {
            return Err(refused(Refusal::Forbidden, "issuer not allowed"));
        }
        Err(_) => return Err(refused(Refusal::InvalidToken, "invalid token")),
    };
    if let Some(single_use) = &validated.single_use {
        claim_single_use(&state, &validated.issuer, validated.issued_at, single_use).await?;
    }

    // Scoped by issuer before anything else sees them: a tenant can trust
    // several IdPs, and a group name is only as trustworthy as the IdP that
    // asserted it.
    let scoped = validated
        .groups
        .iter()
        .map(|group| scoped_group(&validated.issuer, group))
        .collect();
    let principal = principal::from_claims(&validated.issuer, &validated.subject, scoped);
    crate::audit::note_verified("idp_token", &tenant_id, &principal.principal_id, None);
    mint_for_assertion(
        &state,
        &tenant_id,
        &principal.principal_id,
        &principal.groups,
        &request,
        audience,
        binding.as_ref().map(|Extension(binding)| binding),
        Some(&Assertion::from(&validated)),
    )
    .await
    .map(Json)
}

/// Record a single-use token's `jti`, or refuse the exchange. Nothing is
/// answered until the record has committed: a claim that fails or times out
/// refuses, even if it commits later, which only uses the token up.
async fn claim_single_use(
    state: &AppState,
    issuer: &str,
    issued_at: i64,
    single_use: &SingleUse,
) -> Result<(), ApiError> {
    let claim = state
        .store
        .claim_jti(
            issuer,
            &single_use.jti,
            issued_at,
            single_use.until,
            chrono::Utc::now().timestamp(),
        )
        .await;
    match claim {
        Ok(JtiClaim::Claimed) => Ok(()),
        Ok(JtiClaim::Replayed | JtiClaim::Expired | JtiClaim::Full) => {
            Err(refused(Refusal::InvalidToken, "invalid token"))
        }
        Err(StoreError::Conflict(message)) => Err(api_conflict("conflict", &message)),
        Err(err) => Err(api_internal("failed to record the token's jti", &err)),
    }
}

/// The Felix token and refresh token for `principal_id` in `tenant_id`, with
/// the permissions RBAC grants it, narrowed by `request`. `groups` are the
/// identity provider's group claims, already scoped by issuer. With
/// `binding`, the token must be issued to the client's certificate.
pub(crate) async fn mint_for_principal(
    state: &AppState,
    tenant_id: &str,
    principal_id: &str,
    groups: &[String],
    request: &TokenExchangeRequest,
    audience: &str,
    binding: Option<&ExchangeBinding>,
) -> Result<TokenExchangeResponse, ApiError> {
    mint_for_assertion(
        state,
        tenant_id,
        principal_id,
        groups,
        request,
        audience,
        binding,
        None,
    )
    .await
}

/// The refusal for an IdP token issued at or before a revocation of its
/// principal.
const ASSERTION_REVOKED: &str = "the token was issued before its principal was revoked";

/// What an exchange takes from the IdP token it is based on.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Assertion {
    /// The IdP token's `iat`.
    pub(crate) issued_at: i64,
    /// The IdP token's `exp`. The access token expires no later.
    pub(crate) expires_at: i64,
    /// The issuer's and the token's refresh limit, in seconds: see
    /// [`crate::auth::oidc::ValidatedToken::refresh_ttl_cap`].
    pub(crate) refresh_ttl_cap: Option<u64>,
}

impl From<&crate::auth::oidc::ValidatedToken> for Assertion {
    fn from(token: &crate::auth::oidc::ValidatedToken) -> Self {
        Self {
            issued_at: token.issued_at,
            expires_at: token.expires_at,
            refresh_ttl_cap: token.refresh_ttl_cap,
        }
    }
}

/// [`mint_for_principal`] on the strength of an IdP token. Refused with `401`
/// when it was issued at or before the principal's assertion cutoff (an
/// explicit revocation) plus the allowed clock skew, both before minting and
/// again once the refresh token is stored. The access token expires by the
/// IdP token's `exp`, and the refresh chain lasts no longer than the
/// assertion's refresh limit allows.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn mint_for_assertion(
    state: &AppState,
    tenant_id: &str,
    principal_id: &str,
    groups: &[String],
    request: &TokenExchangeRequest,
    audience: &str,
    binding: Option<&ExchangeBinding>,
    assertion: Option<&Assertion>,
) -> Result<TokenExchangeResponse, ApiError> {
    let issued_at = assertion.map(|assertion| assertion.issued_at);
    let tenant_id = tenant_id.to_string();
    let mut narrowing = narrowing_for(request, &tenant_id, audience)?;
    if request.actor_token.is_some() && audience != BROKER_AUDIENCE {
        return Err(api_validation_error(
            "actor_token is only taken for a felix-broker token",
        ));
    }
    if request
        .actor_token_type
        .as_deref()
        .is_some_and(|kind| kind != JWT_TOKEN_TYPE)
    {
        return Err(api_validation_error(&format!(
            "actor_token_type must be {JWT_TOKEN_TYPE}"
        )));
    }
    let policies = state
        .store
        .list_rbac_policies(&tenant_id)
        .await
        .map_err(|err| api_internal("failed to load policies", &err))?;
    let mut groupings = state
        .store
        .list_rbac_groupings(&tenant_id)
        .await
        .map_err(|err| api_internal("failed to load groupings", &err))?;
    add_group_claim_groupings(&mut groupings, principal_id, groups);

    let enforcer = build_enforcer(&policies, &groupings, &tenant_id)
        .await
        .map_err(|err| {
            tracing::error!(error = ?err, "failed to build rbac enforcer");
            api_internal_message("failed to build enforcer")
        })?;

    let granted = effective_permissions(&enforcer, principal_id, &tenant_id);
    let perms = for_fleet(
        for_audience(
            narrow_permissions(granted.clone(), &narrowing, &tenant_id),
            audience,
        ),
        audience,
        head_trim_finalized(state).await,
    );

    // A token with no permissions usually masks a misconfiguration, so it is
    // refused unless it is a gateway's connection-only token.
    if perms.is_empty() && !may_connect_only(&granted, &narrowing, &tenant_id) {
        return Err(refused(Refusal::Forbidden, "no permissions"));
    }

    let keys = state
        .store
        .get_tenant_signing_keys(&tenant_id)
        .await
        .map_err(|err| api_internal("failed to load signing keys", &err))?;
    if let Some(actor_token) = &request.actor_token {
        narrowing.may_act = Some(verified_actor(state, &keys, &tenant_id, actor_token).await?);
    }
    if let Some(binding) = binding {
        binding.check(principal_id, narrowing.may_act.as_deref())?;
    }

    let skew = state.oidc_validator.clock_skew_seconds();
    // Only an explicit revocation refuses the IdP token. An RBAC edit's
    // cutoff ends what Felix minted under the old rules, and the token
    // minted here carries the current ones.
    let cutoffs = crate::auth::revocation::cutoffs(state, &tenant_id, principal_id).await?;
    if let Some(issued_at) = issued_at
        && crate::auth::revocation::assertion_revoked(issued_at, cutoffs.assertions, skew)
    {
        return Err(refused(Refusal::InvalidToken, ASSERTION_REVOKED));
    }
    // Token times are whole seconds, and the cutoff may come from a member
    // whose clock is ahead: the token minted here must carry an `iat` after it.
    crate::auth::revocation::wait_past(cutoffs.tokens).await;
    let now = crate::auth::refresh::now_secs();
    let validity = Validity {
        iat: now,
        exp: access_token_expiry(now, assertion),
    };
    // Accepted inside the clock skew, but already past its `exp` here.
    if validity.exp <= now {
        return Err(refused(Refusal::InvalidToken, "invalid token"));
    }
    let felix_token = mint_token_valid(
        &keys,
        &tenant_id,
        principal_id,
        perms,
        validity,
        audience,
        narrowing.may_act.as_deref(),
    )
    .map_err(|_| api_internal_message("failed to mint token"))?;

    // The refresh token is what makes the short access TTL above workable for
    // anything long-running. Its group claims are recorded rather than its
    // permissions: a refresh re-runs RBAC, so a grant removed later stops
    // working without waiting for a re-exchange. The narrowing is recorded so
    // refresh re-applies it rather than handing back full rights.
    let refresh_ttl = exchange_refresh_ttl(assertion);
    let refresh = if refresh_ttl.is_zero() {
        None
    } else {
        let (mut record, refresh_secret) = crate::auth::refresh::issue(
            &tenant_id,
            principal_id,
            groups.to_vec(),
            None,
            now,
            refresh_ttl,
        );
        record.narrowing = Some(narrowing);
        // Only a chain from an IdP token has a fixed end: its holder can
        // always exchange a fresh one.
        if assertion.is_some() {
            record.chain_expires_at_secs = Some(record.expires_at_secs);
        }
        let family_id = record.family_id.clone();
        state
            .store
            .insert_refresh_token(record)
            .await
            .map_err(|err| match err {
                // A pair narrowing during a rolling upgrade, before every Raft
                // member can keep it; the message says so.
                StoreError::Conflict(message) => api_conflict("conflict", &message),
                err => api_internal("failed to store refresh token", &err),
            })?;
        Some((family_id, refresh_secret))
    };
    #[cfg(test)]
    if let Ok(revoked_at) = tests::REVOKE_AFTER_STORE.try_with(|at| *at) {
        state
            .store
            .revoke_principals_explicitly(&tenant_id, vec![principal_id.to_string()], revoked_at)
            .await
            .expect("revoke");
    }
    // A revocation that landed since the read above may have already ended
    // the principal's chains, and missed this one. Revoking writes the cutoff
    // before it ends chains, so a chain stored after that sees it here.
    if let Some(issued_at) = issued_at {
        let cutoffs = crate::auth::revocation::cutoffs(state, &tenant_id, principal_id).await?;
        if crate::auth::revocation::assertion_revoked(issued_at, cutoffs.assertions, skew) {
            if let Some((family_id, _)) = &refresh {
                state
                    .store
                    .revoke_refresh_family(&tenant_id, family_id)
                    .await
                    .map_err(|err| api_internal("failed to revoke refresh family", &err))?;
            }
            return Err(refused(Refusal::InvalidToken, ASSERTION_REVOKED));
        }
    }
    if refresh.is_some() {
        metrics::counter!("felix_refresh_tokens_issued_total", "via" => "exchange").increment(1);
    }

    Ok(TokenExchangeResponse {
        felix_token,
        expires_in: (validity.exp - now) as u64,
        token_type: "Bearer".to_string(),
        refresh_expires_in: refresh.as_ref().map(|_| refresh_ttl.as_secs()),
        refresh_token: refresh.map(|(_, secret)| secret),
    })
}

/// When an access token minted at `now` expires: [`access_token_ttl`] later,
/// or at the IdP token's `exp` if that comes first.
fn access_token_expiry(now: i64, assertion: Option<&Assertion>) -> i64 {
    let exp = now.saturating_add(access_token_ttl().as_secs() as i64);
    assertion.map_or(exp, |assertion| exp.min(assertion.expires_at))
}

/// How long the refresh chain an exchange starts lasts: the global
/// [`crate::auth::refresh::refresh_ttl`], shortened by the issuer's setting
/// and the token's claim. Zero means no refresh token.
fn exchange_refresh_ttl(assertion: Option<&Assertion>) -> Duration {
    let global = crate::auth::refresh::refresh_ttl();
    match assertion.and_then(|assertion| assertion.refresh_ttl_cap) {
        Some(cap) => global.min(Duration::from_secs(cap)),
        None => global,
    }
}

/// The audience a caller asked for, `felix-broker` when it did not say.
pub(crate) fn token_audience(requested: Option<&str>) -> Result<&'static str, ApiError> {
    match requested {
        None | Some(BROKER_AUDIENCE) => Ok(BROKER_AUDIENCE),
        Some(CONTROLPLANE_AUDIENCE) => Ok(CONTROLPLANE_AUDIENCE),
        Some(_) => Err(api_validation_error(
            "audience must be felix-broker or felix-controlplane",
        )),
    }
}

/// How long a minted access token is good for.
///
/// Short by default (900s) to limit blast radius if one leaks. Refresh is what
/// keeps a long-running caller authenticated, so raising this is a tuning knob
/// rather than the way to stay up — see `FELIX_REFRESH_TOKEN_TTL_SECONDS`.
pub fn access_token_ttl() -> Duration {
    Duration::from_secs(
        std::env::var("FELIX_EXCHANGE_TOKEN_TTL_SECONDS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|&value| value > 0)
            .unwrap_or(900),
    )
}

/// The narrowing `request` asks for, as the refresh record keeps it.
///
/// With `permissions`, `requested` must be `[]` and is recorded that way, so a
/// control plane that predates `permissions` refreshes the chain to nothing
/// rather than to full rights.
fn narrowing_for(
    request: &TokenExchangeRequest,
    tenant_id: &str,
    audience: &str,
) -> Result<Narrowing, ApiError> {
    if let Some(pairs) = &request.permissions {
        if request
            .requested
            .as_ref()
            .is_none_or(|actions| !actions.is_empty())
            || request
                .resources
                .as_ref()
                .is_some_and(|hints| !hints.is_empty())
        {
            return Err(api_validation_error(
                "permissions needs requested: [] and no resources",
            ));
        }
        for pair in pairs {
            parse_permission(pair, tenant_id).map_err(|err| {
                api_validation_error(&format!("permission {pair:?} is invalid: {err}"))
            })?;
        }
    }
    Ok(Narrowing {
        requested: request.requested.clone(),
        resources: request
            .resources
            .clone()
            .filter(|_| request.permissions.is_none()),
        permissions: request.permissions.clone(),
        audience: audience.to_string(),
        may_act: None,
    })
}

/// `perms` without what only the control plane enforces, on a broker token.
///
/// `token.delegate` and `stream.create` are checked here and nowhere else,
/// and a broker refuses a token naming an action it cannot parse.
pub(crate) fn for_audience(mut perms: Vec<String>, audience: &str) -> Vec<String> {
    if audience == BROKER_AUDIENCE {
        perms.retain(|perm| {
            perm.split_once(':').is_none_or(|(action, _)| {
                action != ACTION_TOKEN_DELEGATE && action != ACTION_STREAM_CREATE
            })
        });
    }
    perms
}

/// `perms` without `stream.trim` on a broker token until the fleet has
/// finalized `head_trim`.
///
/// A broker that predates the action refuses the whole token. Until every
/// broker has it, a holder of `stream.manage` can still trim, since brokers
/// that know the action take that grant for it.
pub(crate) fn for_fleet(mut perms: Vec<String>, audience: &str, head_trim: bool) -> Vec<String> {
    if audience == BROKER_AUDIENCE && !head_trim {
        perms.retain(|perm| {
            perm.split_once(':')
                .is_none_or(|(action, _)| action != ACTION_STREAM_TRIM)
        });
    }
    perms
}

/// Whether the fleet has finalized `head_trim`, so a broker token may name
/// `stream.trim`. A fleet-feature read that fails answers no: only
/// `stream.trim` is left off, and the rest of the token is still minted.
pub(crate) async fn head_trim_finalized(state: &AppState) -> bool {
    finalized_or_closed(
        crate::api::streams::fleet_finalized(state, felix_common::fleet::HEAD_TRIM).await,
    )
}

/// The read's answer, or `false` with a warning when it failed.
fn finalized_or_closed(read: Result<bool, ApiError>) -> bool {
    read.unwrap_or_else(|err| {
        tracing::warn!(
            error = ?err,
            "could not read the fleet features; minting without `stream.trim`"
        );
        false
    })
}

/// Whether `narrowing` asks for a connection-only broker token, one with no
/// permissions at all, and the principal may have one.
///
/// A delegating gateway authenticates its shared connections as itself and
/// carries every user on delegated tokens, so its own token needs no data
/// permission. Only a holder of `token.delegate` on the whole tenant gets one;
/// for anyone else an empty token stays a refusal. It is asked for with
/// `requested: []` and `permissions: []`, which a control plane that predates
/// it already narrows to nothing and refuses.
pub(crate) fn may_connect_only(granted: &[String], narrowing: &Narrowing, tenant_id: &str) -> bool {
    narrowing.audience == BROKER_AUDIENCE
        && narrowing
            .permissions
            .as_ref()
            .is_some_and(|pairs| pairs.is_empty())
        && holds_token_delegate(granted, tenant_id)
}

/// `perms` narrowed as `narrowing` says. `permissions`, when present, is the
/// whole narrowing; the empty `requested` beside it is only there for older
/// control planes.
pub(crate) fn narrow_permissions(
    perms: Vec<String>,
    narrowing: &Narrowing,
    tenant_id: &str,
) -> Vec<String> {
    match &narrowing.permissions {
        Some(pairs) => filter_pairs(perms, pairs, tenant_id),
        None => filter_permissions(
            perms,
            narrowing.requested.as_deref(),
            narrowing.resources.as_deref(),
            tenant_id,
        ),
    }
}

/// Keep each granted permission narrowed by every `action:object` pair with
/// the same action, the rule [`filter_permissions`] applies, but per pair
/// rather than across every requested action and resource. Never widens: the
/// action must match a grant exactly, the object is cut down to what the
/// grant covers, and a pair that does not parse matches nothing.
fn filter_pairs(perms: Vec<String>, pairs: &[String], tenant_id: &str) -> Vec<String> {
    let wanted: Vec<(&str, ParsedObject)> = pairs
        .iter()
        .filter_map(|pair| {
            let (action, object) = pair.split_once(':')?;
            Some((action, parse_object(object, tenant_id).ok()?))
        })
        .collect();

    let mut kept = Vec::new();
    let mut seen = HashSet::default();
    for perm in perms {
        let Some((action, object)) = perm.split_once(':') else {
            continue;
        };
        let Ok(granted) = parse_object(object, tenant_id) else {
            continue;
        };
        for (wanted_action, wanted_object) in &wanted {
            if *wanted_action != action {
                continue;
            }
            if let Some(narrowed) = narrow_object(&granted, wanted_object) {
                let narrowed = format!("{action}:{}", format_object(&narrowed));
                if seen.insert(narrowed.clone()) {
                    kept.push(narrowed);
                }
            }
        }
    }
    kept
}

/// Keep what was granted AND requested. `requested` filters by action;
/// `resources` narrows each grant to the part a resource hint covers, so
/// asking for one stream out of a namespace grant yields that stream, not the
/// namespace. Never widens: a hint outside every grant yields nothing, and a
/// hint that does not parse matches nothing.
pub(crate) fn filter_permissions(
    perms: Vec<String>,
    requested: Option<&[String]>,
    resources: Option<&[String]>,
    tenant_id: &str,
) -> Vec<String> {
    let requested_actions =
        requested.map(|actions| actions.iter().map(String::as_str).collect::<HashSet<_>>());
    let hints = resources.map(|resources| {
        resources
            .iter()
            .filter_map(|hint| parse_object(hint, tenant_id).ok())
            .collect::<Vec<_>>()
    });

    let mut kept = Vec::new();
    let mut seen = HashSet::default();
    for perm in perms {
        let Some((action, object)) = perm.split_once(':') else {
            continue;
        };
        if let Some(actions) = &requested_actions
            && !actions.contains(action)
        {
            continue;
        }
        let Some(hints) = &hints else {
            if seen.insert(perm.clone()) {
                kept.push(perm);
            }
            continue;
        };
        let Ok(granted) = parse_object(object, tenant_id) else {
            continue;
        };
        for hint in hints {
            if let Some(narrowed) = narrow_object(&granted, hint) {
                let narrowed = format!("{action}:{}", format_object(&narrowed));
                if seen.insert(narrowed.clone()) {
                    kept.push(narrowed);
                }
            }
        }
    }
    kept
}

/// An IdP group's name as RBAC sees it: `{issuer}#{group}`, so the RBAC
/// subject is `group:{issuer}#{group}`.
///
/// Without the issuer, any IdP a tenant admin registers could assert
/// `groups: ["ops"]` and inherit every grant made to `group:ops`, including
/// cluster scope granted to operators in the same tenant. The issuer comes
/// from the validated token, and issuers are refused with a `#`, so the
/// split is unambiguous.
pub(crate) fn scoped_group(issuer: &str, group: &str) -> String {
    format!("{issuer}#{group}")
}

// Group claims from the IdP become ephemeral Casbin groupings for this
// request only; they are never persisted.
pub(crate) fn add_group_claim_groupings(
    groupings: &mut Vec<GroupingRule>,
    principal_id: &str,
    groups: &[String],
) {
    for group in groups {
        let membership = GroupingRule {
            user: principal_id.to_string(),
            role: group_subject(group),
        };
        if !groupings.contains(&membership) {
            groupings.push(membership);
        }
    }
}

// Always prefixed, even when the value already starts with `group:`: an IdP
// group named `group:ops` is a different group from `ops`.
fn group_subject(group: &str) -> String {
    format!("group:{group}")
}

#[cfg(test)]
mod tests;

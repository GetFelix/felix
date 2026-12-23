//! Ending a principal's broker sessions before its tokens expire.
//!
//! A revocation is a cutoff time: every broker token the principal was issued
//! at or before it is refused, and brokers end the streams those tokens
//! opened. Brokers poll [`principal_revocation_changes`] the way they poll the
//! catalog feeds. `docs/auth.md` ("Revoking a principal") has the rest.
use felix_common::random::HashMap;
use std::collections::BTreeSet;
use std::time::Duration;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::api::AppState;
use crate::api::error::{ApiError, api_internal};
use crate::auth::bearer::{require_cluster_action, require_tenant_action};
use crate::auth::rbac::authorize::{ACTION_NODE_VIEW, ACTION_RBAC_VIEW, ParsedObject};
use crate::auth::rbac::policy_store::GroupingRule;
use crate::store::StoreResult;

/// The principal id that stands for every principal of a tenant.
pub const ALL_PRINCIPALS: &str = "*";

/// The longest a mint waits for the second of a revocation to pass. More than
/// this is clock skew between members, and waiting longer would not fix it.
const MAX_MINT_WAIT: Duration = Duration::from_secs(2);

/// One principal's latest revocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PrincipalRevocation {
    /// Position in the feed. Rewritten each time the principal is revoked again.
    pub seq: u64,
    pub tenant_id: String,
    /// A token's `sub`, or `*` for every principal of the tenant.
    pub principal_id: String,
    /// Seconds since the epoch. Tokens issued at or before it are revoked.
    pub revoked_at: i64,
    /// Set only by an explicit revocation, never by an RBAC edit: an IdP
    /// token of the principal issued at or before it, plus the IdP clock
    /// skew, is refused at exchange. Seconds since the epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assertions_revoked_at: Option<i64>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct PrincipalRevocationChangesResponse {
    pub items: Vec<PrincipalRevocation>,
    pub next_seq: u64,
}

#[derive(Debug, Deserialize)]
pub struct ChangesQuery {
    #[serde(default)]
    since: u64,
}

/// Who loses rights when `subject` does: `subject`, and every subject that
/// reaches it through role assignments. An IdP group among them has members
/// only the IdP knows, so the whole tenant is named instead.
pub(crate) fn reached_by(groupings: &[GroupingRule], subject: &str) -> Vec<String> {
    let mut members: HashMap<&str, Vec<&str>> = HashMap::default();
    for grouping in groupings {
        members
            .entry(grouping.role.as_str())
            .or_default()
            .push(grouping.user.as_str());
    }
    let mut reached = BTreeSet::from([subject]);
    let mut pending = vec![subject];
    while let Some(next) = pending.pop() {
        for member in members.get(next).into_iter().flatten() {
            if reached.insert(member) {
                pending.push(member);
            }
        }
    }
    if reached.iter().any(|subject| subject.starts_with("group:")) {
        return vec![ALL_PRINCIPALS.to_string()];
    }
    reached.into_iter().map(str::to_string).collect()
}

/// Revoke `principal_ids` of `tenant_id` as of now, explicitly: their IdP
/// tokens issued until now stop exchanging too.
pub(crate) async fn revoke_explicitly(
    state: &AppState,
    tenant_id: &str,
    principal_ids: Vec<String>,
) -> StoreResult<()> {
    let count = principal_ids.len() as u64;
    state
        .store
        .revoke_principals_explicitly(tenant_id, principal_ids, crate::auth::refresh::now_secs())
        .await?;
    metrics::counter!("felix_principal_revocations_total").increment(count);
    Ok(())
}

/// Both of `principal_id`'s cutoffs, counting the whole tenant's.
pub(crate) async fn cutoffs(
    state: &AppState,
    tenant_id: &str,
    principal_id: &str,
) -> Result<crate::store::PrincipalCutoffs, ApiError> {
    state
        .store
        .principal_cutoffs(tenant_id, principal_id)
        .await
        .map_err(|err| api_internal("failed to load revocations", &err))
}

/// Whether an IdP token issued at `issued_at` predates `revoked_at`, its
/// principal's assertion cutoff, and so must not be exchanged.
///
/// The cutoff is a control-plane clock reading and `issued_at` an IdP's, so
/// `skew_secs` is added to the cutoff: an IdP clock running ahead would
/// otherwise stamp a token issued before the revocation with a later `iat`.
/// The cost is on the safe side: a fresh IdP token is refused until
/// `skew_secs` after the revocation.
pub(crate) fn assertion_revoked(issued_at: i64, revoked_at: Option<i64>, skew_secs: u64) -> bool {
    revoked_at.is_some_and(|cutoff| {
        issued_at <= cutoff.saturating_add(i64::try_from(skew_secs).unwrap_or(i64::MAX))
    })
}

/// Hold a mint until a revocation made this second is in the past. Token
/// times are whole seconds, so a token minted in the same second as a
/// revocation would be refused with the ones it replaced.
pub(crate) async fn wait_past(revoked_at: Option<i64>) {
    let Some(revoked_at) = revoked_at else {
        return;
    };
    let now_millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| since.as_millis() as i64)
        .unwrap_or(0);
    let wait_millis = (revoked_at.saturating_add(1)).saturating_mul(1000) - now_millis;
    if wait_millis > 0 {
        tokio::time::sleep(Duration::from_millis(wait_millis as u64).min(MAX_MINT_WAIT)).await;
    }
}

/// Principal revocations since a position, for brokers.
#[utoipa::path(
    get,
    path = "/v1/principal-revocations/changes",
    tag = "auth",
    params(("since" = Option<u64>, Query, description = "Last next_seq seen; 0 for all")),
    responses(
        (status = 200, body = PrincipalRevocationChangesResponse),
        (status = 401, description = "Missing or invalid bearer token", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing node.view:cluster:*", body = crate::api::types::ErrorResponse)
    )
)]
pub async fn principal_revocation_changes(
    Query(query): Query<ChangesQuery>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<PrincipalRevocationChangesResponse>, ApiError> {
    require_cluster_action(&state, &headers, ACTION_NODE_VIEW).await?;
    let changes = state
        .store
        .principal_revocations(query.since)
        .await
        .map_err(|err| api_internal("failed to load revocations", &err))?;
    Ok(Json(PrincipalRevocationChangesResponse {
        items: changes.items,
        next_seq: changes.next_seq,
    }))
}

/// One tenant's principal revocations since a position, for a service that
/// acts for the tenant's principals and must stop when one loses rights,
/// such as felixd's admission. The same feed as
/// [`principal_revocation_changes`], with only the tenant's rows, read with
/// `rbac.view` on the whole tenant instead of a cluster credential: a row
/// names a principal and no namespace, so a narrower grant cannot be served a
/// part of it. `since` and `next_seq` are positions in the whole feed, so a
/// page can be empty while `next_seq` moves on; a reader is caught up once
/// `next_seq` stops moving. A `since` past the end is answered from the start,
/// so a reader continues from the `next_seq` returned even if it is lower.
#[utoipa::path(
    get,
    path = "/v1/tenants/{tenant_id}/principal-revocations/changes",
    tag = "auth",
    params(
        ("tenant_id" = String, Path, description = "Tenant id"),
        ("since" = Option<u64>, Query, description = "Last next_seq seen; 0 for all")
    ),
    responses(
        (status = 200, body = PrincipalRevocationChangesResponse),
        (status = 401, description = "Missing or invalid bearer token", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing rbac.view on the whole tenant", body = crate::api::types::ErrorResponse)
    )
)]
pub async fn tenant_principal_revocation_changes(
    Path(tenant_id): Path<String>,
    Query(query): Query<ChangesQuery>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<PrincipalRevocationChangesResponse>, ApiError> {
    let target = ParsedObject::Tenant {
        tenant_id: tenant_id.clone(),
    };
    require_tenant_action(&state, &tenant_id, &headers, ACTION_RBAC_VIEW, &target).await?;
    let changes = state
        .store
        .principal_revocations(query.since)
        .await
        .map_err(|err| api_internal("failed to load revocations", &err))?;
    Ok(Json(PrincipalRevocationChangesResponse {
        items: changes
            .items
            .into_iter()
            .filter(|row| row.tenant_id == tenant_id)
            .collect(),
        next_seq: changes.next_seq,
    }))
}

#[cfg(test)]
mod tests;

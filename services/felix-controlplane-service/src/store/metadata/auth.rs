//! Per-tenant auth state: IdP issuers, RBAC rules, signing keys, the
//! bootstrap flag, and refresh tokens.
use super::*;
use crate::auth::felix_token::{SigningKey, TenantSigningKeys};
use crate::auth::idp_registry::IdpIssuerConfig;
use crate::auth::rbac::policy_store::{GroupingRule, PolicyRule};
use crate::auth::refresh_token::{RefreshToken, RefreshTokenTake};
use crate::store::MetadataStore;
use crate::store::raft::command::MetaResponse;
use crate::store::raft::soft_state::LeaderRequest;
use crate::store::{
    AuthChange, ChangeSet, Page, PageRequest, PrincipalCutoffs, Revocation, TenantAuthSeed,
};

impl MetadataStore {
    pub async fn list_idp_issuers(&self, tenant_id: &str) -> StoreResult<Vec<IdpIssuerConfig>> {
        self.applied()?.list_idp_issuers(tenant_id).await
    }

    pub async fn upsert_idp_issuer(
        &self,
        tenant_id: &str,
        issuer: IdpIssuerConfig,
    ) -> StoreResult<()> {
        writes::upsert_idp_issuer(self.port(), tenant_id, issuer).await
    }

    pub async fn delete_idp_issuer(&self, tenant_id: &str, issuer: &str) -> StoreResult<()> {
        writes::delete_idp_issuer(self.port(), tenant_id, issuer).await
    }

    pub async fn list_rbac_policies(&self, tenant_id: &str) -> StoreResult<Vec<PolicyRule>> {
        self.applied()?.list_rbac_policies(tenant_id).await
    }

    pub async fn list_rbac_groupings(&self, tenant_id: &str) -> StoreResult<Vec<GroupingRule>> {
        self.applied()?.list_rbac_groupings(tenant_id).await
    }

    /// A tenant's policy rules ordered by subject, object, then action, one
    /// page at a time.
    pub async fn list_rbac_policies_page(
        &self,
        tenant_id: &str,
        page: PageRequest<PolicyRule>,
    ) -> StoreResult<Page<PolicyRule>> {
        self.applied()?
            .list_rbac_policies_page(tenant_id, page)
            .await
    }

    /// A tenant's role assignments ordered by user, then role, one page at a
    /// time.
    pub async fn list_rbac_groupings_page(
        &self,
        tenant_id: &str,
        page: PageRequest<GroupingRule>,
    ) -> StoreResult<Page<GroupingRule>> {
        self.applied()?
            .list_rbac_groupings_page(tenant_id, page)
            .await
    }

    pub async fn add_rbac_policy(&self, tenant_id: &str, policy: PolicyRule) -> StoreResult<()> {
        writes::add_rbac_policy(self.port(), tenant_id, policy).await
    }

    pub async fn add_rbac_grouping(
        &self,
        tenant_id: &str,
        grouping: GroupingRule,
    ) -> StoreResult<()> {
        writes::add_rbac_grouping(self.port(), tenant_id, grouping).await
    }

    /// Remove one policy rule, matched on all three fields. `NotFound` when
    /// the tenant holds no such rule.
    pub async fn remove_rbac_policy(&self, tenant_id: &str, policy: PolicyRule) -> StoreResult<()> {
        writes::remove_rbac_policy(self.port(), tenant_id, policy).await
    }

    /// Remove one role assignment. `NotFound` when the tenant holds no such
    /// assignment.
    pub async fn remove_rbac_grouping(
        &self,
        tenant_id: &str,
        grouping: GroupingRule,
    ) -> StoreResult<()> {
        writes::remove_rbac_grouping(self.port(), tenant_id, grouping).await
    }

    /// Make `change` and record `revocation` with it, both or neither, so a
    /// change that takes rights back never commits without ending the
    /// sessions it reached. `NotFound` as for the plain change.
    pub async fn change_auth(
        &self,
        tenant_id: &str,
        change: AuthChange,
        revocation: Option<Revocation>,
    ) -> StoreResult<()> {
        writes::change_auth(self.port(), tenant_id, change, revocation).await
    }

    pub async fn get_tenant_signing_keys(&self, tenant_id: &str) -> StoreResult<TenantSigningKeys> {
        self.gated()?.get_tenant_signing_keys(tenant_id).await
    }

    pub async fn set_tenant_signing_keys(
        &self,
        tenant_id: &str,
        keys: TenantSigningKeys,
    ) -> StoreResult<()> {
        writes::set_tenant_signing_keys(self.port(), tenant_id, keys).await
    }

    /// The tenant's sealed encryption keys. `NotFound` when it has none.
    pub async fn get_tenant_encryption_keys(
        &self,
        tenant_id: &str,
    ) -> StoreResult<crate::model::TenantEncryptionKeys> {
        self.applied()?.get_tenant_encryption_keys(tenant_id).await
    }

    /// Every tenant's sealed encryption keys, deleted tenants' key id
    /// tombstones, and the tenant key counter as of that read. A tenant with
    /// no active keys is absent from the first map.
    pub async fn all_tenant_encryption_keys(
        &self,
    ) -> StoreResult<(
        std::collections::BTreeMap<String, crate::model::TenantEncryptionKeys>,
        std::collections::BTreeMap<String, Vec<String>>,
        u64,
    )> {
        Ok(self.applied()?.all_tenant_encryption_keys().await)
    }

    /// Deleted tenants' encryption key id tombstones, sorted by tenant and key id.
    pub async fn deleted_tenant_encryption_keys(&self) -> StoreResult<Vec<(String, Vec<String>)>> {
        Ok(self.applied()?.deleted_tenant_encryption_keys().await)
    }

    /// Which of `tenants` have an encryption key, sorted, and the tenant key
    /// counter as of that read.
    pub async fn encrypting_tenants(
        &self,
        tenants: &std::collections::BTreeSet<&str>,
    ) -> StoreResult<(Vec<String>, u64)> {
        Ok(self.applied()?.encrypting_tenants(tenants).await)
    }

    /// Add a version of the tenant's encryption key and make it current.
    /// `key` is generated and sealed by the caller, so every member stores
    /// the same bytes. `NotFound` when the tenant does not exist; `Conflict`
    /// when the `kid` is already in use, or the group is below the level
    /// that keeps encryption keys.
    pub async fn add_tenant_encryption_key(
        &self,
        tenant_id: &str,
        key: crate::model::TenantEncryptionKey,
    ) -> StoreResult<crate::model::TenantEncryptionKeys> {
        writes::add_tenant_encryption_key(self.port(), tenant_id, key).await
    }

    /// The tenant key counter, 0 until it starts at metadata level 67.
    pub async fn tenant_keys_seq(&self) -> StoreResult<u64> {
        Ok(self.applied()?.tenant_keys_seq().await)
    }

    /// Start the tenant key counter at 1 if it has not started. `Conflict`
    /// below metadata level 67.
    pub async fn start_tenant_key_counter(&self) -> StoreResult<u64> {
        writes::start_tenant_key_counter(self.port()).await
    }

    /// Keep `census` as `node_id`'s tenant key census. Nothing is written
    /// when it equals the one held, so a steady fleet writes nothing.
    /// `NotFound` for an unknown node; `Conflict` for a census from another
    /// registration or storage id, one whose `seq` is above the counter or
    /// below the last import's, and below metadata level 67.
    pub async fn record_tenant_key_census(
        &self,
        node_id: &str,
        census: crate::model::TenantKeyCensus,
    ) -> StoreResult<()> {
        if self.applied()?.tenant_key_census(node_id).await.as_ref() == Some(&census) {
            return Ok(());
        }
        writes::record_tenant_key_census(self.port(), node_id, census).await
    }

    /// Whether `tenant_id`'s key version `kid` could be retired now, and
    /// every reason it cannot, read from this member's applied state.
    /// `NotFound` for an unknown tenant or version.
    pub async fn tenant_key_retirement(
        &self,
        tenant_id: &str,
        kid: &str,
    ) -> StoreResult<crate::model::KeyRetirement> {
        let level = self.port().cluster_version_if_known().await;
        self.applied()?
            .tenant_key_retirement(tenant_id, kid, level)
            .await
    }

    /// Retire the tenant's key version `kid` if the retirement check passes
    /// when the command applies. `Refused` names what blocked it then, and
    /// nothing changed. A version already retired answers `Retired`.
    /// `NotFound` for an unknown tenant or version; `Conflict` below
    /// metadata level 68.
    pub async fn retire_tenant_encryption_key(
        &self,
        tenant_id: &str,
        kid: &str,
        at_secs: i64,
    ) -> StoreResult<crate::model::RetireOutcome> {
        writes::retire_tenant_encryption_key(self.port(), tenant_id, kid, at_secs).await
    }

    /// Replace the sealed form of the tenant's key version `kid`: the same
    /// key pair sealed under another root key, in a root rotation. The
    /// caller checks that `sealed` is that pair. `NotFound` when the tenant
    /// or version does not exist; `Conflict` when the group is below the
    /// level that reseals.
    pub async fn reseal_tenant_encryption_key(
        &self,
        tenant_id: &str,
        kid: &str,
        sealed: String,
    ) -> StoreResult<crate::model::TenantEncryptionKeys> {
        writes::reseal_tenant_encryption_key(self.port(), tenant_id, kid, sealed).await
    }

    /// Add `key` to the tenant's verification keys without signing with it.
    ///
    /// The first step of a rotation: the key is published in the JWKS so
    /// brokers learn it before any token they are shown carries it. `key` is
    /// generated by the caller, for the same reason bootstrap's keys are.
    /// `NotFound` when the tenant has no keys at all; `Conflict` when the
    /// `kid` is already in use.
    pub async fn stage_signing_key(
        &self,
        tenant_id: &str,
        key: SigningKey,
    ) -> StoreResult<TenantSigningKeys> {
        writes::stage_signing_key(self.port(), tenant_id, key).await
    }

    /// Make the non-current key `kid` the signing key. The key it replaces
    /// keeps verifying until it is retired. Activating the current key is a
    /// no-op; an unknown `kid` is `NotFound`.
    pub async fn activate_signing_key(
        &self,
        tenant_id: &str,
        kid: &str,
    ) -> StoreResult<TenantSigningKeys> {
        writes::activate_signing_key(self.port(), tenant_id, kid).await
    }

    /// Stop publishing and accepting the non-current key `kid`. `Conflict` for
    /// the current key, which would leave nothing to sign with; `NotFound` for
    /// an unknown one.
    pub async fn retire_signing_key(
        &self,
        tenant_id: &str,
        kid: &str,
    ) -> StoreResult<TenantSigningKeys> {
        writes::retire_signing_key(self.port(), tenant_id, kid).await
    }

    pub async fn tenant_auth_is_bootstrapped(&self, tenant_id: &str) -> StoreResult<bool> {
        self.gated()?.tenant_auth_is_bootstrapped(tenant_id).await
    }

    pub async fn set_tenant_auth_bootstrapped(
        &self,
        tenant_id: &str,
        bootstrapped: bool,
    ) -> StoreResult<()> {
        writes::set_tenant_auth_bootstrapped(self.port(), tenant_id, bootstrapped).await
    }

    pub async fn ensure_signing_key_current(
        &self,
        tenant_id: &str,
    ) -> StoreResult<TenantSigningKeys> {
        if let Ok(existing) = self.applied()?.get_tenant_signing_keys(tenant_id).await {
            return Ok(existing);
        }
        let candidate = crate::auth::keys::generate_signing_keys()?;
        writes::ensure_signing_keys(self.port(), tenant_id, candidate).await
    }

    pub async fn seed_rbac_policies_and_groupings(
        &self,
        tenant_id: &str,
        policies: Vec<PolicyRule>,
        groupings: Vec<GroupingRule>,
    ) -> StoreResult<()> {
        writes::seed_rbac_policies_and_groupings(self.port(), tenant_id, policies, groupings).await
    }

    /// Perform the whole tenant auth bootstrap — signing keys, issuers, RBAC
    /// seed, and the bootstrapped flag — as one atomic, exactly-once operation.
    ///
    /// Any number of control-plane instances may receive the same bootstrap
    /// request concurrently; exactly one wins and returns the signing keys the
    /// tenant ends up with, and every other caller gets
    /// [`StoreError::Conflict`]. Written as a single store operation because
    /// the pieces are only correct together: a winner decided by a check
    /// outside the transaction can interleave with another instance's writes —
    /// two racing initializes each generating keys leaves one caller holding a
    /// `kid` the other overwrote.
    ///
    /// A failure part-way must leave the tenant *not* bootstrapped, so the
    /// operator can simply retry.
    pub async fn bootstrap_tenant_auth(
        &self,
        tenant_id: &str,
        seed: TenantAuthSeed,
    ) -> StoreResult<TenantSigningKeys> {
        writes::bootstrap_tenant_auth(self.port(), tenant_id, seed).await
    }

    /// Record a freshly minted refresh token.
    ///
    /// The record carries the secret's hash, never the secret.
    pub async fn insert_refresh_token(&self, token: RefreshToken) -> StoreResult<()> {
        writes::insert_refresh_token(self.port(), token).await
    }

    /// Spend a refresh token, if it is live, and say what was found.
    ///
    /// **This is one atomic step, and that is the whole point.** Checking
    /// liveness and marking the token spent as two operations lets two
    /// concurrent refreshes both pass the check, which turns a single-use token
    /// into a reusable one exactly when someone is racing to use a stolen copy.
    ///
    /// It does not verify the secret — the caller does that against the
    /// returned record. A store that compared secrets would need the secret,
    /// and the secret is the one thing that must not travel to the store.
    pub async fn take_refresh_token(
        &self,
        tenant_id: &str,
        token_id: &str,
        now_secs: i64,
    ) -> StoreResult<RefreshTokenTake> {
        writes::take_refresh_token(self.port(), tenant_id, token_id, now_secs).await
    }

    /// A refresh token as stored, without spending it.
    pub async fn peek_refresh_token(
        &self,
        tenant_id: &str,
        token_id: &str,
    ) -> StoreResult<Option<RefreshToken>> {
        // On the leader: a token minted through another member a moment ago
        // may not be applied here yet.
        match self
            .port
            .ask_leader(LeaderRequest::PeekRefreshToken {
                tenant_id: tenant_id.to_string(),
                token_id: token_id.to_string(),
            })
            .await?
        {
            Some(MetaResponse::RefreshToken { token }) => Ok(token),
            Some(_) => Err(unexpected_shape("refresh token")),
            None => {
                self.applied()?
                    .peek_refresh_token(tenant_id, token_id)
                    .await
            }
        }
    }

    /// Spend `token_id` and store `next` in its place, both or neither, so a
    /// failed write cannot leave the chain spent with nothing to replace it.
    /// Answers as [`MetadataStore::take_refresh_token`]; `next` is stored only on
    /// `Taken`.
    pub async fn rotate_refresh_token(
        &self,
        tenant_id: &str,
        token_id: &str,
        now_secs: i64,
        next: RefreshToken,
    ) -> StoreResult<RefreshTokenTake> {
        writes::rotate_refresh_token(self.port(), tenant_id, token_id, now_secs, next).await
    }

    /// Revoke every token in one rotation chain, returning how many were live.
    ///
    /// The response to a replay. One of the two holders is an attacker and the
    /// store cannot tell which, so the chain ends for both.
    pub async fn revoke_refresh_family(
        &self,
        tenant_id: &str,
        family_id: &str,
    ) -> StoreResult<u64> {
        writes::revoke_refresh_family(self.port(), tenant_id, family_id).await
    }

    /// Revoke every refresh token a principal holds in this tenant.
    ///
    /// The operator-facing half: a compromised principal is cut off without
    /// waiting out any token's expiry.
    pub async fn revoke_refresh_tokens_for_principal(
        &self,
        tenant_id: &str,
        principal_id: &str,
    ) -> StoreResult<u64> {
        writes::revoke_refresh_tokens_for_principal(self.port(), tenant_id, principal_id).await
    }

    /// Drop records that expired before `before_secs`.
    ///
    /// Housekeeping, not security: an expired token is already refused. This
    /// stops the table growing without bound, and the record of a replay is
    /// worth keeping until it can no longer be presented.
    pub async fn purge_expired_refresh_tokens(&self, before_secs: i64) -> StoreResult<u64> {
        writes::purge_expired_refresh_tokens(self.port(), before_secs).await
    }

    /// Record that a single-use upstream token from `issuer` was accepted,
    /// until `until` (its `exp` plus the clock skew), or say why not.
    ///
    /// One atomic step, decided where it is applied, for the same reason as
    /// [`MetadataStore::take_refresh_token`]: two concurrent exchanges of one
    /// token must not both find it unused. `now_secs` is the caller's clock
    /// and moves the record's horizon (see [`crate::auth::jti`]).
    /// `issued_at` lets a store that loses its record on restart refuse
    /// tokens that may have been used before it started.
    pub async fn claim_jti(
        &self,
        issuer: &str,
        jti: &str,
        issued_at: i64,
        until: i64,
        now_secs: i64,
    ) -> StoreResult<crate::auth::jti::JtiClaim> {
        if issued_at < self.port.jti_floor() {
            return Ok(crate::auth::jti::JtiClaim::Replayed);
        }
        writes::claim_jti(self.port(), issuer, jti, until, now_secs).await
    }

    /// The whole record of used `jti` values, so an export carries it.
    pub async fn used_jtis(&self) -> StoreResult<crate::auth::jti::UsedJtiState> {
        self.applied()?.used_jtis().await
    }

    /// Revoke every broker token these principals of `tenant_id` were issued
    /// at or before `revoked_at` (seconds since the epoch). Brokers end the
    /// sessions those tokens opened. A principal already revoked later keeps
    /// the later time. `revoked_at` is the caller's, so every Raft member
    /// records the same one.
    pub async fn revoke_principals(
        &self,
        tenant_id: &str,
        principal_ids: Vec<String>,
        revoked_at: i64,
    ) -> StoreResult<()> {
        writes::revoke_principals(self.port(), tenant_id, principal_ids, revoked_at).await
    }

    /// [`MetadataStore::revoke_principals`] for an explicit revocation. It also
    /// records `revoked_at` as the principals' assertion cutoff, so an IdP
    /// token of theirs issued at or before it no longer exchanges. An RBAC
    /// edit's revocation records none: it takes back what Felix minted, not
    /// the IdP identity. Under Raft, below metadata level 53 it records only
    /// the broker-token cutoff, as before.
    pub async fn revoke_principals_explicitly(
        &self,
        tenant_id: &str,
        principal_ids: Vec<String>,
        revoked_at: i64,
    ) -> StoreResult<()> {
        writes::revoke_principals_explicitly(self.port(), tenant_id, principal_ids, revoked_at)
            .await
    }

    /// Both cutoffs of `principal_id` in `tenant_id`, each counting one of
    /// the whole tenant, read together.
    pub async fn principal_cutoffs(
        &self,
        tenant_id: &str,
        principal_id: &str,
    ) -> StoreResult<PrincipalCutoffs> {
        match self
            .port
            .ask_leader(LeaderRequest::RevocationCutoffs {
                tenant_id: tenant_id.to_string(),
                principal_ids: vec![principal_id.to_string()],
                assertions: true,
            })
            .await?
        {
            Some(MetaResponse::RevokedAt {
                cutoffs,
                assertion_cutoffs,
            }) if cutoffs.len() == 1 => Ok(PrincipalCutoffs {
                tokens: cutoffs[0],
                assertions: assertion_cutoffs
                    .and_then(|cutoffs| cutoffs.first().copied().flatten()),
            }),
            Some(_) => Err(unexpected_shape("revocation cutoffs")),
            None => {
                self.applied()?
                    .principal_cutoffs(tenant_id, principal_id)
                    .await
            }
        }
    }

    /// Revocations written at or after `since`, oldest first, at most the
    /// store's change limit. Each principal appears once, at its latest
    /// revocation, so a `since` of 0 is the whole set. A `since` past the end,
    /// as from a store that was replaced, is answered from 0: applying a
    /// revocation twice changes nothing.
    pub async fn principal_revocations(
        &self,
        since: u64,
    ) -> StoreResult<ChangeSet<crate::auth::revocation::PrincipalRevocation>> {
        self.applied()?.principal_revocations(since).await
    }

    /// The latest revocation of `principal_id` in `tenant_id`, counting one
    /// of the whole tenant.
    pub async fn principal_revoked_at(
        &self,
        tenant_id: &str,
        principal_id: &str,
    ) -> StoreResult<Option<i64>> {
        Ok(self
            .principals_revoked_at(tenant_id, &[principal_id.to_string()])
            .await?
            .pop()
            .flatten())
    }

    /// [`MetadataStore::principal_revoked_at`] for each of `principal_ids`, in
    /// order, read together.
    pub async fn principals_revoked_at(
        &self,
        tenant_id: &str,
        principal_ids: &[String],
    ) -> StoreResult<Vec<Option<i64>>> {
        match self
            .port
            .ask_leader(LeaderRequest::RevocationCutoffs {
                tenant_id: tenant_id.to_string(),
                principal_ids: principal_ids.to_vec(),
                assertions: false,
            })
            .await?
        {
            Some(MetaResponse::RevokedAt { cutoffs, .. })
                if cutoffs.len() == principal_ids.len() =>
            {
                Ok(cutoffs)
            }
            Some(_) => Err(unexpected_shape("revocation cutoffs")),
            None => {
                self.applied()?
                    .principals_revoked_at(tenant_id, principal_ids)
                    .await
            }
        }
    }
}

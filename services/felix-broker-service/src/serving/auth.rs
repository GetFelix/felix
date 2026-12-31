//! Broker-side authentication: JWKS caching and Felix token verification.
//!
//! Felix tokens are EdDSA (Ed25519); RSA is never accepted here. JWKS fetched
//! from the control plane carries public key material only, and is treated as
//! untrusted input — key shape and length are checked before use. `kid` guides
//! which key is tried first, but verification still tries all of them, so a
//! rotation in progress does not reject valid tokens.
//!
//! The JWKS cache is a `DashMap`; invalidation is per-tenant and coordinated
//! with refresh. Requests read the cache and a background task renews it, so
//! the control plane is off the request path for every tenant already cached
//! (`docs/auth.md`, "Keeping tenant keys current"). Nothing here logs a token
//! or a key.
//!
//! Construct [`BrokerAuth`] with the control-plane URL and call
//! [`BrokerAuth::authenticate`] to get an [`AuthContext`].

// A constant signing key: anything it signs is forgeable, so it is only
// compiled in when asked for.
#[cfg(feature = "demo")]
pub mod demo;
mod scope;

pub(crate) use scope::Scope;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use dashmap::DashMap;
use felix_authz::{
    Action, AuthzError, AuthzResult, FelixTokenVerifier, Jwks, PermissionMatcher, TenantId,
    TenantKeyCache, TenantKeyStore, TenantVerificationKey,
};
use felix_broker::Broker;
use jsonwebtoken::Algorithm;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use crate::serving::lease::{LeaseTokens, is_lease_token};
use crate::serving::revocation::{Revocable, Revocations, Revoked};

/// Verifies Felix tokens against control-plane JWKS, and lease tokens against
/// the lease key. Cloning shares the verifiers and key store.
#[derive(Clone)]
pub struct BrokerAuth {
    verifier: Arc<FelixTokenVerifier>,
    key_store: Arc<ControlPlaneKeyStore>,
    /// Require a token's subject to match the client certificate, when the
    /// client presented one (`FELIX_TLS_CLIENT_CERT_BIND_SUBJECT`).
    bind_subject: bool,
    /// Checks a forwarded client chain against `FELIX_TLS_CLIENT_CA`, as the
    /// client listeners do in the handshake.
    client_verifier: Option<Arc<dyn rustls::server::danger::ClientCertVerifier>>,
    /// When a client chain ends, against `FELIX_TLS_CLIENT_CA` (empty without
    /// one).
    client_chains: felix_common::tls::ChainExpiry,
    /// Without it this broker neither mints nor accepts lease tokens.
    lease: Option<Arc<LeaseTokens>>,
}

/// The clock skew allowed on a token's `exp`, both when it is accepted and
/// when what it opened is ended.
const TOKEN_LEEWAY_SECS: i64 = 60;

impl BrokerAuth {
    pub fn new(controlplane_url: String) -> Self {
        // The verifier and the JWKS store share one key cache, so a JWKS
        // refresh invalidates the derived decoding keys with it.
        let key_cache = Arc::new(TenantKeyCache::default());
        let key_store = Arc::new(ControlPlaneKeyStore::new(
            controlplane_url,
            key_cache.clone(),
        ));
        let verifier = Arc::new(
            FelixTokenVerifier::new(
                "felix-auth",
                "felix-broker",
                TOKEN_LEEWAY_SECS.unsigned_abs(),
                key_store.clone(),
            )
            .with_cache(key_cache),
        );
        Self {
            verifier,
            key_store,
            bind_subject: false,
            client_verifier: None,
            client_chains: client_chains(None),
            lease: None,
        }
    }

    /// Build from an existing key store, reusing its key cache.
    pub fn with_key_store(key_store: Arc<ControlPlaneKeyStore>) -> Self {
        let key_cache = key_store.key_cache.clone();
        let verifier = Arc::new(
            FelixTokenVerifier::new(
                "felix-auth",
                "felix-broker",
                TOKEN_LEEWAY_SECS.unsigned_abs(),
                key_store.clone(),
            )
            .with_cache(key_cache),
        );
        Self {
            verifier,
            key_store,
            bind_subject: false,
            client_verifier: None,
            client_chains: client_chains(None),
            lease: None,
        }
    }

    /// Require every token presented over a connection with a client
    /// certificate to name that certificate's identity as its subject, or as
    /// its actor (`act`) on a token the control plane minted by delegation.
    pub fn with_subject_binding(mut self, bind_subject: bool) -> Self {
        self.bind_subject = bind_subject;
        self
    }

    /// Verify the client chain a forwarded request carries with this, the
    /// verifier the client listeners use. Without one, a binding broker
    /// refuses every forwarded request.
    pub(crate) fn with_client_verifier(
        mut self,
        verifier: Option<Arc<dyn rustls::server::danger::ClientCertVerifier>>,
    ) -> Self {
        self.client_verifier = verifier;
        self
    }

    /// The roots client chains were verified with, so a chain's end is read
    /// from its validated path. Without them every certificate that could be
    /// an intermediate counts.
    pub(crate) fn with_client_roots(mut self, roots: Option<Arc<rustls::RootCertStore>>) -> Self {
        self.client_chains = client_chains(roots);
        self
    }

    /// When a client chain stops being valid; see [`ChainExpiry::not_after`].
    ///
    /// [`ChainExpiry::not_after`]: felix_common::tls::ChainExpiry::not_after
    pub(crate) fn client_chain_ends(
        &self,
        chain: &[rustls::pki_types::CertificateDer<'_>],
    ) -> Result<Option<i64>, felix_common::tls::UnreadableCertificate> {
        self.client_chains.not_after(chain)
    }

    /// When a connection under `chain` must close; see
    /// [`ChainExpiry::close_at`]. No spread: the credential ends then too.
    ///
    /// [`ChainExpiry::close_at`]: felix_common::tls::ChainExpiry::close_at
    pub(crate) fn client_chain_close_at(
        &self,
        chain: &[rustls::pki_types::CertificateDer<'_>],
    ) -> Option<i64> {
        self.client_chains
            .close_at(chain, std::time::Duration::ZERO)
    }

    /// [`bound_by_certificate`] with the end of `chain`, refusing a chain
    /// whose leaf cannot be read.
    fn bound_by_chain(
        &self,
        context: &mut AuthContext,
        chain: &[rustls::pki_types::CertificateDer<'_>],
    ) -> Result<()> {
        context.revocable = self.ending_with_chain(context.revocable.clone(), chain)?;
        Ok(())
    }

    /// `revocable`, ending by the end of `chain` too. Refuses a chain that has
    /// already ended or whose leaf cannot be read.
    fn ending_with_chain(
        &self,
        revocable: Revocable,
        chain: &[rustls::pki_types::CertificateDer<'_>],
    ) -> Result<Revocable> {
        match self.client_chain_ends(chain) {
            Ok(Some(not_after)) => ending_with_certificate(revocable, not_after),
            Ok(None) => Ok(revocable),
            Err(_) => Err(anyhow::Error::new(CredentialRefused(
                "token refused: the client certificate does not parse".to_string(),
            ))),
        }
    }

    /// What ends a connection that holds no credential but whose client
    /// presented `chain`: the chain's end, exactly as it bounds a token.
    /// Refuses the chain as [`Self::authenticate_peer`] would.
    pub(crate) fn chain_only(
        &self,
        tenant_id: &str,
        chain: &[rustls::pki_types::CertificateDer<'_>],
    ) -> Result<Revocable> {
        // No principal, so nothing can revoke it: its own empty revocations
        // never move, and only the chain's end ends it.
        let unrevocable = Revocable::new(
            Arc::new(Revocations::default()),
            tenant_id.to_string(),
            String::new(),
            None,
            0,
        );
        self.ending_with_chain(unrevocable, chain)
    }

    /// Mint and accept lease tokens with these keys.
    pub fn with_lease_tokens(mut self, lease: Option<Arc<LeaseTokens>>) -> Self {
        self.lease = lease;
        self
    }

    /// The lease keys, when this broker has them.
    pub(crate) fn lease_tokens(&self) -> Option<&Arc<LeaseTokens>> {
        self.lease.as_ref()
    }

    /// [`Self::authenticate`] for a client on a connection that may carry a
    /// certificate, checking the token's subject against it when this broker
    /// binds the two.
    pub async fn authenticate_peer(
        &self,
        tenant_id: &str,
        token: &str,
        peer_certs: Option<&[rustls::pki_types::CertificateDer<'_>]>,
    ) -> Result<AuthContext> {
        let mut context = self.authenticate(tenant_id, token).await?;
        if let Some(chain) = peer_certs {
            self.bound_by_chain(&mut context, chain)?;
        }
        if self.bind_subject {
            felix_common::tls::check_subject_binding(
                peer_certs,
                &context.subject,
                context.actor.as_deref(),
            )
            .map_err(|reason| {
                anyhow::Error::new(CredentialRefused(format!("token refused: {reason}")))
            })?;
        }
        // Kept whatever this broker binds: the owner of a shard this client
        // reaches through a forward may bind, and checks the chain itself.
        context.client_chain = peer_certs.filter(|certs| !certs.is_empty()).map(|certs| {
            certs
                .iter()
                .map(|cert| bytes::Bytes::copy_from_slice(cert))
                .collect()
        });
        Ok(context)
    }

    /// [`Self::authenticate`] for a client behind a forward, with the
    /// certificate chain the forwarding broker says the client presented.
    ///
    /// Verified token claims are reused from a bounded per-tenant cache keyed
    /// by `(tenant_id, token)` so repeated forwarded publishes skip Ed25519
    /// verification and permission-matcher parsing. Reuse is sound because a
    /// hit is only returned while the token has not ended (`has_ended()`), is
    /// not revoked (`is_revoked()`), its tenant is still present in the seeded
    /// catalog, and its live non-stale JWKS generation (or active
    /// `LeaseTokens` instance) is unchanged. The forwarded certificate chain's
    /// expiry and subject binding are checked afresh on every call.
    ///
    /// When this broker binds subjects, the chain must verify against its own
    /// client CA, now, exactly as its listeners would verify it in a
    /// handshake, and then bind the token as [`Self::authenticate_peer`] does.
    /// No chain is refused, even for a client that logged in without a
    /// certificate (plain MQTT): a forwarder saying the client had none is
    /// what a compromised one would say. When it does not bind, the chain is
    /// ignored.
    pub(crate) async fn authenticate_forwarded(
        &self,
        tenant_id: &str,
        token: &str,
        client_chain: Option<&[bytes::Bytes]>,
    ) -> Result<AuthContext> {
        let mut context = self.authenticate_cached(tenant_id, token).await?;
        // Only ever shortens what the token opens, so it is safe to apply
        // before the chain is verified, or when it is not verified at all.
        if let Some(chain) = client_chain {
            let chain: Vec<_> = chain
                .iter()
                .map(|cert| rustls::pki_types::CertificateDer::from(cert.as_ref()))
                .collect();
            match self.client_chain_ends(&chain) {
                Ok(Some(not_after)) => bound_by_certificate(&mut context, not_after)?,
                Ok(None) => {}
                // A binding broker trusts the chain, so it must know when it
                // ends. Otherwise the chain is ignored.
                Err(_) if self.bind_subject => {
                    return Err(anyhow::Error::new(CredentialRefused(
                        "token refused: the forwarded client certificate does not parse"
                            .to_string(),
                    )));
                }
                Err(_) => {}
            }
        }
        if !self.bind_subject {
            return Ok(context);
        }
        let refused = |reason: &str| {
            anyhow::Error::new(CredentialRefused(format!("token refused: {reason}")))
        };
        let Some((leaf, intermediates)) = client_chain.and_then(<[bytes::Bytes]>::split_first)
        else {
            return Err(refused(
                "this broker binds tokens to client certificates and the forwarding broker sent \
                 no client certificate",
            ));
        };
        let verifier = self.client_verifier.as_ref().ok_or_else(|| {
            refused("this broker binds tokens to client certificates but has no client CA")
        })?;
        let leaf = rustls::pki_types::CertificateDer::from(leaf.as_ref());
        let intermediates: Vec<_> = intermediates
            .iter()
            .map(|cert| rustls::pki_types::CertificateDer::from(cert.as_ref()))
            .collect();
        verifier
            .verify_client_cert(&leaf, &intermediates, rustls::pki_types::UnixTime::now())
            .map_err(|err| refused(&format!("the forwarded client certificate: {err}")))?;
        felix_common::tls::check_subject_binding(
            Some(std::slice::from_ref(&leaf)),
            &context.subject,
            context.actor.as_deref(),
        )
        .map_err(|reason| refused(&reason))?;
        Ok(context)
    }

    /// Verify a token for a tenant and return an [`AuthContext`] with a
    /// precomputed permission matcher.
    ///
    /// Verifies against the cached JWKS without asking the control plane. It
    /// fetches only for a tenant with no usable keys cached, and once (paced)
    /// for a token whose `kid` the cached set does not have.
    ///
    /// # Errors
    /// JWKS fetch failures (control plane unreachable) and token verification
    /// failures, and [`Revoked`] for a token issued before its principal was
    /// revoked.
    pub async fn authenticate(&self, tenant_id: &str, token: &str) -> Result<AuthContext> {
        let tenant = TenantId::new(tenant_id);
        // The lease keys and the control plane's are disjoint, so a token
        // whose kid points at the wrong set only fails.
        let lease_token = is_lease_token(token);
        let claims = if lease_token {
            // The JWKS path checks this before any lookup; the lease path
            // must too, since the tenant id is the client's.
            check_tenant_id(tenant_id)?;
            let lease = self.lease.as_ref().ok_or_else(|| {
                AuthzError::Key("this broker does not accept lease tokens".to_string())
            })?;
            lease.verify(&tenant, token)?
        } else {
            self.key_store.ensure_cached(tenant_id).await?;
            match self.verifier.verify(&tenant, token) {
                Ok(claims) => claims,
                // A kid the cached set lacks is how a newly staged key first
                // shows up, so it is worth one fetch before refusing.
                Err(err) => {
                    if !self.key_store.refetch_for_kid(&tenant, token).await {
                        return Err(err.into());
                    }
                    self.verifier.verify(&tenant, token)?
                }
            }
        };
        let matcher = PermissionMatcher::from_strings(&claims.perms)?;
        let actor = claims.act.map(|actor| actor.sub);
        let mut revocable = Revocable::new(
            Arc::clone(&self.key_store.revocations),
            tenant_id.to_string(),
            claims.sub.clone(),
            actor.clone(),
            claims.iat,
        );
        // Everything the token opens ends at its `exp`, with the same leeway
        // it was accepted under, so no stream outlives its credential.
        let leeway = if lease_token {
            crate::serving::lease::LEEWAY_SECS
        } else {
            TOKEN_LEEWAY_SECS
        };
        revocable = revocable.ending_at(claims.exp.saturating_add(leeway));
        if revocable.is_revoked() {
            return Err(anyhow::Error::new(Revoked));
        }
        Ok(AuthContext {
            scope: Scope::new(tenant_id.to_string(), matcher),
            token: Arc::from(token),
            publisher: publisher_of(&claims.sub),
            subject: claims.sub,
            actor,
            issued_at: claims.iat,
            expires_at: claims.exp,
            lease_token,
            revocable,
            client_chain: None,
        })
    }

    /// [`Self::authenticate`] reusing cached verified claims while expiry,
    /// revocation, tenant catalog presence, and the verifying key source are
    /// unchanged.
    async fn authenticate_cached(&self, tenant_id: &str, token: &str) -> Result<AuthContext> {
        if let Some((context, origin)) = self.key_store.verified_tokens.get(tenant_id, token) {
            let origin_valid = match origin {
                TokenOrigin::Jwks { generation } => {
                    !self.key_store.drop_if_removed(tenant_id).await
                        && self.key_store.live_jwks_generation(tenant_id) == Some(generation)
                }
                TokenOrigin::Lease(weak) => self
                    .lease
                    .as_ref()
                    .is_some_and(|current| weak.ptr_eq(&Arc::downgrade(current))),
            };
            if origin_valid && !context.revocable.has_ended() {
                if context.revocable.is_revoked() {
                    self.key_store.verified_tokens.remove(tenant_id, token);
                    return Err(anyhow::Error::new(Revoked));
                }
                #[cfg(test)]
                self.key_store
                    .verified_tokens
                    .hits
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(context);
            }
            self.key_store.verified_tokens.remove(tenant_id, token);
        }
        let context = self.authenticate(tenant_id, token).await?;
        let origin = if context.lease_token {
            self.lease
                .as_ref()
                .map(|lease| TokenOrigin::Lease(Arc::downgrade(lease)))
        } else {
            self.key_store
                .live_jwks_generation(tenant_id)
                .map(|generation| TokenOrigin::Jwks { generation })
        };
        if let Some(origin) = origin {
            self.key_store.verified_tokens.insert(
                tenant_id,
                Arc::clone(&context.token),
                CachedToken {
                    context: context.clone(),
                    origin,
                },
            );
        }
        Ok(context)
    }
}

/// End what `context` opens by the client certificate's `notAfter` too, and
/// refuse it if that has passed: the handshake checked the certificate once,
/// but a long-lived connection can open a stream after it expired.
fn bound_by_certificate(context: &mut AuthContext, not_after: i64) -> Result<()> {
    context.revocable = ending_with_certificate(context.revocable.clone(), not_after)?;
    Ok(())
}

fn ending_with_certificate(revocable: Revocable, not_after: i64) -> Result<Revocable> {
    let revocable = revocable.ending_at(not_after);
    if revocable.has_ended() {
        return Err(anyhow::Error::new(CredentialRefused(
            "token refused: the client certificate has expired".to_string(),
        )));
    }
    Ok(revocable)
}

fn client_chains(roots: Option<Arc<rustls::RootCertStore>>) -> felix_common::tls::ChainExpiry {
    felix_common::tls::ChainExpiry::new(
        roots.unwrap_or_else(|| Arc::new(rustls::RootCertStore::empty())),
        &crate::serving::tls::provider(),
        felix_common::tls::Presenter::Client,
    )
}

/// Tenant scope plus the permission matcher from a verified token.
///
/// The tenant and matcher are behind [`Self::tenant_id`] and
/// [`Self::matcher`], so a context cannot be given a narrower matcher while
/// keeping the publish grants its old one allowed:
///
/// ```compile_fail
/// use felix_broker_service::serving::auth::AuthContext;
/// fn narrow(ctx: AuthContext, matcher: felix_authz::PermissionMatcher) -> AuthContext {
///     AuthContext { matcher, ..ctx }
/// }
/// ```
#[derive(Clone)]
pub struct AuthContext {
    /// The tenant and grants, read through [`Self::tenant_id`] and
    /// [`Self::matcher`]; private to [`Scope`] so the publish grants it
    /// remembers always belong to its matcher.
    pub(crate) scope: Scope,
    /// The token itself, kept so a request this broker forwards carries it
    /// and the owner can verify it again. Never logged.
    pub token: Arc<str>,
    /// The principal the token was issued to (`sub`).
    pub subject: String,
    /// Who may present the token for `subject` (`act.sub`), when the control
    /// plane minted it by delegation. Only subject binding reads it.
    pub actor: Option<String>,
    /// `subject` as it is recorded on what this connection publishes. `None`
    /// when it is too long to record.
    pub publisher: Option<bytes::Bytes>,
    /// The token's `iat` and `exp`, which bound a lease token minted from it.
    pub issued_at: i64,
    pub expires_at: i64,
    /// A lease token, whose sessions end at its `exp`.
    pub lease_token: bool,
    /// What ends this session when its principal is revoked.
    pub revocable: Revocable,
    /// The certificate chain the client presented, leaf first, so a request
    /// this broker forwards carries it for the owner to check.
    pub client_chain: Option<Arc<[bytes::Bytes]>>,
}

impl AuthContext {
    pub fn tenant_id(&self) -> &str {
        self.scope.tenant_id()
    }

    pub fn matcher(&self) -> &PermissionMatcher {
        self.scope.matcher()
    }

    /// [`Scope::allows_stream`].
    pub(crate) fn allows_stream(&self, action: Action, namespace: &str, stream: &str) -> bool {
        self.scope.allows_stream(action, namespace, stream)
    }

    /// This connection as a publisher.
    pub(crate) fn publishing_as(&self) -> crate::serving::quic::handlers::publish::PublishAs {
        crate::serving::quic::handlers::publish::PublishAs {
            credential: self.forward_credential(),
            publisher: self.publisher.clone(),
        }
    }

    /// What a request this broker forwards carries for the owner to check.
    pub(crate) fn forward_credential(&self) -> crate::serving::forward::ForwardCredential {
        crate::serving::forward::ForwardCredential {
            token: self.token.clone(),
            client_chain: self.client_chain.clone(),
        }
    }
}

/// A subject as a record's publisher: what is recorded is a principal id,
/// bounded, never the token. A longer subject is not recorded rather than
/// cut, since a shortened one could name a different principal.
fn publisher_of(subject: &str) -> Option<bytes::Bytes> {
    if subject.len() > felix_wire::binary::MAX_PUBLISHER_BYTES {
        tracing::warn!(
            len = subject.len(),
            "token subject too long to record as a publisher"
        );
        return None;
    }
    Some(bytes::Bytes::copy_from_slice(subject.as_bytes()))
}

/// How long one JWKS fetch may take, waiting for a fetch slot included.
const JWKS_FETCH_TIMEOUT: Duration = Duration::from_secs(5);
const JWKS_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a failed fetch is remembered. Short, so a tenant created a moment
/// after a failed auth is not locked out for long.
const JWKS_MISS_TTL: Duration = Duration::from_secs(5);
/// Remembered failures, bounded because the tenant ids are the client's.
const JWKS_MISS_CACHE_MAX: usize = 4096;
/// JWKS requests in flight at once, across every tenant.
const JWKS_FETCH_CONCURRENCY: usize = 8;
/// Background renewals in flight at once. Below [`JWKS_FETCH_CONCURRENCY`],
/// so a request for a tenant this broker has not seen always finds a slot.
const JWKS_RENEW_CONCURRENCY: usize = 4;
/// How long after a successful fetch the renewer fetches a tenant's JWKS
/// again. While the control plane answers, a retired key stops verifying
/// within about this long.
const JWKS_RENEW_EVERY: Duration = Duration::from_secs(10 * 60);
/// How long cached keys keep verifying with no successful fetch. This bounds
/// how long a control-plane outage can keep a retired key working; past it,
/// the tenant's tokens are refused until the control plane answers again.
const JWKS_MAX_STALENESS: Duration = Duration::from_secs(24 * 60 * 60);
/// How often the renewer looks for tenants that are due.
const JWKS_RENEW_TICK: Duration = Duration::from_secs(15);
/// The wait before retrying a failed renewal, doubling up to the cap.
const JWKS_RETRY_MIN: Duration = Duration::from_secs(15);
const JWKS_RETRY_MAX: Duration = Duration::from_secs(5 * 60);
/// The shortest gap between a tenant's fetches that an unknown `kid` may
/// cause, so tokens with made-up kids cannot drive requests.
const JWKS_KID_REFETCH_GAP: Duration = Duration::from_secs(10);
/// Unknown-kid fetches across all tenants: a burst of this many, then one per
/// [`JWKS_KID_REFETCH_EVERY`]. Without it, a client naming every tenant in
/// turn could cause one fetch per tenant every [`JWKS_KID_REFETCH_GAP`].
const JWKS_KID_REFETCH_BURST: u32 = 5;
const JWKS_KID_REFETCH_EVERY: Duration = Duration::from_secs(1);
/// Unknown-kid fetches in flight at once. With [`JWKS_RENEW_CONCURRENCY`]
/// this leaves two fetch slots for tenants this broker has not seen.
const JWKS_KID_REFETCH_CONCURRENCY: usize = 2;
/// How often a run of failed renewals is warned about again.
const JWKS_WARN_EVERY: Duration = Duration::from_secs(60);
/// Renewals that failed, for any reason.
const RENEW_ERRORS_TOTAL: &str = "felix_jwks_renew_errors_total";
/// Seconds since the oldest cached JWKS was fetched.
const OLDEST_AGE_GAUGE: &str = "felix_jwks_oldest_age_seconds";
/// Longer tenant ids are refused without a lookup.
const TENANT_ID_MAX_BYTES: usize = 256;
/// Maximum verified tokens cached across all tenants for forwarded requests.
const VERIFIED_TOKEN_CACHE_MAX: usize = 4096;

/// Source of trust that authorized a cached token entry.
#[derive(Clone)]
enum TokenOrigin {
    Jwks { generation: u64 },
    Lease(Weak<LeaseTokens>),
}

struct CachedToken {
    context: AuthContext,
    origin: TokenOrigin,
}

#[derive(Default)]
struct VerifiedTokens {
    by_tenant: HashMap<String, HashMap<Arc<str>, CachedToken>>,
    total: usize,
}

/// Bounded per-tenant cache of verified [`AuthContext`] values for forwarded
/// requests. Uses an `RwLock` so hits take one shared lock with zero
/// allocations and tenant invalidation keeps `total` exact without races.
#[derive(Default)]
struct VerifiedTokenCache {
    inner: parking_lot::RwLock<VerifiedTokens>,
    #[cfg(test)]
    hits: AtomicU64,
}

impl VerifiedTokenCache {
    fn get(&self, tenant_id: &str, token: &str) -> Option<(AuthContext, TokenOrigin)> {
        let guard = self.inner.read();
        let entry = guard.by_tenant.get(tenant_id)?.get(token)?;
        Some((entry.context.clone(), entry.origin.clone()))
    }

    fn insert(&self, tenant_id: &str, token: Arc<str>, entry: CachedToken) {
        let mut guard = self.inner.write();
        if guard.total >= VERIFIED_TOKEN_CACHE_MAX {
            let mut kept = 0usize;
            guard.by_tenant.retain(|_, tokens| {
                tokens.retain(|_, cached| !cached.context.revocable.has_ended());
                kept += tokens.len();
                !tokens.is_empty()
            });
            guard.total = kept;
            if guard.total >= VERIFIED_TOKEN_CACHE_MAX {
                let already_present = guard
                    .by_tenant
                    .get(tenant_id)
                    .is_some_and(|tokens| tokens.contains_key(&token));
                if !already_present {
                    return;
                }
            }
        }
        let replaced = match guard.by_tenant.get_mut(tenant_id) {
            Some(tokens) => tokens.insert(token, entry),
            None => {
                let mut tokens = HashMap::new();
                let prev = tokens.insert(token, entry);
                guard.by_tenant.insert(tenant_id.to_string(), tokens);
                prev
            }
        };
        if replaced.is_none() {
            guard.total += 1;
        }
    }

    fn remove(&self, tenant_id: &str, token: &str) {
        let mut guard = self.inner.write();
        let (removed, empty) = match guard.by_tenant.get_mut(tenant_id) {
            Some(tokens) => (tokens.remove(token).is_some(), tokens.is_empty()),
            None => (false, false),
        };
        if removed {
            guard.total = guard.total.saturating_sub(1);
        }
        if empty {
            guard.by_tenant.remove(tenant_id);
        }
    }

    fn invalidate_tenant(&self, tenant_id: &str) {
        let mut guard = self.inner.write();
        if let Some(tokens) = guard.by_tenant.remove(tenant_id) {
            guard.total = guard.total.saturating_sub(tokens.len());
        }
    }
}

/// The tenants this broker has learned from the control plane.
///
/// Consulted before a JWKS fetch, so an `Auth` naming a tenant the control
/// plane never told us about costs no request. Until the first catalog sync
/// lands, `seeded` is not cancelled and every tenant is let through to the
/// fetch, as before.
#[derive(Clone)]
pub struct TenantCatalog {
    broker: Arc<Broker>,
    seeded: CancellationToken,
}

impl TenantCatalog {
    /// `seeded` must be cancelled once the catalog has been applied.
    pub fn new(broker: Arc<Broker>, seeded: CancellationToken) -> Self {
        Self { broker, seeded }
    }

    async fn rules_out(&self, tenant_id: &str) -> bool {
        self.seeded.is_cancelled() && !self.broker.tenant_exists(tenant_id).await
    }
}

/// Fetches and caches per-tenant JWKS from the control plane, and exposes the
/// verification keys to `felix_authz`. Holds public keys only.
///
/// Requests verify against the cache and do not wait on the control plane.
/// [`Self::renew_until`] fetches each cached tenant's keys again in the
/// background, and a failed renewal leaves the cached keys in use until
/// [`JWKS_MAX_STALENESS`] after the last successful fetch.
///
/// The tenant id comes from an unauthenticated `Auth`, so a fetch is guarded:
/// the local catalog is asked first, concurrent misses for one tenant share a
/// single request, failures are remembered for [`JWKS_MISS_TTL`], and at most
/// [`JWKS_FETCH_CONCURRENCY`] requests run at once, each with a timeout.
#[derive(Clone)]
pub struct ControlPlaneKeyStore {
    base_url: String,
    client: reqwest::Client,
    cache: Arc<DashMap<String, CachedJwks>>,
    misses: Arc<DashMap<String, Instant>>,
    inflight: Arc<DashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    fetches: Arc<Semaphore>,
    kid_fetches: Arc<Semaphore>,
    kid_budget: Arc<parking_lot::Mutex<KidBudget>>,
    renew_every: Duration,
    renew_tick: Duration,
    max_staleness: Duration,
    key_cache: Arc<TenantKeyCache>,
    next_generation: Arc<AtomicU64>,
    verified_tokens: Arc<VerifiedTokenCache>,
    catalog: Option<TenantCatalog>,
    revocations: Arc<Revocations>,
}

/// A token bucket for unknown-kid fetches, shared by every tenant.
struct KidBudget {
    tokens: u32,
    refilled_at: Instant,
}

impl KidBudget {
    fn take(&mut self) -> bool {
        let earned =
            self.refilled_at.elapsed().as_millis() / JWKS_KID_REFETCH_EVERY.as_millis().max(1);
        if earned > 0 {
            let earned = u32::try_from(earned).unwrap_or(u32::MAX);
            self.tokens = self
                .tokens
                .saturating_add(earned)
                .min(JWKS_KID_REFETCH_BURST);
            self.refilled_at = Instant::now();
        }
        if self.tokens == 0 {
            return false;
        }
        self.tokens -= 1;
        true
    }
}

/// What one renewal did.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Renewal {
    Renewed,
    Failed,
    /// Not due by the time it held the tenant's flight.
    Skipped,
}

#[derive(Clone)]
struct CachedJwks {
    jwks: Jwks,
    /// Bumped whenever `jwks` changes, so unchanged renewals preserve cached
    /// verified tokens while rotations invalidate them immediately.
    generation: u64,
    /// When the control plane last answered with it.
    fetched_at: Instant,
    /// Past this the keys are not used: [`JWKS_MAX_STALENESS`] after
    /// `fetched_at`.
    expires_at: Instant,
    /// When the renewer fetches it next.
    renew_at: Instant,
    /// The last fetch tried, answered or not. Paces unknown-kid fetches.
    attempted_at: Instant,
    /// Renewals that failed in a row.
    failures: u32,
}

impl ControlPlaneKeyStore {
    pub fn new(base_url: String, key_cache: Arc<TenantKeyCache>) -> Self {
        let client = crate::cluster::controlplane_http::builder()
            .timeout(JWKS_FETCH_TIMEOUT)
            .connect_timeout(JWKS_CONNECT_TIMEOUT)
            .build()
            .expect("build jwks http client");
        Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            client,
            cache: Arc::new(DashMap::new()),
            misses: Arc::new(DashMap::new()),
            inflight: Arc::new(DashMap::new()),
            fetches: Arc::new(Semaphore::new(JWKS_FETCH_CONCURRENCY)),
            kid_fetches: Arc::new(Semaphore::new(JWKS_KID_REFETCH_CONCURRENCY)),
            kid_budget: Arc::new(parking_lot::Mutex::new(KidBudget {
                tokens: JWKS_KID_REFETCH_BURST,
                refilled_at: Instant::now(),
            })),
            renew_every: JWKS_RENEW_EVERY,
            renew_tick: JWKS_RENEW_TICK,
            max_staleness: JWKS_MAX_STALENESS,
            key_cache,
            next_generation: Arc::new(AtomicU64::new(1)),
            verified_tokens: Arc::new(VerifiedTokenCache::default()),
            catalog: None,
            revocations: Arc::new(Revocations::default()),
        }
    }

    /// The revocations every token verified against this store is checked
    /// against. The control-plane sync fills it.
    pub fn revocations(&self) -> &Arc<Revocations> {
        &self.revocations
    }

    /// Refuse to fetch for tenants `catalog` does not know, once it is seeded.
    pub fn with_tenant_catalog(mut self, catalog: TenantCatalog) -> Self {
        self.catalog = Some(catalog);
        self
    }

    /// Live, non-stale JWKS generation for `tenant_id`, if cached.
    fn live_jwks_generation(&self, tenant_id: &str) -> Option<u64> {
        self.cache
            .get(tenant_id)
            .filter(|entry| entry.expires_at > Instant::now())
            .map(|entry| entry.generation)
    }

    /// Cache JWKS for a tenant, replacing any existing entry. A key set that
    /// differs from the cached one also drops the derived decoding keys and
    /// cached verified tokens, so a rotation takes effect immediately.
    pub fn insert_jwks(&self, tenant_id: &TenantId, jwks: Jwks) {
        let now = Instant::now();
        let expires_at = now + self.max_staleness;
        let renew_at = now + self.renew_every;
        // A renewal usually brings back the same keys. Invalidating then would
        // take the decoding-key cache's write lock and drop verified tokens for
        // nothing.
        let changed = match self.cache.entry(tenant_id.to_string()) {
            dashmap::mapref::entry::Entry::Occupied(mut entry) => {
                let current = entry.get_mut();
                let changed = current.jwks != jwks;
                current.jwks = jwks;
                current.fetched_at = now;
                current.expires_at = expires_at;
                current.renew_at = renew_at;
                current.attempted_at = now;
                current.failures = 0;
                if changed {
                    current.generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
                }
                changed
            }
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                entry.insert(CachedJwks {
                    jwks,
                    generation: self.next_generation.fetch_add(1, Ordering::Relaxed),
                    fetched_at: now,
                    expires_at,
                    renew_at,
                    attempted_at: now,
                    failures: 0,
                });
                true
            }
        };
        self.misses.remove(tenant_id.as_str());
        if changed {
            self.key_cache.invalidate_tenant(tenant_id);
            self.verified_tokens.invalidate_tenant(tenant_id.as_str());
        }
    }

    /// Fetch JWKS from the control plane and cache it.
    ///
    /// # Errors
    /// An implausible tenant id, a timeout, or a network, status or JSON
    /// failure.
    pub async fn refresh(&self, tenant_id: &TenantId) -> Result<Jwks> {
        check_tenant_id(tenant_id.as_str())?;
        let url = self.jwks_url(tenant_id.as_str())?;
        // One deadline for the slot and the request, so a caller holding a
        // stream's pre-auth permit waits at most this long.
        let fetched = match tokio::time::timeout(JWKS_FETCH_TIMEOUT, self.fetch(url)).await {
            Ok(fetched) => fetched,
            Err(_) => Err(anyhow::anyhow!("jwks fetch timed out")),
        };
        match fetched {
            Ok(jwks) => {
                self.insert_jwks(tenant_id, jwks.clone());
                Ok(jwks)
            }
            Err(err) => {
                if let Some(mut entry) = self.cache.get_mut(tenant_id.as_str()) {
                    entry.attempted_at = Instant::now();
                }
                Err(err)
            }
        }
    }

    async fn fetch(&self, url: reqwest::Url) -> Result<Jwks> {
        let _permit = self
            .fetches
            .acquire()
            .await
            .expect("jwks fetch semaphore is never closed");
        // The URL is deliberately not logged: a deployment may embed
        // credentials in the base URL.
        self.client
            .get(url)
            .send()
            .await
            .context("fetch jwks")?
            .error_for_status()
            .context("fetch jwks")?
            .json()
            .await
            .context("decode jwks")
    }

    /// Make sure usable JWKS for `tenant_id` is cached, fetching it if not.
    ///
    /// Keys past their renewal time but within [`JWKS_MAX_STALENESS`] count
    /// as usable: renewing them is the renewer's job, not the request's.
    pub(crate) async fn ensure_cached(&self, tenant_id: &str) -> Result<()> {
        if self.has_keys(tenant_id) {
            return Ok(());
        }
        check_tenant_id(tenant_id)?;
        if self.recent_miss(tenant_id) {
            anyhow::bail!("jwks unavailable for tenant (recent fetch failed)");
        }
        if let Some(catalog) = &self.catalog
            && catalog.rules_out(tenant_id).await
        {
            return Err(anyhow::Error::new(CredentialRefused(
                "unknown tenant".to_string(),
            )));
        }
        // One request per tenant however many streams ask at once: the
        // others wait here and find the answer in a cache.
        let tenant = TenantId::new(tenant_id);
        let flight = self.join_flight(tenant_id);
        let result = {
            let _guard = flight.lock().await;
            if self.has_keys(tenant_id) {
                Ok(())
            } else if self.recent_miss(tenant_id) {
                Err(anyhow::anyhow!(
                    "jwks unavailable for tenant (recent fetch failed)"
                ))
            } else {
                let fetched = self.refresh(&tenant).await.map(|_| ());
                if fetched.is_err() {
                    self.remember_miss(tenant_id);
                }
                fetched
            }
        };
        self.leave_flight(tenant_id, &flight);
        result
    }

    /// Fetch a tenant's JWKS again because `token` names a `kid` the cached
    /// set lacks, and say whether the set now has it.
    ///
    /// Concurrent callers share one fetch. A tenant is fetched this way at
    /// most once per [`JWKS_KID_REFETCH_GAP`], and all tenants together within
    /// a small broker-wide budget. A failed fetch keeps the cached keys.
    pub(crate) async fn refetch_for_kid(&self, tenant: &TenantId, token: &str) -> bool {
        let Some(kid) = jsonwebtoken::decode_header(token)
            .ok()
            .and_then(|header| header.kid)
        else {
            return false;
        };
        // Another request's fetch may have brought it since this one
        // verified. When the kid was known all along, the retry fails the
        // same way, which costs one more signature check on a bad token.
        if self.knows_kid(tenant.as_str(), &kid) {
            return true;
        }
        if !self.kid_refetch_due(tenant.as_str(), &kid) {
            return false;
        }
        let flight = self.join_flight(tenant.as_str());
        let found = {
            let _guard = flight.lock().await;
            // A fetch that finished while this one waited may have brought it.
            if self.knows_kid(tenant.as_str(), &kid) {
                true
            } else if !self.kid_refetch_due(tenant.as_str(), &kid) {
                false
            } else if let Ok(_slot) = self.kid_fetches.try_acquire()
                && self.take_kid_budget()
            {
                match self.refresh(tenant).await {
                    Ok(jwks) => jwks.keys.iter().any(|key| key.kid == kid),
                    Err(err) => {
                        tracing::debug!(error = %err, "jwks fetch for an unknown kid failed");
                        false
                    }
                }
            } else {
                false
            }
        };
        self.leave_flight(tenant.as_str(), &flight);
        found
    }

    /// Fetch JWKS for every tenant in `tenants` that is not cached yet,
    /// giving up after `budget`. A failure is logged, not returned.
    ///
    /// Keys fetched only on demand leave a broker unable to verify any token
    /// of a tenant it has not served yet while the control plane is down,
    /// and that includes the credential on a write a peer forwards to it.
    pub(crate) async fn warm(&self, tenants: Vec<String>, budget: Duration) {
        use futures::StreamExt;
        let fetches = futures::stream::iter(tenants).for_each_concurrent(
            JWKS_FETCH_CONCURRENCY,
            |tenant_id| async move {
                if let Err(err) = self.ensure_cached(&tenant_id).await {
                    tracing::warn!(tenant_id, error = %err, "could not fetch a tenant's jwks ahead of use");
                }
            },
        );
        if tokio::time::timeout(budget, fetches).await.is_err() {
            tracing::warn!(?budget, "gave up fetching tenant jwks ahead of use");
        }
    }

    /// Renew cached JWKS in the background until `shutdown`: each tenant
    /// [`JWKS_RENEW_EVERY`] after its last fetch, and sooner again after a
    /// failure, with backoff.
    pub(crate) async fn renew_until(self: Arc<Self>, shutdown: CancellationToken) {
        let mut warned_at: Option<Instant> = None;
        loop {
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = tokio::time::sleep(self.renew_tick) => {}
            }
            let (renewed, failed, oldest) = self.renew_due().await;
            if failed == 0 {
                // A pass where every failing tenant was still backing off
                // says nothing about whether the outage is over.
                if renewed > 0 {
                    warned_at = None;
                }
                continue;
            }
            let now = Instant::now();
            if warned_at.is_none_or(|at| now.duration_since(at) >= JWKS_WARN_EVERY) {
                warned_at = Some(now);
                tracing::warn!(
                    failed,
                    oldest_secs = oldest.as_secs(),
                    max_staleness_secs = self.max_staleness.as_secs(),
                    "could not renew tenant jwks; verifying with the cached keys until they \
                     reach the maximum staleness"
                );
            }
        }
    }

    /// One pass of the renewer: drop the keys of tenants the catalog no
    /// longer has, then fetch every tenant that is due. Returns how many
    /// renewals succeeded and failed, and the age of the oldest cached set
    /// before the pass.
    async fn renew_due(&self) -> (usize, usize, Duration) {
        use futures::StreamExt;
        let now = Instant::now();
        let mut oldest = Duration::ZERO;
        let cached: Vec<(String, bool)> = self
            .cache
            .iter()
            .map(|entry| {
                oldest = oldest.max(now.saturating_duration_since(entry.fetched_at));
                (entry.key().clone(), entry.renew_at <= now)
            })
            .collect();
        metrics::gauge!(OLDEST_AGE_GAUGE).set(oldest.as_secs_f64());
        let mut due = Vec::new();
        for (tenant_id, is_due) in cached {
            if !self.drop_if_removed(&tenant_id).await && is_due {
                due.push(tenant_id);
            }
        }
        let renewed = std::sync::atomic::AtomicUsize::new(0);
        let failed = std::sync::atomic::AtomicUsize::new(0);
        futures::stream::iter(due)
            .for_each_concurrent(JWKS_RENEW_CONCURRENCY, |tenant_id| {
                let (renewed, failed) = (&renewed, &failed);
                async move {
                    let counter = match self.renew(&tenant_id).await {
                        Renewal::Renewed => renewed,
                        Renewal::Failed => failed,
                        Renewal::Skipped => return,
                    };
                    counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            })
            .await;
        (renewed.into_inner(), failed.into_inner(), oldest)
    }

    /// Drop a tenant's keys once the seeded catalog no longer has it, which
    /// stops its tokens verifying here. `true` when it did.
    async fn drop_if_removed(&self, tenant_id: &str) -> bool {
        let Some(catalog) = &self.catalog else {
            return false;
        };
        if !catalog.rules_out(tenant_id).await {
            return false;
        }
        // Under the flight, so a fetch already under way cannot put the keys
        // back after they are dropped.
        let flight = self.join_flight(tenant_id);
        {
            let _guard = flight.lock().await;
            self.cache.remove(tenant_id);
            self.key_cache.invalidate_tenant(&TenantId::new(tenant_id));
            self.verified_tokens.invalidate_tenant(tenant_id);
        }
        self.leave_flight(tenant_id, &flight);
        true
    }

    async fn renew(&self, tenant_id: &str) -> Renewal {
        let flight = self.join_flight(tenant_id);
        let renewal = {
            let _guard = flight.lock().await;
            // A request's fetch may have renewed it while this waited.
            let due = self
                .cache
                .get(tenant_id)
                .is_some_and(|entry| entry.renew_at <= Instant::now());
            if !due {
                Renewal::Skipped
            } else if let Err(err) = self.refresh(&TenantId::new(tenant_id)).await {
                metrics::counter!(RENEW_ERRORS_TOTAL).increment(1);
                tracing::debug!(tenant_id, error = %err, "jwks renewal failed");
                self.back_off(tenant_id);
                // Keys past the maximum staleness send requests to fetch
                // inline. Remembering the failure spares them a second wait.
                if !self.has_keys(tenant_id) {
                    self.remember_miss(tenant_id);
                }
                Renewal::Failed
            } else {
                Renewal::Renewed
            }
        };
        self.leave_flight(tenant_id, &flight);
        renewal
    }

    fn take_kid_budget(&self) -> bool {
        self.kid_budget.lock().take()
    }

    fn back_off(&self, tenant_id: &str) {
        if let Some(mut entry) = self.cache.get_mut(tenant_id) {
            entry.failures = entry.failures.saturating_add(1);
            let doublings = entry.failures.min(6) - 1;
            let wait = JWKS_RETRY_MIN
                .saturating_mul(1 << doublings)
                .min(JWKS_RETRY_MAX);
            entry.renew_at = Instant::now() + wait;
        }
    }

    fn join_flight(&self, tenant_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(&self.inflight.entry(tenant_id.to_string()).or_default())
    }

    fn leave_flight(&self, tenant_id: &str, flight: &Arc<tokio::sync::Mutex<()>>) {
        self.inflight
            .remove_if(tenant_id, |_, current| Arc::ptr_eq(current, flight));
    }

    fn jwks_url(&self, tenant_id: &str) -> Result<reqwest::Url> {
        let mut url = reqwest::Url::parse(&self.base_url).context("parse control-plane url")?;
        // Pushed as a path segment, so the tenant id is percent-encoded and a
        // `/`, `?` or `#` in it cannot reach another route.
        url.path_segments_mut()
            .map_err(|()| anyhow::anyhow!("control-plane url cannot take a path"))?
            .pop_if_empty()
            .extend(["v1", "tenants", tenant_id, ".well-known", "jwks.json"]);
        Ok(url)
    }

    fn recent_miss(&self, tenant_id: &str) -> bool {
        self.misses
            .get(tenant_id)
            .is_some_and(|expires_at| *expires_at > Instant::now())
    }

    fn remember_miss(&self, tenant_id: &str) {
        if self.misses.len() >= JWKS_MISS_CACHE_MAX {
            let now = Instant::now();
            self.misses.retain(|_, expires_at| *expires_at > now);
            // Still full of live entries: skip it. The other guards still
            // hold, and the map stays bounded.
            if self.misses.len() >= JWKS_MISS_CACHE_MAX {
                return;
            }
        }
        self.misses
            .insert(tenant_id.to_string(), Instant::now() + JWKS_MISS_TTL);
    }

    fn has_keys(&self, tenant_id: &str) -> bool {
        self.cache
            .get(tenant_id)
            .is_some_and(|entry| entry.expires_at > Instant::now())
    }

    fn knows_kid(&self, tenant_id: &str, kid: &str) -> bool {
        self.cache.get(tenant_id).is_some_and(|entry| {
            entry.expires_at > Instant::now() && entry.jwks.keys.iter().any(|key| key.kid == kid)
        })
    }

    /// Whether an unknown `kid` may cause a fetch now: the tenant's keys are
    /// cached, lack `kid`, and were not fetched in the last
    /// [`JWKS_KID_REFETCH_GAP`].
    fn kid_refetch_due(&self, tenant_id: &str, kid: &str) -> bool {
        self.cache.get(tenant_id).is_some_and(|entry| {
            entry.attempted_at.elapsed() >= JWKS_KID_REFETCH_GAP
                && !entry.jwks.keys.iter().any(|key| key.kid == kid)
        })
    }

    fn cached_jwks(&self, tenant_id: &TenantId) -> Option<Jwks> {
        self.cache.get(tenant_id.as_str()).and_then(|entry| {
            if entry.expires_at > Instant::now() {
                Some(entry.jwks.clone())
            } else {
                None
            }
        })
    }
}

/// A credential the broker looked at and refused, as opposed to one it could
/// not check. Listeners that tell a device "wrong credentials" from "try
/// again" read this.
#[derive(Debug)]
pub struct CredentialRefused(pub String);

impl std::fmt::Display for CredentialRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CredentialRefused {}

/// Refuse a tenant id no control plane could have issued, before it goes
/// anywhere near a URL.
fn check_tenant_id(tenant_id: &str) -> Result<()> {
    if tenant_id.is_empty()
        || tenant_id.len() > TENANT_ID_MAX_BYTES
        || tenant_id == "."
        || tenant_id == ".."
        || tenant_id.chars().any(char::is_control)
    {
        return Err(anyhow::Error::new(CredentialRefused(
            "invalid tenant id".to_string(),
        )));
    }
    Ok(())
}

impl TenantKeyStore for ControlPlaneKeyStore {
    fn current_signing_key(
        &self,
        _tenant_id: &TenantId,
    ) -> AuthzResult<felix_authz::TenantSigningKey> {
        // Brokers never mint Felix tokens, so there is no signing key to give.
        Err(AuthzError::MissingSigningKey("broker".to_string()))
    }

    fn verification_keys(&self, tenant_id: &TenantId) -> AuthzResult<Vec<TenantVerificationKey>> {
        // Cache only — this runs on the auth path and must not block on
        // network IO. `ensure_jwks_cached` fills the cache beforehand.
        let jwks = self
            .cached_jwks(tenant_id)
            .ok_or_else(|| AuthzError::MissingJwks(tenant_id.to_string()))?;
        jwks_to_keys(&jwks)
    }

    fn jwks(&self, tenant_id: &TenantId) -> AuthzResult<Jwks> {
        self.cached_jwks(tenant_id)
            .ok_or_else(|| AuthzError::MissingJwks(tenant_id.to_string()))
    }
}

/// Fetch JWKS for a tenant only if the cache is missing or expired.
///
/// # Errors
/// Network or decode failures from the fetch, a fetch for this tenant that
/// failed in the last few seconds, or a tenant the local catalog rules out.
pub async fn ensure_jwks_cached(key_store: &ControlPlaneKeyStore, tenant_id: &str) -> Result<()> {
    key_store.ensure_cached(tenant_id).await
}

fn jwks_to_keys(jwks: &Jwks) -> AuthzResult<Vec<TenantVerificationKey>> {
    let mut keys = Vec::new();
    for key in &jwks.keys {
        let public_key = key
            .x
            .as_ref()
            .ok_or_else(|| AuthzError::Key("missing jwk x".to_string()))?;
        let decoded = URL_SAFE_NO_PAD
            .decode(public_key.as_bytes())
            .map_err(|err| AuthzError::Key(format!("invalid jwk x: {err}")))?;
        let key_bytes: [u8; 32] = decoded
            .as_slice()
            .try_into()
            .map_err(|_| AuthzError::Key("invalid Ed25519 public key length".to_string()))?;
        // The algorithm is pinned to EdDSA regardless of what the JWKS claims;
        // honoring a JWKS-supplied alg would reopen the RSA/HS downgrade.
        keys.push(TenantVerificationKey {
            kid: key.kid.clone(),
            alg: Algorithm::EdDSA,
            public_key: key_bytes,
        });
    }
    Ok(keys)
}

#[cfg(test)]
mod tests;

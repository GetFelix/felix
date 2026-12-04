//! Identity provider issuer configuration models.
//!
//! Defines IdP issuer settings and claim mapping configuration used by OIDC
//! validation and bootstrap/admin endpoints, and the rules an issuer's URLs
//! are held to.
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use jsonwebtoken::jwk::{AlgorithmParameters, JwkSet};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// The most issuers one tenant may trust. Each can carry up to
/// [`MAX_INLINE_KEYS`] keys and a record of used tokens, which are held in
/// memory.
pub const MAX_ISSUERS_PER_TENANT: usize = 16;

/// The most keys one inline JWKS may carry. A rotation overlaps two or three.
pub const MAX_INLINE_KEYS: usize = 16;

/// The longest lifetime bound an issuer may set, in seconds. A bound this
/// large still limits a replay window to a day.
const MAX_LIFETIME_BOUND_SECONDS: u64 = 86_400;

/// The longest lifetime bound an issuer with `single_use_jti` may set. The
/// record of used `jti` values lives as long as the tokens do.
const MAX_SINGLE_USE_BOUND_SECONDS: u64 = 600;

/// Set to `true` to allow plain-HTTP discovery and JWKS URLs on any host.
/// For development only: a JWKS fetched over plain HTTP can be swapped in
/// transit, and whoever swaps it can mint tokens for the tenant.
pub const ALLOW_INSECURE_HTTP_ENV: &str = "FELIX_CONTROLPLANE_OIDC_ALLOW_INSECURE_HTTP";

/// Set to `true` to allow IdP URLs on private, link-local and unique-local
/// addresses. Off by default because the control plane fetches whatever an
/// issuer config names, which would otherwise reach internal services and
/// cloud metadata endpoints. [`ALLOW_INSECURE_HTTP_ENV`] implies it.
pub const ALLOW_PRIVATE_IDP_ENV: &str = "FELIX_CONTROLPLANE_OIDC_ALLOW_PRIVATE_IDP";

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ClaimMappings {
    pub subject_claim: String,
    pub groups_claim: Option<String>,
}

impl Default for ClaimMappings {
    fn default() -> Self {
        Self {
            subject_claim: "sub".to_string(),
            groups_claim: None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
pub struct IdpIssuerConfig {
    pub issuer: String,
    pub audiences: Vec<String>,
    pub discovery_url: Option<String>,
    pub jwks_url: Option<String>,
    /// The issuer's public keys as a JWKS document, held in the config
    /// instead of fetched. Excludes `jwks_url` and `discovery_url`: the
    /// control plane makes no request for the issuer, and the keys change
    /// only when this config does. Several keys let a rotation overlap. Each
    /// key needs a `kid`, and only RSA and EC keys are accepted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub jwks: Option<JwkSet>,
    /// Accept each token's `jti` once, until the token's `exp`. A token with
    /// no `jti` is refused. Needs `max_token_lifetime_seconds` of at most 600.
    /// Under Raft the record goes through the metadata log, so single use
    /// holds across every control plane replica, restarts and leader changes.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub single_use_jti: bool,
    /// Refuse a token whose `exp - iat` is larger than this many seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_token_lifetime_seconds: Option<u64>,
    /// The longest refresh chain an exchange of this issuer's tokens starts,
    /// in seconds. `0` issues no refresh token. Absent means
    /// `FELIX_REFRESH_TOKEN_TTL_SECONDS`, which also caps any value set here.
    /// A token's `felix_refresh_ttl` claim can shorten it further.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_ttl_seconds: Option<u64>,
    pub claim_mappings: ClaimMappings,
}

impl IdpIssuerConfig {
    /// The discovery document's URL: the configured one, or the OIDC default
    /// under the issuer.
    pub fn discovery_url(&self) -> String {
        self.discovery_url.clone().unwrap_or_else(|| {
            format!(
                "{}/.well-known/openid-configuration",
                self.issuer.trim_end_matches('/')
            )
        })
    }

    /// Check the config before it is stored: an issuer that can scope group
    /// names, and every URL the control plane would fetch passing
    /// [`check_fetch_url`].
    ///
    /// # Errors
    /// What is wrong, fit to return to the caller.
    pub fn validate(&self, allow_insecure_http: bool, allow_private: bool) -> Result<(), String> {
        let issuer = self.issuer.trim();
        if issuer.is_empty() {
            return Err("issuer must not be empty".to_string());
        }
        // Group principals are `group:{issuer}#{name}`, split at the first
        // `#`; an OIDC issuer has no fragment, so this costs nothing real.
        if issuer.contains('#') {
            return Err("issuer must not contain '#'".to_string());
        }
        if let Some(max) = self.max_token_lifetime_seconds
            && !(1..=MAX_LIFETIME_BOUND_SECONDS).contains(&max)
        {
            return Err(format!(
                "max_token_lifetime_seconds must be between 1 and {MAX_LIFETIME_BOUND_SECONDS}"
            ));
        }
        if self.single_use_jti
            && !self
                .max_token_lifetime_seconds
                .is_some_and(|max| max <= MAX_SINGLE_USE_BOUND_SECONDS)
        {
            return Err(format!(
                "single_use_jti needs max_token_lifetime_seconds of at most \
                 {MAX_SINGLE_USE_BOUND_SECONDS}"
            ));
        }
        if let Some(jwks) = &self.jwks {
            if self.jwks_url.is_some() || self.discovery_url.is_some() {
                return Err("jwks excludes jwks_url and discovery_url".to_string());
            }
            return check_inline_jwks(jwks);
        }
        match &self.jwks_url {
            Some(url) => check_fetch_url(url, allow_insecure_http, allow_private),
            None => check_fetch_url(&self.discovery_url(), allow_insecure_http, allow_private),
        }
    }
}

/// An inline JWKS must hold at least one key, each with a distinct `kid` and
/// a usable RSA or EC public key, so a bad set is refused when stored and not
/// at the first exchange.
fn check_inline_jwks(jwks: &JwkSet) -> Result<(), String> {
    if jwks.keys.is_empty() || jwks.keys.len() > MAX_INLINE_KEYS {
        return Err(format!("jwks must hold 1 to {MAX_INLINE_KEYS} keys"));
    }
    let mut kids = std::collections::HashSet::new();
    for key in &jwks.keys {
        let Some(kid) = key.common.key_id.as_deref().filter(|kid| !kid.is_empty()) else {
            return Err("every jwks key needs a kid".to_string());
        };
        if !kids.insert(kid) {
            return Err(format!("jwks kid {kid:?} appears twice"));
        }
        // A key meant for encryption is not one tokens are verified with.
        if matches!(
            key.common.public_key_use,
            Some(jsonwebtoken::jwk::PublicKeyUse::Encryption)
        ) {
            return Err(format!("jwks key {kid:?} is not a signing key"));
        }
        if !matches!(
            key.algorithm,
            AlgorithmParameters::RSA(_) | AlgorithmParameters::EllipticCurve(_)
        ) {
            return Err(format!("jwks key {kid:?} must be an RSA or EC key"));
        }
        jsonwebtoken::DecodingKey::from_jwk(key)
            .map_err(|err| format!("jwks key {kid:?} is unusable: {err}"))?;
    }
    Ok(())
}

/// Whether plain HTTP is allowed beyond loopback, from
/// [`ALLOW_INSECURE_HTTP_ENV`].
pub fn allow_insecure_http_from_env() -> bool {
    env_flag(ALLOW_INSECURE_HTTP_ENV)
}

/// Whether IdP URLs may name private addresses, from [`ALLOW_PRIVATE_IDP_ENV`]
/// or [`ALLOW_INSECURE_HTTP_ENV`].
pub fn allow_private_idp_from_env() -> bool {
    env_flag(ALLOW_PRIVATE_IDP_ENV) || allow_insecure_http_from_env()
}

fn env_flag(name: &str) -> bool {
    std::env::var(name)
        .map(|value| matches!(value.trim(), "1" | "true" | "TRUE" | "yes"))
        .unwrap_or(false)
}

/// Check a discovery or JWKS URL before the control plane fetches it.
///
/// HTTPS only, because the JWKS is what decides who may mint tokens for the
/// tenant. Plain HTTP is allowed on a loopback host (a local IdP in tests and
/// demos) or everywhere when `allow_insecure_http` is set. No credentials in
/// the URL: they would be sent to whatever the host is. A literal private,
/// link-local or unique-local address is refused unless `allow_private`;
/// hostnames get the same check at fetch time, in the validator's resolver.
///
/// # Errors
/// Why the URL is refused.
pub fn check_fetch_url(
    raw: &str,
    allow_insecure_http: bool,
    allow_private: bool,
) -> Result<(), String> {
    let url = reqwest::Url::parse(raw).map_err(|err| format!("invalid IdP URL: {err}"))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err("IdP URLs must not carry credentials".to_string());
    }
    let Some(host) = url.host_str() else {
        return Err("IdP URLs must name a host".to_string());
    };
    if !allow_private
        && let Ok(ip) = host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
        && is_private_address(ip)
    {
        return Err(format!(
            "IdP URLs must not name a private address (allowed with {ALLOW_PRIVATE_IDP_ENV}=true)"
        ));
    }
    match url.scheme() {
        "https" => Ok(()),
        "http" if allow_insecure_http || is_loopback(host) => Ok(()),
        "http" => Err(format!(
            "IdP URLs must use https (plain http is allowed only for loopback hosts, \
             or everywhere with {ALLOW_INSECURE_HTTP_ENV}=true)"
        )),
        other => Err(format!("unsupported IdP URL scheme: {other}")),
    }
}

fn is_loopback(host: &str) -> bool {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    host.eq_ignore_ascii_case("localhost")
        || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// Private, link-local, unique-local or unspecified: where an IdP URL must not
/// point unless [`ALLOW_PRIVATE_IDP_ENV`] is set. Loopback is left out, since
/// a local IdP is how tests and demos run.
pub(crate) fn is_private_address(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(v4) => is_private_v4(v4),
        IpAddr::V6(v6) => is_private_v6(v6),
    }
}

fn is_private_v4(ip: Ipv4Addr) -> bool {
    ip.is_private() || ip.is_link_local() || ip.is_unspecified() || ip.is_broadcast()
}

fn is_private_v6(ip: Ipv6Addr) -> bool {
    let first = ip.segments()[0];
    // fc00::/7 unique local, fe80::/10 link local.
    ip.is_unspecified() || (first & 0xfe00) == 0xfc00 || (first & 0xffc0) == 0xfe80
}

#[cfg(test)]
mod tests;

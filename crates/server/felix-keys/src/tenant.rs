//! A tenant key held sealed under the root key.
//!
//! A tenant key is a hybrid key pair, and its private half (3216 bytes) is
//! too big for a custody backend, which wraps 32-byte keys. So the private
//! half is sealed with AES-256-GCM under a fresh 32-byte key-encryption key,
//! and the custody wraps that key. The public half travels in the clear
//! beside them, since anything that only wraps data keys needs no more.
//!
//! The encoding is `FLTK`, version `u16` 1, suite `u16` 1, the root key's id
//! (16 bytes), then four parts each with a `u16` length: the ML-KEM-1024
//! public key, the P-384 public key, the custody's wrapped key-encryption key
//! and the sealed private half. All big-endian.
//!
//! Both the custody wrap and the seal are bound to the public key's id and
//! the caller's context (the cluster and tenant), so a sealed key copied to
//! another tenant, or given another public half, does not open. The root id
//! is not bound: it only says which root key to ask, and a wrong one fails to
//! unwrap.

use aws_lc_rs::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use zeroize::Zeroizing;

use crate::{HybridPrivateKey, HybridPublicKey, KeyCustody, KeyError, KeyId, SecretKey};
use felix_suite::{MLKEM_DECAPSULATION_KEY_LEN, P384_PRIVATE_KEY_LEN};

const MAGIC: [u8; 4] = *b"FLTK";
const VERSION: u16 = 1;
const SUITE: u16 = 1;
const HEADER_LEN: usize = 4 + 2 + 2 + 16;
const PRIVATE_LEN: usize = MLKEM_DECAPSULATION_KEY_LEN + P384_PRIVATE_KEY_LEN;
const TAG_LEN: usize = 16;
const SEAL_LABEL: &[u8] = b"felix tenant key seal v1";
const KEK_LABEL: &[u8] = b"felix tenant key kek v1";

/// A tenant key pair with its private half sealed under the root key.
#[derive(Clone)]
pub struct SealedTenantKey {
    root: KeyId,
    public: HybridPublicKey,
    wrapped_kek: Vec<u8>,
    sealed: Vec<u8>,
}

impl SealedTenantKey {
    /// The context a tenant key is sealed with: the cluster id's length
    /// (`u32`, big-endian), the cluster id, then the tenant name. The length
    /// keeps a cluster id that ends like a tenant name from meeting another
    /// pair.
    pub fn context(cluster: &str, tenant: &str) -> Vec<u8> {
        let cluster_len = u32::try_from(cluster.len()).expect("a cluster id under 4 GiB");
        let mut out = Vec::with_capacity(4 + cluster.len() + tenant.len());
        out.extend_from_slice(&cluster_len.to_be_bytes());
        out.extend_from_slice(cluster.as_bytes());
        out.extend_from_slice(tenant.as_bytes());
        out
    }

    /// Seal `private` under `custody`'s root key for `context`.
    pub fn seal(
        private: &HybridPrivateKey,
        custody: &dyn KeyCustody,
        context: &[u8],
    ) -> Result<Self, KeyError> {
        let public = private.public_key().clone();
        let kek = SecretKey::generate()?;
        let wrapped_kek = custody.wrap(&kek, &bound(KEK_LABEL, public.id(), context))?;
        let (mlkem, ecdh) = private.to_bytes()?;
        let mut sealed = Zeroizing::new(Vec::with_capacity(PRIVATE_LEN + TAG_LEN));
        sealed.extend_from_slice(&mlkem);
        sealed.extend_from_slice(&ecdh);
        // The key-encryption key is fresh for every seal, so a fixed nonce
        // is never reused under one key.
        aead(&kek)?
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key([0; 12]),
                Aad::from(bound(SEAL_LABEL, public.id(), context)),
                &mut *sealed,
            )
            .map_err(|_| KeyError::Crypto("AES-256-GCM seal"))?;
        Ok(Self {
            root: custody.root_id(),
            public,
            wrapped_kek,
            sealed: sealed.to_vec(),
        })
    }

    /// Open the private half with `custody` and the `context` it was sealed
    /// with.
    pub fn open(
        &self,
        custody: &dyn KeyCustody,
        context: &[u8],
    ) -> Result<HybridPrivateKey, KeyError> {
        let id = self.public.id();
        let kek =
            custody.unwrap_from(self.root, &self.wrapped_kek, &bound(KEK_LABEL, id, context))?;
        let mut sealed = Zeroizing::new(self.sealed.clone());
        let opened = aead(&kek)?
            .open_in_place(
                Nonce::assume_unique_for_key([0; 12]),
                Aad::from(bound(SEAL_LABEL, id, context)),
                &mut sealed[..],
            )
            .map_err(|_| KeyError::Unwrap)?;
        if opened.len() != PRIVATE_LEN {
            return Err(KeyError::Unwrap);
        }
        let (mlkem, ecdh) = opened.split_at(MLKEM_DECAPSULATION_KEY_LEN);
        let private = HybridPrivateKey::from_bytes(mlkem, ecdh)?;
        if private.public_key().id() != id {
            return Err(KeyError::Malformed {
                what: "sealed tenant key",
                reason: "the private half does not match the public half",
            });
        }
        Ok(private)
    }

    /// The same tenant key with its key-encryption key wrapped under `to`'s
    /// root key instead of `from`'s: a root rotation, with the private half
    /// left as it is.
    pub fn rewrap(
        &self,
        from: &dyn KeyCustody,
        to: &dyn KeyCustody,
        context: &[u8],
    ) -> Result<Self, KeyError> {
        let kek_context = bound(KEK_LABEL, self.public.id(), context);
        let kek = from.unwrap_from(self.root, &self.wrapped_kek, &kek_context)?;
        Ok(Self {
            root: to.root_id(),
            public: self.public.clone(),
            wrapped_kek: to.wrap(&kek, &kek_context)?,
            sealed: self.sealed.clone(),
        })
    }

    /// The tenant key's id: its public half's.
    pub fn id(&self) -> KeyId {
        self.public.id()
    }

    /// The id of the root key that wraps it.
    pub fn root(&self) -> KeyId {
        self.root
    }

    /// The public half, which is all a data key's wrap needs.
    pub fn public_key(&self) -> &HybridPublicKey {
        &self.public
    }

    /// Whether `other` is this key pair with the same sealed private half,
    /// whatever root wraps it: what [`SealedTenantKey::rewrap`] keeps. Lets
    /// something without the root check that a reseal did not swap the
    /// private half.
    pub fn same_sealed_pair(&self, other: &Self) -> bool {
        self.public.id() == other.public.id() && self.sealed == other.sealed
    }

    /// The encoded form the module docs describe.
    pub fn encode(&self) -> Vec<u8> {
        let parts: [&[u8]; 4] = [
            self.public.mlkem_bytes(),
            self.public.ecdh_bytes(),
            &self.wrapped_kek,
            &self.sealed,
        ];
        let mut out =
            Vec::with_capacity(HEADER_LEN + parts.iter().map(|p| 2 + p.len()).sum::<usize>());
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&VERSION.to_be_bytes());
        out.extend_from_slice(&SUITE.to_be_bytes());
        out.extend_from_slice(self.root.as_bytes());
        for part in parts {
            let len = u16::try_from(part.len()).expect("every part is under 64 KiB");
            out.extend_from_slice(&len.to_be_bytes());
            out.extend_from_slice(part);
        }
        out
    }

    /// Decode [`SealedTenantKey::encode`]'s form. The sealed half is not
    /// opened, so this needs no custody.
    pub fn decode(bytes: &[u8]) -> Result<Self, KeyError> {
        let malformed = |reason| KeyError::Malformed {
            what: "sealed tenant key",
            reason,
        };
        if bytes.len() < HEADER_LEN {
            return Err(malformed("too short"));
        }
        if bytes[0..4] != MAGIC {
            return Err(malformed("bad magic"));
        }
        if u16::from_be_bytes([bytes[4], bytes[5]]) != VERSION {
            return Err(malformed("unknown version"));
        }
        let suite = u16::from_be_bytes([bytes[6], bytes[7]]);
        if suite != SUITE {
            return Err(KeyError::UnknownSuite(suite));
        }
        let mut root = [0u8; 16];
        root.copy_from_slice(&bytes[8..HEADER_LEN]);
        let mut rest = &bytes[HEADER_LEN..];
        let mut part = || -> Result<&[u8], KeyError> {
            if rest.len() < 2 {
                return Err(malformed("truncated"));
            }
            let len = usize::from(u16::from_be_bytes([rest[0], rest[1]]));
            if rest.len() < 2 + len {
                return Err(malformed("truncated"));
            }
            let (part, tail) = rest[2..].split_at(len);
            rest = tail;
            Ok(part)
        };
        let mlkem = part()?;
        let ecdh = part()?;
        let wrapped_kek = part()?.to_vec();
        let sealed = part()?.to_vec();
        if !rest.is_empty() {
            return Err(malformed("trailing bytes"));
        }
        if wrapped_kek.is_empty() {
            return Err(malformed("no wrapped key-encryption key"));
        }
        if sealed.len() != PRIVATE_LEN + TAG_LEN {
            return Err(malformed("wrong sealed private key length"));
        }
        Ok(Self {
            root: KeyId::from_bytes(root),
            public: HybridPublicKey::from_bytes(mlkem, ecdh)?,
            wrapped_kek,
            sealed,
        })
    }
}

impl std::fmt::Debug for SealedTenantKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealedTenantKey")
            .field("id", &self.public.id())
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

fn bound(label: &[u8], id: KeyId, context: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(label.len() + 16 + context.len());
    out.extend_from_slice(label);
    out.extend_from_slice(id.as_bytes());
    out.extend_from_slice(context);
    out
}

fn aead(kek: &SecretKey) -> Result<LessSafeKey, KeyError> {
    UnboundKey::new(&AES_256_GCM, kek.expose())
        .map(LessSafeKey::new)
        .map_err(|_| KeyError::Crypto("AES-256-GCM key"))
}

#[cfg(test)]
mod tests;

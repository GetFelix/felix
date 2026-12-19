//! Suite 1: wrapping a key to an ML-KEM-1024 and P-384 key pair.
//!
//! Both shared secrets feed one HKDF-SHA-384, so opening a wrapped key needs
//! both ML-KEM and P-384 broken. The info binds the recipient's public keys,
//! both ciphertexts and the caller's context, so a wrapped key does not open
//! for another recipient or another purpose. Each wrap uses a fresh
//! encapsulation and a fresh ephemeral key, so its AES-256-GCM key seals
//! exactly once and a zero nonce is safe. See "The hybrid wrap" in
//! `docs/encryption-at-rest-design.md`.

use aws_lc_rs::aead::{self, Aad, LessSafeKey, Nonce};
use aws_lc_rs::agreement::{self, ECDH_P384, ParsedPublicKey, UnparsedPublicKey};
use aws_lc_rs::encoding::{AsBigEndian, EcPrivateKeyBin};
use aws_lc_rs::kem::{self, ML_KEM_1024};
use aws_lc_rs::{digest, hkdf};
use zeroize::{Zeroize, Zeroizing};

use crate::wrapped::Suite;
use crate::{KeyError, KeyId, SECRET_KEY_LEN, SecretKey, WrappedKey};

pub(crate) const MLKEM_ENCAPSULATION_KEY_LEN: usize = 1568;
/// Bytes in an ML-KEM-1024 decapsulation key, the private half's first part.
pub const MLKEM_DECAPSULATION_KEY_LEN: usize = 3168;
pub(crate) const MLKEM_CIPHERTEXT_LEN: usize = 1568;
pub(crate) const P384_PUBLIC_KEY_LEN: usize = 97;
/// Bytes in a P-384 private scalar, the private half's second part.
pub const P384_PRIVATE_KEY_LEN: usize = 48;
pub(crate) const SEALED_LEN: usize = SECRET_KEY_LEN + 16;

const WRAP_SALT: &[u8] = b"felix-wrap suite 1";
const KEY_ID_LABEL: &[u8] = b"felix-key-id suite 1";

/// The public half of a hybrid key pair. Wrapping needs only this.
#[derive(Clone)]
pub struct HybridPublicKey {
    mlkem: Box<[u8]>,
    ecdh: [u8; P384_PUBLIC_KEY_LEN],
    id: KeyId,
}

impl HybridPublicKey {
    /// A public key from its two parts: the ML-KEM-1024 encapsulation key
    /// (1568 bytes) and the uncompressed P-384 point (97 bytes). Both are
    /// checked to be valid keys.
    pub fn from_bytes(mlkem: &[u8], ecdh: &[u8]) -> Result<Self, KeyError> {
        let malformed = |reason| KeyError::Malformed {
            what: "hybrid public key",
            reason,
        };
        if mlkem.len() != MLKEM_ENCAPSULATION_KEY_LEN {
            return Err(malformed("wrong ML-KEM-1024 key length"));
        }
        kem::EncapsulationKey::new(&ML_KEM_1024, mlkem)
            .map_err(|_| malformed("not an ML-KEM-1024 key"))?;
        let ecdh: [u8; P384_PUBLIC_KEY_LEN] = ecdh
            .try_into()
            .map_err(|_| malformed("wrong P-384 key length"))?;
        ParsedPublicKey::try_from(&UnparsedPublicKey::new(&ECDH_P384, &ecdh))
            .map_err(|_| malformed("not a P-384 point"))?;
        Ok(Self {
            id: key_id(mlkem, &ecdh),
            mlkem: mlkem.into(),
            ecdh,
        })
    }

    /// The key's id, which every key wrapped to it names.
    pub fn id(&self) -> KeyId {
        self.id
    }

    /// The ML-KEM-1024 encapsulation key.
    pub fn mlkem_bytes(&self) -> &[u8] {
        &self.mlkem
    }

    /// The P-384 point, uncompressed.
    pub fn ecdh_bytes(&self) -> &[u8] {
        &self.ecdh
    }

    /// Wrap `key` to this public key for the purpose `context` names.
    /// Opening it needs the private half and the same context.
    pub fn wrap(&self, key: &SecretKey, context: &[u8]) -> Result<WrappedKey, KeyError> {
        let mlkem = kem::EncapsulationKey::new(&ML_KEM_1024, &self.mlkem)
            .map_err(|_| KeyError::Crypto("ML-KEM key"))?;
        let (ciphertext, mlkem_secret) = mlkem
            .encapsulate()
            .map_err(|_| KeyError::Crypto("ML-KEM encapsulation"))?;
        let ephemeral = agreement::PrivateKey::generate(&ECDH_P384)
            .map_err(|_| KeyError::Crypto("P-384 key generation"))?;
        let ephemeral_public: [u8; P384_PUBLIC_KEY_LEN] = ephemeral
            .compute_public_key()
            .map_err(|_| KeyError::Crypto("P-384 public key"))?
            .as_ref()
            .try_into()
            .map_err(|_| KeyError::Crypto("P-384 public key length"))?;
        let seal_key = agreement::agree(
            &ephemeral,
            UnparsedPublicKey::new(&ECDH_P384, &self.ecdh),
            KeyError::Crypto("P-384 agreement"),
            |ecdh_secret| {
                derive(
                    mlkem_secret.as_ref(),
                    ecdh_secret,
                    self,
                    ciphertext.as_ref(),
                    &ephemeral_public,
                    context,
                )
            },
        )?;
        let mut sealed = [0u8; SEALED_LEN];
        sealed[..SECRET_KEY_LEN].copy_from_slice(key.expose());
        let tag = seal_key
            .seal_in_place_separate_tag(
                Nonce::assume_unique_for_key([0; 12]),
                Aad::from(context),
                &mut sealed[..SECRET_KEY_LEN],
            )
            .map_err(|_| KeyError::Crypto("AES-256-GCM seal"))?;
        sealed[SECRET_KEY_LEN..].copy_from_slice(tag.as_ref());
        Ok(WrappedKey {
            suite: Suite::MlKem1024P384,
            recipient: self.id,
            mlkem_ciphertext: ciphertext.as_ref().into(),
            ecdh_ephemeral: ephemeral_public,
            sealed,
        })
    }
}

impl std::fmt::Debug for HybridPublicKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridPublicKey")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

/// The ML-KEM decapsulation key and the P-384 scalar, in that order, cleared
/// on drop.
///
/// Exists for key-custody backends, not client code.
#[doc(hidden)]
pub type PrivateParts = (Zeroizing<Vec<u8>>, Zeroizing<Vec<u8>>);

/// A hybrid key pair: an ML-KEM-1024 decapsulation key and a P-384 private
/// key. Opening a wrapped key needs this.
pub struct HybridPrivateKey {
    mlkem: kem::DecapsulationKey,
    ecdh: agreement::PrivateKey,
    public: HybridPublicKey,
}

impl HybridPrivateKey {
    /// A fresh key pair.
    pub fn generate() -> Result<Self, KeyError> {
        let mlkem = kem::DecapsulationKey::generate(&ML_KEM_1024)
            .map_err(|_| KeyError::Crypto("ML-KEM key generation"))?;
        let ecdh = agreement::PrivateKey::generate(&ECDH_P384)
            .map_err(|_| KeyError::Crypto("P-384 key generation"))?;
        let mlkem_public = mlkem
            .encapsulation_key()
            .and_then(|key| key.key_bytes().map(|bytes| bytes.as_ref().to_vec()))
            .map_err(|_| KeyError::Crypto("ML-KEM public key"))?;
        Self::from_parts(mlkem, &mlkem_public, ecdh)
    }

    /// A key pair from its private parts: the ML-KEM-1024 decapsulation key
    /// (3168 bytes) and the P-384 scalar (48 bytes, big-endian).
    pub fn from_bytes(mlkem: &[u8], ecdh: &[u8]) -> Result<Self, KeyError> {
        let malformed = |reason| KeyError::Malformed {
            what: "hybrid private key",
            reason,
        };
        if mlkem.len() != MLKEM_DECAPSULATION_KEY_LEN {
            return Err(malformed("wrong ML-KEM-1024 key length"));
        }
        if ecdh.len() != P384_PRIVATE_KEY_LEN {
            return Err(malformed("wrong P-384 key length"));
        }
        // FIPS 203 lays the decapsulation key out as the PKE secret, the
        // encapsulation key, its SHA3-256 hash and the rejection seed. The
        // library does not hand back the public half of an imported key, so
        // take it from there, after the standard's hash check.
        let public_at = MLKEM_DECAPSULATION_KEY_LEN - 64 - MLKEM_ENCAPSULATION_KEY_LEN;
        let mlkem_public = &mlkem[public_at..public_at + MLKEM_ENCAPSULATION_KEY_LEN];
        let hash = digest::digest(&digest::SHA3_256, mlkem_public);
        if hash.as_ref()
            != &mlkem[MLKEM_DECAPSULATION_KEY_LEN - 64..MLKEM_DECAPSULATION_KEY_LEN - 32]
        {
            return Err(malformed("ML-KEM-1024 key fails its hash check"));
        }
        let mlkem_public = mlkem_public.to_vec();
        let mlkem = kem::DecapsulationKey::new(&ML_KEM_1024, mlkem)
            .map_err(|_| malformed("not an ML-KEM-1024 key"))?;
        let ecdh = agreement::PrivateKey::from_private_key(&ECDH_P384, ecdh)
            .map_err(|_| malformed("not a P-384 scalar"))?;
        let pair = Self::from_parts(mlkem, &mlkem_public, ecdh)?;
        pair.check_pair()?;
        Ok(pair)
    }

    /// The public half.
    pub fn public_key(&self) -> &HybridPublicKey {
        &self.public
    }

    /// Open a key wrapped to this key pair's public half with `context`.
    pub fn unwrap(&self, wrapped: &WrappedKey, context: &[u8]) -> Result<SecretKey, KeyError> {
        if wrapped.suite != Suite::MlKem1024P384 {
            return Err(KeyError::UnknownSuite(wrapped.suite.code()));
        }
        if wrapped.recipient != self.public.id {
            return Err(KeyError::WrongRecipient {
                expected: self.public.id,
                found: wrapped.recipient,
            });
        }
        // ML-KEM decapsulation never fails on a well-formed ciphertext: a
        // changed one yields a different secret, which the AEAD then refuses.
        let mlkem_secret = self
            .mlkem
            .decapsulate(kem::Ciphertext::from(&wrapped.mlkem_ciphertext[..]))
            .map_err(|_| KeyError::Unwrap)?;
        let open_key = agreement::agree(
            &self.ecdh,
            UnparsedPublicKey::new(&ECDH_P384, &wrapped.ecdh_ephemeral),
            KeyError::Unwrap,
            |ecdh_secret| {
                derive(
                    mlkem_secret.as_ref(),
                    ecdh_secret,
                    &self.public,
                    &wrapped.mlkem_ciphertext,
                    &wrapped.ecdh_ephemeral,
                    context,
                )
            },
        )?;
        let mut sealed = Zeroizing::new(wrapped.sealed);
        let opened = open_key
            .open_in_place(
                Nonce::assume_unique_for_key([0; 12]),
                Aad::from(context),
                &mut sealed[..],
            )
            .map_err(|_| KeyError::Unwrap)?;
        let mut key = [0u8; SECRET_KEY_LEN];
        key.copy_from_slice(opened);
        Ok(SecretKey::from_bytes(key))
    }

    /// The private parts [`HybridPrivateKey::from_bytes`] reads, cleared on
    /// drop. Exists for key-custody backends, not client code.
    #[doc(hidden)]
    pub fn to_bytes(&self) -> Result<PrivateParts, KeyError> {
        let mlkem = self
            .mlkem
            .key_bytes()
            .map_err(|_| KeyError::Crypto("ML-KEM key export"))?;
        let ecdh: EcPrivateKeyBin<'_> = self
            .ecdh
            .as_be_bytes()
            .map_err(|_| KeyError::Crypto("P-384 key export"))?;
        Ok((
            Zeroizing::new(mlkem.as_ref().to_vec()),
            Zeroizing::new(ecdh.as_ref().to_vec()),
        ))
    }

    fn from_parts(
        mlkem: kem::DecapsulationKey,
        mlkem_public: &[u8],
        ecdh: agreement::PrivateKey,
    ) -> Result<Self, KeyError> {
        let ecdh_public = ecdh
            .compute_public_key()
            .map_err(|_| KeyError::Crypto("P-384 public key"))?;
        let public = HybridPublicKey::from_bytes(mlkem_public, ecdh_public.as_ref())?;
        Ok(Self {
            mlkem,
            ecdh,
            public,
        })
    }
}

impl HybridPrivateKey {
    /// Wrap a key to the public half and open it again, so an imported pair
    /// whose halves do not belong together is refused at load, not at the
    /// first unwrap.
    fn check_pair(&self) -> Result<(), KeyError> {
        let probe = SecretKey::generate()?;
        let wrapped = self.public.wrap(&probe, b"felix-keys pair check")?;
        match self.unwrap(&wrapped, b"felix-keys pair check") {
            Ok(opened) if opened.expose() == probe.expose() => Ok(()),
            _ => Err(KeyError::Malformed {
                what: "hybrid private key",
                reason: "the private parts do not belong to one key pair",
            }),
        }
    }
}

impl std::fmt::Debug for HybridPrivateKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridPrivateKey")
            .field("id", &self.public.id)
            .finish_non_exhaustive()
    }
}

/// The AES-256-GCM key one wrap seals with.
fn derive(
    mlkem_secret: &[u8],
    ecdh_secret: &[u8],
    recipient: &HybridPublicKey,
    mlkem_ciphertext: &[u8],
    ecdh_ephemeral: &[u8],
    context: &[u8],
) -> Result<LessSafeKey, KeyError> {
    let mut ikm = Zeroizing::new(Vec::with_capacity(mlkem_secret.len() + ecdh_secret.len()));
    ikm.extend_from_slice(mlkem_secret);
    ikm.extend_from_slice(ecdh_secret);
    let recipient_hash = digest::digest(
        &digest::SHA384,
        &[recipient.mlkem_bytes(), recipient.ecdh_bytes()].concat(),
    );
    let info = [
        recipient_hash.as_ref(),
        mlkem_ciphertext,
        ecdh_ephemeral,
        context,
    ];
    let prk = hkdf::Salt::new(hkdf::HKDF_SHA384, WRAP_SALT).extract(&ikm);
    ikm.zeroize();
    let okm = prk
        .expand(&info, &aead::AES_256_GCM)
        .map_err(|_| KeyError::Crypto("HKDF-SHA-384"))?;
    let key = aead::UnboundKey::from(okm);
    Ok(LessSafeKey::new(key))
}

fn key_id(mlkem: &[u8], ecdh: &[u8]) -> KeyId {
    let hash = digest::digest(&digest::SHA384, &[KEY_ID_LABEL, mlkem, ecdh].concat());
    let mut id = [0u8; 16];
    id.copy_from_slice(&hash.as_ref()[..16]);
    KeyId::from_bytes(id)
}

#[cfg(test)]
mod tests;

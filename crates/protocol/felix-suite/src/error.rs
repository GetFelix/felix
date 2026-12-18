//! What can go wrong making, wrapping or opening a key.

/// A key operation failed. None of the variants carries key bytes.
#[derive(Debug, thiserror::Error)]
pub enum KeyError {
    /// The system random source failed.
    #[error("the random source failed")]
    Random,
    /// A key, wrapped key or key file has the wrong length or layout.
    #[error("malformed {what}: {reason}")]
    Malformed {
        what: &'static str,
        reason: &'static str,
    },
    /// A wrapped key names a suite this build does not know.
    #[error("unknown key wrap suite {0}")]
    UnknownSuite(u16),
    /// A wrapped key was made for a different recipient key.
    #[error("wrapped for key {found}, not {expected}")]
    WrongRecipient {
        expected: crate::KeyId,
        found: crate::KeyId,
    },
    /// The wrapped key did not open: it was changed, or the context differs
    /// from the one it was wrapped with.
    #[error("the wrapped key does not open under this key and context")]
    Unwrap,
    /// The holder has only a public key, so it can wrap but not open.
    #[error("this custody holds only a public key and cannot open keys")]
    WrapOnly,
    /// The underlying library refused an operation it should not refuse,
    /// such as an encapsulation with a valid key.
    #[error("cryptographic operation failed: {0}")]
    Crypto(&'static str),
    /// The custody backend holding the root key, such as a KMS, refused or
    /// could not be reached. The message is the backend's, and never holds
    /// key bytes.
    #[error("key custody: {0}")]
    Custody(String),
    /// Reading or writing a key file failed.
    #[error("key file {path}: {source}")]
    Io {
        path: std::path::PathBuf,
        source: std::io::Error,
    },
}

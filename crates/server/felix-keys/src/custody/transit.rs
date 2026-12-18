//! The root key as an OpenBao or Vault transit key.
//!
//! The key is an `aes256-gcm96` transit key made with `derived=true`, so the
//! wrap context is the transit context and a key wrapped for one tenant does
//! not open for another. The wrap inside the KMS is symmetric and already
//! quantum-safe; what is exposed is the data key on its way to and from the
//! KMS, so the TLS connection offers only hybrid post-quantum key exchange
//! unless the operator allows a classical one by name.
//!
//! The wrapped form is `FLTW`, version `u16` 1, then the transit ciphertext
//! (`vault:v<n>:…`) as ASCII. The magic keeps a local file's wrap and a
//! transit wrap apart, so pointing a broker at the wrong custody fails with a
//! clear error instead of a refused decrypt.
//!
//! Calls block until the KMS answers. The HTTP client lives on a thread of
//! its own, so the custody can be made and dropped on an async runtime;
//! keys are opened when a tenant's keys arrive, never on a read or write,
//! and callers on an async runtime make the calls on a blocking thread.

use std::path::PathBuf;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use zeroize::Zeroizing;

use crate::{KeyCustody, KeyError, KeyId, SECRET_KEY_LEN, SecretKey};

const MAGIC: [u8; 4] = *b"FLTW";
const VERSION: u16 = 1;
const HEADER_LEN: usize = 6;
/// Long enough for a KMS under load, short enough that a broker stuck on one
/// says so while it starts.
const TIMEOUT: Duration = Duration::from_secs(10);

/// Where the transit key is and how to reach it. Nothing here is secret: the
/// token is in a file, read on each call.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct TransitSettings {
    /// The KMS address, `https://bao.example:8200`. `http://` is accepted
    /// only for a loopback host, since the data key would cross in the clear.
    pub address: String,
    /// The transit engine's mount path, `transit` by default.
    pub mount: String,
    /// The transit key's name.
    pub key: String,
    /// A file holding the token, read again on every call so an agent that
    /// renews it into the file is picked up.
    pub token_file: PathBuf,
    /// The CA certificates (PEM) to trust instead of the platform's store.
    pub ca_file: Option<PathBuf>,
    /// Accept a classical TLS key exchange with the KMS. Off by default:
    /// data keys cross this connection.
    pub allow_classical_tls: bool,
    /// Reach the KMS through this proxy. Unset, no proxy is used, whatever
    /// the environment says: the token and data keys would cross it.
    pub proxy_url: Option<String>,
}

impl TransitSettings {
    /// The settings from `FELIX_ENCRYPTION_TRANSIT_ADDR` and its companions, or `None` when
    /// `FELIX_ENCRYPTION_TRANSIT_ADDR` is unset.
    pub fn from_env() -> Result<Option<Self>, KeyError> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// [`TransitSettings::from_env`] over any lookup, for tests.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Option<Self>, KeyError> {
        let get = |name: &str| {
            lookup(name)
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let Some(address) = get("FELIX_ENCRYPTION_TRANSIT_ADDR") else {
            return Ok(None);
        };
        let required = |name: &'static str| {
            get(name).ok_or_else(|| {
                KeyError::Custody(format!(
                    "FELIX_ENCRYPTION_TRANSIT_ADDR is set, so {name} must be too"
                ))
            })
        };
        let allow_classical_tls =
            match get("FELIX_ENCRYPTION_TRANSIT_ALLOW_CLASSICAL_TLS").as_deref() {
                None | Some("false") | Some("0") => false,
                Some("true") | Some("1") => true,
                Some(_) => {
                    return Err(custody(
                        "FELIX_ENCRYPTION_TRANSIT_ALLOW_CLASSICAL_TLS must be true or false",
                    ));
                }
            };
        Ok(Some(Self {
            address,
            mount: get("FELIX_ENCRYPTION_TRANSIT_MOUNT").unwrap_or_else(|| "transit".to_string()),
            key: required("FELIX_ENCRYPTION_TRANSIT_KEY")?,
            token_file: required("FELIX_ENCRYPTION_TRANSIT_TOKEN_FILE")?.into(),
            ca_file: get("FELIX_ENCRYPTION_TRANSIT_CA_FILE").map(PathBuf::from),
            allow_classical_tls,
            proxy_url: get("FELIX_ENCRYPTION_TRANSIT_PROXY_URL"),
        }))
    }
}

/// A root key held as a transit key in OpenBao or Vault.
pub struct TransitCustody {
    settings: Arc<TransitSettings>,
    id: KeyId,
    /// The thread that owns the HTTP client. The blocking client runs a
    /// runtime of its own, which may not be built or dropped on an async
    /// runtime's thread; owning it on a plain thread means this custody can
    /// be made and dropped anywhere. Dropping the sender ends the thread.
    calls: mpsc::Sender<Call>,
}

/// One request for the client thread, and where its answer goes.
struct Call {
    action: &'static str,
    /// The request's JSON. Held in a buffer that is wiped on drop: it
    /// carries a data key in the clear.
    body: Zeroizing<Vec<u8>>,
    answer: mpsc::SyncSender<Result<Zeroizing<Vec<u8>>, KeyError>>,
}

impl std::fmt::Debug for TransitCustody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TransitCustody")
            .field("settings", &self.settings)
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl TransitCustody {
    /// A custody for the transit key `settings` names. Builds the client and
    /// checks the address; it does not call the KMS.
    pub fn new(settings: TransitSettings) -> Result<Self, KeyError> {
        let url = reqwest::Url::parse(&settings.address)
            .map_err(|_| custody("the transit address is not a URL"))?;
        let host = url.host_str().unwrap_or_default();
        let loopback = host == "localhost"
            || host
                .trim_start_matches('[')
                .trim_end_matches(']')
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        match url.scheme() {
            "https" => {}
            "http" if loopback => {}
            "http" => {
                return Err(custody(
                    "the transit address must be https: data keys cross this connection",
                ));
            }
            _ => return Err(custody("the transit address must be https")),
        }
        if settings.key.is_empty() || settings.mount.is_empty() {
            return Err(custody("the transit mount and key name must be set"));
        }
        if let Some(proxy) = &settings.proxy_url {
            // Not echoed: it may carry credentials.
            reqwest::Proxy::all(proxy.as_str())
                .map_err(|_| custody("the transit proxy URL is not a valid URL"))?;
        }
        let tls = tls_config(&settings)?;
        let settings = Arc::new(settings);
        let (calls, incoming) = mpsc::channel::<Call>();
        let (built, ready) = mpsc::sync_channel(1);
        let worker = Arc::clone(&settings);
        std::thread::Builder::new()
            .name("felix-transit".to_string())
            .spawn(move || {
                // No redirects, whatever else: a 3xx would send the token and
                // the data key to wherever it points. No proxy either, unless
                // one is configured, since the environment's would see them.
                let builder = reqwest::blocking::Client::builder()
                    .timeout(TIMEOUT)
                    .redirect(reqwest::redirect::Policy::none())
                    .tls_backend_preconfigured(tls);
                let builder = match worker
                    .proxy_url
                    .as_deref()
                    .map(reqwest::Proxy::all)
                    .transpose()
                {
                    Ok(Some(proxy)) => builder.no_proxy().proxy(proxy),
                    Ok(None) => builder.no_proxy(),
                    Err(_) => {
                        let _ = built.send(Err(custody("the transit proxy URL is not valid")));
                        return;
                    }
                };
                let client = builder.build();
                let client = match client {
                    Ok(client) => {
                        let _ = built.send(Ok(()));
                        client
                    }
                    Err(_) => {
                        let _ = built.send(Err(custody("build the transit client")));
                        return;
                    }
                };
                for call in incoming {
                    let answer = send(&client, &worker, call.action, &call.body);
                    let _ = call.answer.send(answer);
                }
            })
            .map_err(|_| custody("start the transit client thread"))?;
        ready
            .recv()
            .map_err(|_| custody("the transit client thread stopped"))??;
        Ok(Self {
            id: root_id(&settings),
            settings,
            calls,
        })
    }

    /// What this custody was made with.
    pub fn settings(&self) -> &TransitSettings {
        &self.settings
    }

    fn call(
        &self,
        action: &'static str,
        body: Zeroizing<Vec<u8>>,
    ) -> Result<Zeroizing<Vec<u8>>, KeyError> {
        let (answer, answered) = mpsc::sync_channel(1);
        self.calls
            .send(Call {
                action,
                body,
                answer,
            })
            .map_err(|_| custody("the transit client thread stopped"))?;
        answered
            .recv()
            .map_err(|_| custody("the transit client thread stopped"))?
    }
}

/// Make one transit call on the client thread, answering the response body.
///
/// The body of a success is returned in a buffer that is wiped on drop; the
/// copies reqwest and hyper hold while the response is read are theirs and
/// are not wiped.
fn send(
    client: &reqwest::blocking::Client,
    settings: &TransitSettings,
    action: &str,
    body: &[u8],
) -> Result<Zeroizing<Vec<u8>>, KeyError> {
    let token = std::fs::read_to_string(&settings.token_file).map_err(|source| KeyError::Io {
        path: settings.token_file.clone(),
        source,
    })?;
    let token = Zeroizing::new(token);
    let url = format!(
        "{}/v1/{}/{action}/{}",
        settings.address.trim_end_matches('/'),
        settings.mount.trim_matches('/'),
        settings.key,
    );
    let response = client
        .post(url)
        .header("X-Vault-Token", token.trim())
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        // reqwest takes the body by value, so this copy is not wiped.
        .body(body.to_vec())
        .send()
        .map_err(|err| KeyError::Custody(format!("transit {action}: {}", without_url(err))))?;
    let status = response.status();
    if status.is_redirection() {
        return Err(KeyError::Custody(format!(
            "transit {action}: HTTP {status}: the KMS answered with a redirect, which is not followed"
        )));
    }
    let answer = response
        .bytes()
        .map_err(|_| KeyError::Custody(format!("transit {action}: HTTP {status}, no body")))?;
    if status.is_success() {
        return Ok(Zeroizing::new(answer.to_vec()));
    }
    let errors = serde_json::from_slice::<ErrorBody>(&answer)
        .map_err(|_| KeyError::Custody(format!("transit {action}: HTTP {status}, not JSON")))?
        .errors;
    // The KMS's own words: they say "permission denied" or
    // "invalid ciphertext", never anything of the key.
    let errors = errors.join("; ");
    if action == "decrypt" && refused_ciphertext(status, &errors) {
        return Err(KeyError::Unwrap);
    }
    Err(KeyError::Custody(format!(
        "transit {action}: HTTP {status}: {errors}"
    )))
}

/// Whether a failed decrypt is the KMS refusing this ciphertext or context,
/// which a local unwrap calls `Unwrap`. Vault and OpenBao answer 400 for it
/// with "cipher: message authentication failed" or "invalid ciphertext". A
/// 400 for anything else, such as a transit key that does not exist, is a
/// configuration fault and must not read as a tampered ciphertext.
fn refused_ciphertext(status: reqwest::StatusCode, errors: &str) -> bool {
    status == reqwest::StatusCode::BAD_REQUEST
        && (errors.contains("message authentication failed")
            || errors.contains("invalid ciphertext"))
}

#[derive(serde::Deserialize)]
struct ErrorBody {
    #[serde(default)]
    errors: Vec<String>,
}

#[derive(serde::Serialize)]
struct EncryptRequest<'a> {
    plaintext: &'a str,
    context: &'a str,
}

#[derive(serde::Serialize)]
struct DecryptRequest<'a> {
    ciphertext: &'a str,
    context: &'a str,
}

#[derive(serde::Deserialize)]
struct EncryptAnswer {
    data: EncryptData,
}

#[derive(serde::Deserialize)]
struct EncryptData {
    ciphertext: String,
}

#[derive(serde::Deserialize)]
struct DecryptAnswer {
    data: DecryptData,
}

#[derive(serde::Deserialize)]
struct DecryptData {
    plaintext: String,
}

/// `request` as JSON in a buffer wiped on drop. Sized up front so it never
/// reallocates, which would leave an unwiped copy behind.
fn json_body(
    request: &impl serde::Serialize,
    size_hint: usize,
) -> Result<Zeroizing<Vec<u8>>, KeyError> {
    let mut buffer = Zeroizing::new(Vec::with_capacity(size_hint + 64));
    serde_json::to_writer(&mut *buffer, request)
        .map_err(|_| custody("encode a transit request"))?;
    Ok(buffer)
}

impl KeyCustody for TransitCustody {
    fn root_id(&self) -> KeyId {
        self.id
    }

    fn wrap(&self, key: &SecretKey, context: &[u8]) -> Result<Vec<u8>, KeyError> {
        let plaintext = Zeroizing::new(STANDARD.encode(key.expose()));
        let context = STANDARD.encode(context);
        let body = json_body(
            &EncryptRequest {
                plaintext: plaintext.as_str(),
                context: &context,
            },
            plaintext.len() + context.len(),
        )?;
        let answer = self.call("encrypt", body)?;
        let ciphertext = serde_json::from_slice::<EncryptAnswer>(&answer)
            .map_err(|_| custody("transit encrypt answered without a ciphertext"))?
            .data
            .ciphertext;
        let ciphertext = ciphertext.as_str();
        if !ciphertext.starts_with("vault:v") || !ciphertext.is_ascii() {
            return Err(custody(
                "transit encrypt answered an unknown ciphertext form",
            ));
        }
        let mut out = Vec::with_capacity(HEADER_LEN + ciphertext.len());
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&VERSION.to_be_bytes());
        out.extend_from_slice(ciphertext.as_bytes());
        Ok(out)
    }

    fn unwrap(&self, wrapped: &[u8], context: &[u8]) -> Result<SecretKey, KeyError> {
        let ciphertext = decode(wrapped)?;
        let context = STANDARD.encode(context);
        let body = json_body(
            &DecryptRequest {
                ciphertext,
                context: &context,
            },
            ciphertext.len() + context.len(),
        )?;
        let answer = self.call("decrypt", body)?;
        // The plaintext is the data key in base64: parsed straight into a
        // buffer that is wiped on drop.
        let plaintext = Zeroizing::new(
            serde_json::from_slice::<DecryptAnswer>(&answer)
                .map_err(|_| custody("transit decrypt answered without a plaintext"))?
                .data
                .plaintext,
        );
        let bytes = Zeroizing::new(
            STANDARD
                .decode(plaintext.as_bytes())
                .map_err(|_| custody("transit decrypt answered a plaintext that is not base64"))?,
        );
        let bytes: [u8; SECRET_KEY_LEN] = bytes
            .as_slice()
            .try_into()
            .map_err(|_| custody("transit decrypt answered a key of the wrong length"))?;
        let key = SecretKey::from_bytes(bytes);
        let mut bytes = bytes;
        zeroize::Zeroize::zeroize(&mut bytes);
        Ok(key)
    }
}

/// The transit ciphertext inside a wrapped key.
fn decode(wrapped: &[u8]) -> Result<&str, KeyError> {
    let malformed = |reason| KeyError::Malformed {
        what: "transit-wrapped key",
        reason,
    };
    if wrapped.len() <= HEADER_LEN {
        return Err(malformed("too short"));
    }
    if wrapped[..4] != MAGIC {
        return Err(malformed("not a transit wrap (a local key file's wrap?)"));
    }
    if u16::from_be_bytes([wrapped[4], wrapped[5]]) != VERSION {
        return Err(malformed("unknown version"));
    }
    let ciphertext =
        std::str::from_utf8(&wrapped[HEADER_LEN..]).map_err(|_| malformed("not ASCII"))?;
    if !ciphertext.is_ascii() || !ciphertext.starts_with("vault:v") {
        return Err(malformed("not a transit ciphertext"));
    }
    Ok(ciphertext)
}

/// A hint naming the transit key, so a tenant key sealed under it says which
/// root to ask. The address is left out: a KMS can move without its keys
/// changing.
fn root_id(settings: &TransitSettings) -> KeyId {
    let mut input = b"felix transit root\0".to_vec();
    input.extend_from_slice(settings.mount.trim_matches('/').as_bytes());
    input.push(0);
    input.extend_from_slice(settings.key.as_bytes());
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA384, &input);
    let mut id = [0u8; 16];
    id.copy_from_slice(&digest.as_ref()[..16]);
    KeyId::from_bytes(id)
}

/// The hybrid post-quantum groups the KMS connection offers, unless the
/// operator allows a classical one.
const HYBRID_GROUPS: &[&dyn rustls::crypto::SupportedKxGroup] = &[
    rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768,
    rustls::crypto::aws_lc_rs::kx_group::SECP256R1MLKEM768,
    rustls::crypto::aws_lc_rs::kx_group::SECP384R1MLKEM1024,
];

fn tls_config(settings: &TransitSettings) -> Result<rustls::ClientConfig, KeyError> {
    use rustls::pki_types::CertificateDer;
    use rustls::pki_types::pem::PemObject as _;
    use rustls_platform_verifier::BuilderVerifierExt as _;

    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    if !settings.allow_classical_tls {
        provider.kx_groups = HYBRID_GROUPS.to_vec();
    }
    let builder = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|_| custody("TLS 1.3"))?;
    let config = match &settings.ca_file {
        Some(path) => {
            let mut roots = rustls::RootCertStore::empty();
            let certs = CertificateDer::pem_file_iter(path)
                .map_err(|_| custody("read the transit CA file"))?;
            for cert in certs {
                let cert = cert.map_err(|_| custody("read the transit CA file"))?;
                roots
                    .add(cert)
                    .map_err(|_| custody("trust a certificate from the transit CA file"))?;
            }
            if roots.is_empty() {
                return Err(custody("the transit CA file holds no certificate"));
            }
            builder.with_root_certificates(roots).with_no_client_auth()
        }
        None => builder
            .with_platform_verifier()
            .map_err(|_| custody("the platform trust store"))?
            .with_no_client_auth(),
    };
    Ok(config)
}

/// A request error without its URL, which holds nothing secret but makes
/// the message long; the action already says what was called.
fn without_url(err: reqwest::Error) -> String {
    if err.is_timeout() {
        return format!("timed out after {}s", TIMEOUT.as_secs());
    }
    err.without_url().to_string()
}

fn custody(reason: &str) -> KeyError {
    KeyError::Custody(reason.to_string())
}

#[cfg(test)]
mod tests;

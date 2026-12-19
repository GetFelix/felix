//! The transit custody against a stand-in for the transit API.
//!
//! The stand-in speaks just enough HTTP/1.1 for one request per connection,
//! checks the path and token, and "encrypts" by binding the context into the
//! ciphertext, so a wrong context is refused the way a derived transit key
//! refuses it.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use base64::engine::general_purpose::STANDARD;

use super::*;
use crate::{LocalCustody, SecretKey};

const TOKEN: &str = "s.test-token";

/// What the stand-in answers, given the action and the request body.
type Answer = fn(&str, &serde_json::Value) -> (u16, serde_json::Value);

fn transit(action: &str, body: &serde_json::Value) -> (u16, serde_json::Value) {
    let context = body["context"].as_str().unwrap_or_default();
    match action {
        "encrypt" => {
            let plaintext = body["plaintext"].as_str().expect("plaintext");
            let sealed = STANDARD.encode(format!("{context}|{plaintext}"));
            (
                200,
                serde_json::json!({"data": {"ciphertext": format!("vault:v1:{sealed}")}}),
            )
        }
        "decrypt" => {
            let ciphertext = body["ciphertext"].as_str().expect("ciphertext");
            let inner = ciphertext
                .strip_prefix("vault:v1:")
                .and_then(|rest| String::from_utf8(STANDARD.decode(rest).ok()?).ok());
            match inner.as_deref().and_then(|inner| inner.split_once('|')) {
                Some((bound, plaintext)) if bound == context => {
                    (200, serde_json::json!({"data": {"plaintext": plaintext}}))
                }
                _ => (
                    400,
                    serde_json::json!({"errors": ["cipher: message authentication failed"]}),
                ),
            }
        }
        _ => (404, serde_json::json!({"errors": []})),
    }
}

fn denied(_: &str, _: &serde_json::Value) -> (u16, serde_json::Value) {
    (403, serde_json::json!({"errors": ["permission denied"]}))
}

/// Serve one request on `stream`, answering with `answer`.
fn serve_one(stream: impl Read + Write, answer: Answer, seen: &AtomicUsize) {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).expect("request line");
    let path = line
        .split_whitespace()
        .nth(1)
        .unwrap_or_default()
        .to_string();
    let mut length = 0;
    let mut token = None;
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).expect("header");
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        let (name, value) = header.split_once(':').expect("header");
        match name.to_ascii_lowercase().as_str() {
            "content-length" => length = value.trim().parse().expect("length"),
            "x-vault-token" => token = Some(value.trim().to_string()),
            _ => {}
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).expect("body");
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    seen.fetch_add(1, Ordering::SeqCst);

    let (status, json) = match (path.strip_prefix("/v1/transit/"), token.as_deref()) {
        (_, token) if token != Some(TOKEN) => {
            (403, serde_json::json!({"errors": ["permission denied"]}))
        }
        (Some(rest), _) => match rest.split_once('/') {
            Some((action, "felix-root")) => answer(action, &body),
            _ => (404, serde_json::json!({"errors": ["no such key"]})),
        },
        (None, _) => (404, serde_json::json!({"errors": []})),
    };
    let json = json.to_string();
    let mut stream = reader.into_inner();
    write!(
        stream,
        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
         connection: close\r\n\r\n{json}",
        json.len(),
    )
    .expect("answer");
    stream.flush().expect("flush");
}

/// A plain-HTTP stand-in on loopback; returns its address and request count.
fn stand_in(answer: Answer) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let seen = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&seen);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            serve_one(stream, answer, &counter);
        }
    });
    (format!("http://{addr}"), seen)
}

fn settings(address: String, token_file: &Path) -> TransitSettings {
    TransitSettings {
        address,
        mount: "transit".to_string(),
        key: "felix-root".to_string(),
        token_file: token_file.to_owned(),
        ca_file: None,
        allow_classical_tls: false,
        proxy_url: None,
    }
}

fn token_file(dir: &tempfile::TempDir) -> std::path::PathBuf {
    let path = dir.path().join("token");
    std::fs::write(&path, format!("{TOKEN}\n")).expect("token");
    path
}

#[test]
fn a_key_wrapped_by_the_kms_opens_under_the_same_context_only() {
    let dir = tempfile::tempdir().expect("dir");
    let (address, seen) = stand_in(transit);
    let custody = TransitCustody::new(settings(address, &token_file(&dir))).expect("custody");

    let key = SecretKey::generate().expect("key");
    let wrapped = custody.wrap(&key, b"cluster-a/tenant-1").expect("wrap");
    assert_eq!(&wrapped[..4], b"FLTW");
    assert!(
        !wrapped
            .windows(key.expose().len())
            .any(|w| w == key.expose()),
        "the key appears in its own wrap"
    );
    let opened = custody
        .unwrap(&wrapped, b"cluster-a/tenant-1")
        .expect("unwrap");
    assert_eq!(opened.expose(), key.expose());
    assert!(matches!(
        custody.unwrap(&wrapped, b"cluster-a/tenant-2"),
        Err(KeyError::Unwrap)
    ));
    assert_eq!(seen.load(Ordering::SeqCst), 3);
}

#[test]
fn a_refusal_from_the_kms_names_what_it_said() {
    let dir = tempfile::tempdir().expect("dir");
    let (address, _) = stand_in(denied);
    let custody = TransitCustody::new(settings(address, &token_file(&dir))).expect("custody");
    let err = custody
        .wrap(&SecretKey::generate().expect("key"), b"ctx")
        .expect_err("denied");
    let message = err.to_string();
    assert!(message.contains("403"), "{message}");
    assert!(message.contains("permission denied"), "{message}");
}

#[test]
fn the_token_is_read_again_on_every_call() {
    let dir = tempfile::tempdir().expect("dir");
    let token = dir.path().join("token");
    std::fs::write(&token, "s.expired").expect("token");
    let (address, _) = stand_in(transit);
    let custody = TransitCustody::new(settings(address, &token)).expect("custody");
    let key = SecretKey::generate().expect("key");
    assert!(custody.wrap(&key, b"ctx").is_err(), "an old token worked");
    std::fs::write(&token, TOKEN).expect("renewed");
    custody
        .wrap(&key, b"ctx")
        .expect("the renewed token is used");
}

#[test]
fn a_local_key_files_wrap_is_refused_before_the_kms_is_asked() {
    let dir = tempfile::tempdir().expect("dir");
    let (address, seen) = stand_in(transit);
    let custody = TransitCustody::new(settings(address, &token_file(&dir))).expect("custody");
    let local = LocalCustody::generate().expect("local");
    let wrapped = local
        .wrap(&SecretKey::generate().expect("key"), b"ctx")
        .expect("wrap");
    assert!(matches!(
        custody.unwrap(&wrapped, b"ctx"),
        Err(KeyError::Malformed { .. })
    ));
    assert_eq!(seen.load(Ordering::SeqCst), 0);
}

#[test]
fn plain_http_is_refused_except_on_loopback() {
    let dir = tempfile::tempdir().expect("dir");
    let token = token_file(&dir);
    for address in ["http://bao.example:8200", "ftp://127.0.0.1", "not a url"] {
        assert!(
            TransitCustody::new(settings(address.to_string(), &token)).is_err(),
            "{address} was accepted",
        );
    }
    for address in [
        "http://127.0.0.1:8200",
        "http://[::1]:8200",
        "http://localhost:8200",
    ] {
        TransitCustody::new(settings(address.to_string(), &token))
            .unwrap_or_else(|err| panic!("{address}: {err}"));
    }
}

#[test]
fn the_root_id_names_the_mount_and_key_not_the_address() {
    let dir = tempfile::tempdir().expect("dir");
    let token = token_file(&dir);
    let id = |address: &str, key: &str| {
        let mut settings = settings(address.to_string(), &token);
        settings.key = key.to_string();
        TransitCustody::new(settings).expect("custody").root_id()
    };
    assert_eq!(
        id("http://127.0.0.1:1", "felix-root"),
        id("http://localhost:2", "felix-root")
    );
    assert_ne!(
        id("http://127.0.0.1:1", "felix-root"),
        id("http://127.0.0.1:1", "other")
    );
}

/// A TLS stand-in that offers only `groups`, serving the transit API.
fn tls_stand_in(
    groups: Vec<&'static dyn rustls::crypto::SupportedKxGroup>,
    dir: &tempfile::TempDir,
) -> (String, std::path::PathBuf) {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).expect("cert");
    let ca = dir.path().join("ca.pem");
    std::fs::write(&ca, cert.cert.pem()).expect("ca");
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    provider.kx_groups = groups;
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .expect("tls 1.3")
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.cert.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
        )
        .expect("server config");
    let config = Arc::new(config);
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    std::thread::spawn(move || {
        let seen = AtomicUsize::new(0);
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            let Ok(connection) = rustls::ServerConnection::new(Arc::clone(&config)) else {
                return;
            };
            let tls = rustls::StreamOwned::new(connection, stream);
            // A refused handshake panics this connection's read; keep serving.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                serve_one(tls, transit, &seen);
            }));
        }
    });
    (format!("https://localhost:{port}"), ca)
}

#[test]
fn a_kms_offering_only_classical_key_exchange_is_refused() {
    let dir = tempfile::tempdir().expect("dir");
    let token = token_file(&dir);
    let (address, ca) = tls_stand_in(
        vec![
            rustls::crypto::aws_lc_rs::kx_group::X25519,
            rustls::crypto::aws_lc_rs::kx_group::SECP384R1,
        ],
        &dir,
    );
    let key = SecretKey::generate().expect("key");

    let mut strict = settings(address.clone(), &token);
    strict.ca_file = Some(ca.clone());
    let custody = TransitCustody::new(strict).expect("custody");
    assert!(
        custody.wrap(&key, b"ctx").is_err(),
        "a data key crossed a classical key exchange"
    );

    let mut allowed = settings(address, &token);
    allowed.ca_file = Some(ca);
    allowed.allow_classical_tls = true;
    let custody = TransitCustody::new(allowed).expect("custody");
    custody.wrap(&key, b"ctx").expect("the operator allowed it");
}

#[test]
fn a_kms_offering_hybrid_key_exchange_is_reached_over_tls() {
    let dir = tempfile::tempdir().expect("dir");
    let token = token_file(&dir);
    let (address, ca) = tls_stand_in(
        vec![rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768],
        &dir,
    );
    let mut settings = settings(address, &token);
    settings.ca_file = Some(ca);
    let custody = TransitCustody::new(settings).expect("custody");
    let key = SecretKey::generate().expect("key");
    let wrapped = custody.wrap(&key, b"ctx").expect("wrap");
    assert_eq!(
        custody.unwrap(&wrapped, b"ctx").expect("unwrap").expose(),
        key.expose()
    );
}

#[test]
fn settings_come_from_the_environment_with_a_default_mount() {
    let env = |pairs: &'static [(&'static str, &'static str)]| {
        move |name: &str| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
        }
    };
    assert_eq!(TransitSettings::from_lookup(env(&[])).expect("unset"), None);
    let settings = TransitSettings::from_lookup(env(&[
        ("FELIX_ENCRYPTION_TRANSIT_ADDR", "https://bao:8200"),
        ("FELIX_ENCRYPTION_TRANSIT_KEY", "felix-root"),
        ("FELIX_ENCRYPTION_TRANSIT_TOKEN_FILE", "/run/bao/token"),
    ]))
    .expect("settings")
    .expect("set");
    assert_eq!(settings.mount, "transit");
    assert!(!settings.allow_classical_tls);
    assert!(
        TransitSettings::from_lookup(env(&[(
            "FELIX_ENCRYPTION_TRANSIT_ADDR",
            "https://bao:8200"
        )]))
        .is_err(),
        "an address without a key or token was accepted"
    );
    assert!(
        TransitSettings::from_lookup(env(&[
            ("FELIX_ENCRYPTION_TRANSIT_ADDR", "https://bao:8200"),
            ("FELIX_ENCRYPTION_TRANSIT_KEY", "k"),
            ("FELIX_ENCRYPTION_TRANSIT_TOKEN_FILE", "/t"),
            ("FELIX_ENCRYPTION_TRANSIT_ALLOW_CLASSICAL_TLS", "maybe"),
        ]))
        .is_err()
    );
}

/// Callers on an async runtime open keys on a blocking thread, and build and
/// drop the custody on the runtime itself; neither may panic.
#[tokio::test]
async fn the_custody_is_used_from_an_async_runtime_through_a_blocking_thread() {
    let dir = tempfile::tempdir().expect("dir");
    let (address, _) = stand_in(transit);
    let custody =
        Arc::new(TransitCustody::new(settings(address, &token_file(&dir))).expect("custody"));
    let key = SecretKey::generate().expect("key");
    let expected = *key.expose();
    let opened = tokio::task::spawn_blocking({
        let custody = Arc::clone(&custody);
        move || {
            let wrapped = custody.wrap(&key, b"ctx")?;
            custody.unwrap(&wrapped, b"ctx")
        }
    })
    .await
    .expect("join")
    .expect("round trip");
    assert_eq!(*opened.expose(), expected);
    drop(custody);
}

fn key_missing(_: &str, _: &serde_json::Value) -> (u16, serde_json::Value) {
    (
        400,
        serde_json::json!({"errors": ["encryption key not found"]}),
    )
}

#[test]
fn a_missing_transit_key_is_a_kms_fault_not_a_refused_ciphertext() {
    let dir = tempfile::tempdir().expect("dir");
    let (good, _) = stand_in(transit);
    let key = SecretKey::generate().expect("key");
    let wrapped = TransitCustody::new(settings(good, &token_file(&dir)))
        .expect("custody")
        .wrap(&key, b"ctx")
        .expect("wrap");

    let (address, _) = stand_in(key_missing);
    let custody = TransitCustody::new(settings(address, &token_file(&dir))).expect("custody");
    let err = custody.unwrap(&wrapped, b"ctx").expect_err("no such key");
    assert!(matches!(err, KeyError::Custody(_)), "{err:?}");
    let message = err.to_string();
    assert!(message.contains("400"), "{message}");
    assert!(message.contains("encryption key not found"), "{message}");
}

#[test]
fn a_redirect_is_not_followed_and_nothing_is_sent_past_it() {
    let dir = tempfile::tempdir().expect("dir");
    let (elsewhere, reached) = stand_in(transit);
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = format!("http://{}", listener.local_addr().expect("addr"));
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request);
            let _ = write!(
                stream,
                "HTTP/1.1 307 Temporary Redirect\r\nlocation: {elsewhere}/v1/transit/encrypt/felix-root\r\n\
                 content-length: 0\r\nconnection: close\r\n\r\n"
            );
        }
    });
    let custody = TransitCustody::new(settings(address, &token_file(&dir))).expect("custody");
    let err = custody
        .wrap(&SecretKey::generate().expect("key"), b"ctx")
        .expect_err("a redirect is an error");
    let message = err.to_string();
    assert!(message.contains("307"), "{message}");
    assert!(message.contains("redirect"), "{message}");
    assert_eq!(
        reached.load(Ordering::SeqCst),
        0,
        "the token and the key went to the redirect's target"
    );
}

/// A listener that records the first line of each request and refuses it.
fn recording_proxy() -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = format!("http://{}", listener.local_addr().expect("addr"));
    let lines = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = Arc::clone(&lines);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut request = [0u8; 4096];
            let n = stream.read(&mut request).unwrap_or(0);
            let text = String::from_utf8_lossy(&request[..n]);
            recorded
                .lock()
                .expect("lines")
                .push(text.lines().next().unwrap_or_default().to_string());
            let _ = write!(
                stream,
                "HTTP/1.1 502 Bad Gateway\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            );
        }
    });
    (address, lines)
}

#[test]
fn the_kms_is_reached_through_a_proxy_only_when_one_is_configured() {
    let dir = tempfile::tempdir().expect("dir");
    let (proxy, lines) = recording_proxy();
    // Nothing listens at the KMS address itself.
    let kms = "http://127.0.0.1:9".to_string();
    let key = SecretKey::generate().expect("key");

    let direct = TransitCustody::new(settings(kms.clone(), &token_file(&dir))).expect("custody");
    direct.wrap(&key, b"ctx").expect_err("nothing listens");
    assert!(
        lines.lock().expect("lines").is_empty(),
        "a proxy nobody asked for"
    );

    let mut proxied_settings = settings(kms, &token_file(&dir));
    proxied_settings.proxy_url = Some(proxy);
    let proxied = TransitCustody::new(proxied_settings).expect("custody");
    proxied.wrap(&key, b"ctx").expect_err("the proxy refuses");
    let seen = lines.lock().expect("lines").clone();
    assert!(
        seen.iter().any(|line| line.contains("127.0.0.1:9")),
        "the request did not go through the proxy: {seen:?}"
    );

    let mut bad = settings("http://127.0.0.1:9".to_string(), &token_file(&dir));
    bad.proxy_url = Some("not a url".to_string());
    assert!(TransitCustody::new(bad).is_err());
}

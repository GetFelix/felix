//! A stream opened after the token expires. Nothing here is specific to
//! subscriptions; `subscribe` is just the call that opens a new stream.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use anyhow::{Context, Result};
use bytes::BytesMut;
use felix_transport::{QuicServer, TransportConfig};
use felix_wire::Message;
use rustls::pki_types::CertificateDer;
use tokio::time::{Duration, timeout};

use crate::frame_io::{read_message, write_message};
use crate::test_support::{build_client_config, build_server_config};
use crate::{Connection, RefreshingToken};

/// Stub broker that accepts one token at a time. Switching the accepted token
/// simulates the old one expiring.
struct TokenCheckingServer {
    addr: std::net::SocketAddr,
    cert: CertificateDer<'static>,
    accepted: Arc<std::sync::Mutex<String>>,
    presented: Arc<std::sync::Mutex<Vec<String>>>,
    /// The code a refusal carries; `None` is the code-less refusal.
    refusal: Arc<std::sync::Mutex<Option<felix_wire::ErrorCode>>>,
    task: tokio::task::JoinHandle<()>,
}

impl TokenCheckingServer {
    fn start(accepted: &str) -> Result<Self> {
        let (server_config, cert) = build_server_config()?;
        let server = QuicServer::bind(
            "127.0.0.1:0".parse()?,
            server_config,
            TransportConfig::default(),
        )?;
        let addr = server.local_addr()?;
        let accepted = Arc::new(std::sync::Mutex::new(accepted.to_string()));
        let presented = Arc::new(std::sync::Mutex::new(Vec::new()));
        let refusal = Arc::new(std::sync::Mutex::new(None));
        let (server_accepted, server_presented) = (Arc::clone(&accepted), Arc::clone(&presented));
        let server_refusal = Arc::clone(&refusal);
        let task = tokio::spawn(async move {
            while let Ok(connection) = server.accept().await {
                let (accepted, presented) =
                    (Arc::clone(&server_accepted), Arc::clone(&server_presented));
                let refusal = Arc::clone(&server_refusal);
                tokio::spawn(async move {
                    while let Ok((send, recv)) = connection.accept_bi().await {
                        tokio::spawn(Self::serve_stream(
                            connection.clone(),
                            send,
                            recv,
                            Arc::clone(&accepted),
                            Arc::clone(&presented),
                            Arc::clone(&refusal),
                        ));
                    }
                });
            }
        });
        Ok(Self {
            addr,
            cert,
            accepted,
            presented,
            refusal,
            task,
        })
    }

    async fn serve_stream(
        connection: felix_transport::QuicConnection,
        mut send: quinn::SendStream,
        mut recv: quinn::RecvStream,
        accepted: Arc<std::sync::Mutex<String>>,
        presented: Arc<std::sync::Mutex<Vec<String>>>,
        refusal: Arc<std::sync::Mutex<Option<felix_wire::ErrorCode>>>,
    ) -> Result<()> {
        let mut scratch = BytesMut::with_capacity(64 * 1024);
        let Some(Message::Auth { token, .. }) = read_message(&mut recv, &mut scratch).await? else {
            return Ok(());
        };
        presented.lock().unwrap().push(token.clone());
        if token != *accepted.lock().unwrap() {
            let code = refusal.lock().unwrap().clone();
            let reply = Message::Error {
                message: "auth failed".to_string(),
                code,
                retry: None,
                detail: None,
            };
            write_message(&mut send, reply).await?;
            let _ = send.finish();
            return Ok(());
        }
        write_message(&mut send, felix_wire::baseline_auth_ok()).await?;
        while let Some(message) = read_message(&mut recv, &mut scratch).await? {
            if let Message::Subscribe { .. } = message {
                write_message(
                    &mut send,
                    Message::Subscribed {
                        subscription_id: 7,
                        start_offset: None,
                        live_offset: None,
                        queue_capacity: None,
                    },
                )
                .await?;
                let mut uni = connection.open_uni().await?;
                write_message(&mut uni, Message::EventStreamHello { subscription_id: 7 }).await?;
            }
        }
        Ok(())
    }

    fn expire_current_token(&self, next: &str) {
        *self.accepted.lock().unwrap() = next.to_string();
    }

    fn presented(&self) -> Vec<String> {
        self.presented.lock().unwrap().clone()
    }
}

impl Drop for TokenCheckingServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

// Scenario token.refused_retry_once.
/// #629: after the token expires, a new subscription should retry with a fresh
/// token instead of failing.
#[tokio::test]
#[serial_test::serial]
async fn a_stream_opened_after_the_token_expires_uses_a_fresh_one() -> Result<()> {
    let server = TokenCheckingServer::start("token-1")?;
    let minted = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&minted);
    let mut config = build_client_config(server.cert.clone())?;
    config.auth_token = None;
    config.token_provider = Some(Arc::new(RefreshingToken::new(move || {
        let n = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        async move { Ok(format!("token-{n}")) }
    })));

    let client = timeout(
        Duration::from_secs(5),
        Connection::connect_with_transport(
            server.addr,
            "localhost",
            config,
            TransportConfig::default(),
        ),
    )
    .await??;
    server.expire_current_token("token-2");

    timeout(
        Duration::from_secs(5),
        client.subscribe("t1", "default", "updates"),
    )
    .await
    .context("subscribe timed out")?
    .context("subscribe after the token expired")?;

    let presented = server.presented();
    assert_eq!(
        presented.last().map(String::as_str),
        Some("token-2"),
        "the retried stream should present the fresh token: {presented:?}"
    );
    assert_eq!(
        minted.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "one token for connect, one after the refusal"
    );
    Ok(())
}

/// With a fixed token there's nothing new to try, so the refusal is returned.
#[tokio::test]
#[serial_test::serial]
async fn a_fixed_token_that_is_refused_is_not_retried() -> Result<()> {
    let server = TokenCheckingServer::start("test-token")?;
    let client = timeout(
        Duration::from_secs(5),
        Connection::connect_with_transport(
            server.addr,
            "localhost",
            build_client_config(server.cert.clone())?,
            TransportConfig::default(),
        ),
    )
    .await??;
    server.expire_current_token("something-else");
    let before = server.presented().len();

    let err = match timeout(
        Duration::from_secs(5),
        client.subscribe("t1", "default", "updates"),
    )
    .await?
    {
        Ok(_) => anyhow::bail!("subscribe with a refused token succeeded"),
        Err(err) => err,
    };
    assert!(format!("{err:#}").contains("auth rejected"), "{err:#}");
    assert_eq!(server.presented().len(), before + 1);
    Ok(())
}

/// Refuse the next auth with `code`, subscribe, and count the tokens the
/// provider minted.
async fn refused_with(code: Option<felix_wire::ErrorCode>) -> Result<usize> {
    Ok(refused_outcome(code).await?.0)
}

/// [`refused_with`], also returning the subscribe's error.
async fn refused_outcome(
    code: Option<felix_wire::ErrorCode>,
) -> Result<(usize, Option<anyhow::Error>)> {
    let server = TokenCheckingServer::start("token-1")?;
    let minted = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&minted);
    let mut config = build_client_config(server.cert.clone())?;
    config.auth_token = None;
    config.token_provider = Some(Arc::new(RefreshingToken::new(move || {
        let n = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        async move { Ok(format!("token-{n}")) }
    })));
    let client = timeout(
        Duration::from_secs(5),
        Connection::connect_with_transport(
            server.addr,
            "localhost",
            config,
            TransportConfig::default(),
        ),
    )
    .await??;
    server.expire_current_token("other");
    *server.refusal.lock().unwrap() = code;
    let err = timeout(
        Duration::from_secs(5),
        client.subscribe("t1", "default", "updates"),
    )
    .await?
    .err();
    Ok((minted.load(std::sync::atomic::Ordering::SeqCst), err))
}

/// A draining or overloaded broker says nothing about the token: it is kept,
/// and the provider is not asked again (each ask can rotate a refresh token).
#[tokio::test]
#[serial_test::serial]
async fn a_draining_or_overloaded_refusal_keeps_the_token() -> Result<()> {
    use felix_wire::ErrorCode;
    for code in [ErrorCode::Draining, ErrorCode::Overloaded] {
        assert_eq!(refused_with(Some(code.clone())).await?, 1, "{code:?}");
    }
    Ok(())
}

/// A refusal of the credential itself, coded or not, fetches a fresh token.
#[tokio::test]
#[serial_test::serial]
async fn a_credential_refusal_fetches_a_fresh_token() -> Result<()> {
    use felix_wire::ErrorCode;
    for code in [
        Some(ErrorCode::Unauthenticated),
        Some(ErrorCode::Forbidden),
        Some(ErrorCode::Revoked),
        None,
    ] {
        assert_eq!(refused_with(code.clone()).await?, 2, "{code:?}");
    }
    Ok(())
}

/// Only a refusal of the credential is an auth error. A draining or
/// overloaded broker's refusal keeps its code and is not marked, so the
/// cluster client still retries it and moves off a broker that is shutting
/// down.
#[tokio::test]
#[serial_test::serial]
async fn a_draining_or_overloaded_refusal_is_not_an_auth_error() -> Result<()> {
    use felix_wire::ErrorCode;
    for code in [ErrorCode::Draining, ErrorCode::Overloaded] {
        let (_, err) = refused_outcome(Some(code.clone())).await?;
        let err = err.expect("the subscribe was refused");
        assert!(!err.is::<crate::AuthError>(), "{code:?}: {err:#}");
        assert_eq!(
            crate::cluster::wants_reconnect(&err),
            code == ErrorCode::Draining,
            "{code:?}"
        );
    }
    for code in [
        ErrorCode::Unauthenticated,
        ErrorCode::Forbidden,
        ErrorCode::Revoked,
    ] {
        let (_, err) = refused_outcome(Some(code.clone())).await?;
        assert!(err.expect("refused").is::<crate::AuthError>(), "{code:?}");
    }
    Ok(())
}

/// **A broker that does not answer `EXT_PUBLISH_SHARD` is below the
/// baseline**: the client refuses it at the handshake, so a named-shard
/// publish never has to check per stream.
#[tokio::test]
async fn an_auth_ok_without_the_named_shard_extension_is_refused() -> Result<()> {
    let (server_config, cert) = build_server_config()?;
    let server = QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?;
    let addr = server.local_addr()?;
    let task = tokio::spawn(async move {
        while let Ok(connection) = server.accept().await {
            tokio::spawn(async move {
                while let Ok((mut send, mut recv)) = connection.accept_bi().await {
                    let mut scratch = BytesMut::new();
                    let _ = read_message(&mut recv, &mut scratch).await;
                    let mut answer = felix_wire::baseline_auth_ok();
                    if let Message::AuthOk {
                        server_flags,
                        server_flags_ext,
                        ..
                    } = &mut answer
                    {
                        *server_flags &= !felix_wire::FLAG_EXTENDED;
                        *server_flags_ext = None;
                    }
                    let _ = write_message(&mut send, answer).await;
                }
            });
        }
    });
    let connected = timeout(
        Duration::from_secs(5),
        Connection::connect_with_transport(
            addr,
            "localhost",
            build_client_config(cert)?,
            TransportConfig::default(),
        ),
    )
    .await?;
    task.abort();
    let err = match connected {
        Ok(_) => anyhow::bail!("a broker without EXT_PUBLISH_SHARD was accepted"),
        Err(err) => err,
    };
    assert!(
        format!("{err:#}").contains("flags_ext 0x00000002"),
        "{err:#}"
    );
    Ok(())
}

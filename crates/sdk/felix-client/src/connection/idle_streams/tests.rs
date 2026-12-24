use std::time::Duration;

use anyhow::Result;
use felix_transport::{QuicClient, QuicServer, TransportConfig};

use super::*;
use crate::auth::StaticToken;
use crate::test_support::{build_server_config, quinn_client_config};

/// Two ends of one connection. The server end must be held, or it closes.
async fn connected() -> Result<(QuicConnection, QuicConnection)> {
    let (server_config, cert) = build_server_config()?;
    let server = QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?;
    let client = QuicClient::bind(
        "0.0.0.0:0".parse()?,
        quinn_client_config(cert)?,
        TransportConfig::default(),
    )?;
    let addr = server.local_addr()?;
    let (accepted, connected) = tokio::join!(server.accept(), client.connect(addr, "localhost"));
    Ok((connected?, accepted?))
}

fn credentials() -> Arc<Credentials> {
    Arc::new(Credentials::new(
        "t1".to_string(),
        Arc::new(StaticToken("token".to_string())),
    ))
}

async fn stream(connection: &QuicConnection, of: &Arc<Credentials>) -> Result<IdleStream> {
    let (send, recv) = connection.open_bi().await?;
    Ok(IdleStream {
        send,
        recv,
        negotiated: Negotiated {
            server_flags: 0,
            server_features: 0,
            server_features_hi: 0,
            server_flags_ext: 0,
            listener_ports: Vec::new(),
            publish_window: 0,
        },
        token: "token".to_string(),
        expires_at: None,
        credentials: Arc::clone(of),
        since: Instant::now(),
    })
}

#[tokio::test]
async fn an_idle_stream_closes_after_its_time() -> Result<()> {
    let (connection, _broker) = connected().await?;
    let alice = credentials();
    let idle = IdleStreams::closing_after(Duration::from_millis(400));
    // Twice, so the second round needs a sweep of its own.
    for _ in 0..2 {
        idle.keep(stream(&connection, &alice).await?);
        tokio::time::sleep(Duration::from_millis(50)).await;
        idle.keep(stream(&connection, &alice).await?);
        assert_eq!(idle.len(), 2);
        tokio::time::timeout(Duration::from_secs(20), async {
            while idle.len() > 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_stream_goes_only_to_the_credentials_and_token_it_was_opened_with() -> Result<()> {
    let (connection, _broker) = connected().await?;
    let (alice, bob) = (credentials(), credentials());
    let idle = IdleStreams::new();
    idle.keep(stream(&connection, &alice).await?);

    assert!(idle.take(&connection, &bob, "token").is_none());
    assert_eq!(idle.len(), 1, "bob's request closed alice's stream");
    // Alice has moved on to another token, so the stream is of no more use.
    assert!(idle.take(&connection, &alice, "newer").is_none());
    assert_eq!(idle.len(), 0);

    idle.keep(stream(&connection, &alice).await?);
    assert!(idle.take(&connection, &alice, "token").is_some());
    Ok(())
}

#[tokio::test]
async fn nothing_is_kept_until_every_waiter_is_done() -> Result<()> {
    let (connection, _broker) = connected().await?;
    let alice = credentials();
    let idle = IdleStreams::new();
    idle.keep(stream(&connection, &alice).await?);
    let first = idle.give_way();
    let second = idle.give_way();
    assert_eq!(idle.len(), 0);
    idle.keep(stream(&connection, &alice).await?);
    drop(first);
    idle.keep(stream(&connection, &alice).await?);
    assert_eq!(idle.len(), 0);
    drop(second);
    idle.keep(stream(&connection, &alice).await?);
    assert_eq!(idle.len(), 1);
    Ok(())
}
